package pool

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"slices"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/upload"
	bolt "go.etcd.io/bbolt"
)

func (d *Driver) Create(ctx context.Context, address core.NativeAddress, input io.Reader, length *int64) (core.Change, error) {
	return d.Publish(ctx, address, input, length, core.PublicationOptions{When: core.IfAbsent()})
}

func (d *Driver) Publish(ctx context.Context, address core.NativeAddress, input io.Reader, length *int64, options core.PublicationOptions) (result core.Change, err error) {
	result.Effect = core.Unchanged
	key, err := objectKey(address)
	if err != nil {
		return result, err
	}
	if err := options.When.ForDomain("pool-generation"); err != nil {
		return result, err
	}
	if input == nil || (length != nil && *length < 0) {
		return result, core.Fail(core.InvalidRequest, nil)
	}
	view, err := constrainKey(key, options.KeyConstraint)
	if err != nil {
		return result, err
	}
	if view.collection && (length == nil || *length != 0) {
		return result, core.Fail(core.InvalidRequest, errors.New("a collection marker needs an empty body"))
	}
	if length != nil {
		n := *length
		length = &n
	}
	o, err := d.begin(ctx)
	if err != nil {
		return result, err
	}
	defer o.finish()
	defer func() { err = errors.Join(err, o.ctx.Err()) }()
	d.mu.Lock()
	if err = d.writeErr; err != nil {
		d.mu.Unlock()
		return result, err
	}
	if d.writes[key] {
		d.mu.Unlock()
		return result, core.Fail(core.UpstreamThrottled, nil)
	}
	d.writes[key] = true
	d.mu.Unlock()
	defer func() { d.mu.Lock(); delete(d.writes, key); d.mu.Unlock() }()
	before := core.TargetUnknown
	defer func() { result.Before = before }()
	check := func(tx *bolt.Tx) error {
		if err := view.check(tx, key); err != nil {
			return err
		}
		f, err := fileAt(tx, key)
		if core.CodeOf(err) == core.NotFound {
			before = core.TargetMissing
			return options.When.Check(core.Evidence{}, false)
		}
		if err != nil {
			return err
		}
		before = core.TargetPresent
		if options.When.IsAbsent() {
			return core.Fail(core.AlreadyExists, nil)
		}
		return options.When.Check(metadata(key, f).Evidence, true)
	}
	width, admissionWidth := d.layout.ShardBytes, 1
	if length != nil {
		width = d.layout.widthFor(*length)
		admissionWidth = width
	}
	d.state.Lock()
	err = d.db.View(func(tx *bolt.Tx) error {
		if err := check(tx); err != nil {
			return err
		}
		return d.coverage(tx, admissionWidth)
	})
	d.state.Unlock()
	if err != nil {
		return
	}
	maxStripes := d.maxCatalogStripes()
	if length != nil && stripeCount(*length, d.layout.stripeBytes()) > maxStripes {
		return result, catalogTooLarge()
	}
	var probe [1]byte
	var window []byte
	var shards [][]byte
	data := probe[:]
	if width != 0 {
		if err = d.reserve(o.ctx, width); err != nil {
			return
		}
		defer d.release(width)
		shards = make([][]byte, d.layout.Data+d.layout.Parity)
		window = make([]byte, len(shards)*width)
		data = window[:d.layout.Data*width]
	}
	f := fileRecord{ID: rand.Text()}
	d.state.Lock()
	d.active[f.ID] = make(map[string]bool)
	err = d.update(func(tx *bolt.Tx) error {
		b, e := tx.Bucket(uploadsKey).CreateBucket([]byte(f.ID))
		if e != nil {
			return e
		}
		var u uploadRecord
		if e = b.Put(headerKey, encode(u)); e != nil {
			return e
		}
		return queueGarbage(tx, f.ID, u)
	})
	d.state.Unlock()
	defer func() { d.state.Lock(); delete(d.active, f.ID); d.state.Unlock() }()
	if err != nil {
		return
	}
	catalogBytes := 0
	for {
		if err = o.ctx.Err(); err != nil {
			return
		}
		size, endErr := readStripe(o.ctx, input, data)
		if endErr != nil && endErr != io.EOF {
			return result, endErr
		}
		if f.Length > math.MaxInt64-int64(size) || (length != nil && int64(size) > *length-f.Length) {
			return result, core.Fail(core.InvalidRequest, errors.New("input exceeds declared length"))
		}
		if size > 0 {
			shardWidth := d.layout.widthFor(int64(size))
			clear(window[size : d.layout.Data*shardWidth])
			splitShards(shards, window, shardWidth)
			if err = d.codec.Encode(shards); err != nil {
				return
			}
			if err = d.writeStripe(o.ctx, f.ID, f.Stripes, size, shards, &catalogBytes); err != nil {
				return
			}
			if catalogBytes > maxCatalogRecord {
				return result, catalogTooLarge()
			}
			f.Length += int64(size)
			f.Stripes++
		}
		if endErr == io.EOF {
			break
		}
	}
	if length != nil && f.Length != *length {
		return result, io.ErrUnexpectedEOF
	}
	f.ModifiedAt = time.Now().UTC()
	return d.publish(o.ctx, key, &f, check)
}

func readStripe(ctx context.Context, input io.Reader, data []byte) (int, error) {
	n, err := upload.ReadChunk(ctx, input, data)
	if err == upload.ErrRead {
		err = core.Fail(core.InvalidUpstreamResponse, nil)
	}
	return n, err
}

func (d *Driver) saveStripe(id string, index int64, s stripeRecord, catalogBytes *int) error {
	d.state.Lock()
	defer d.state.Unlock()
	return d.update(func(tx *bolt.Tx) error { return d.putStripe(tx, id, index, s, catalogBytes) })
}
func (d *Driver) visitWritable(tx *bolt.Tx, width int, visit func(memberRecord)) (readOnly bool, err error) {
	err = tx.Bucket(membersKey).ForEach(func(_, raw []byte) error {
		var m memberRecord
		if err := decode(raw, &m); err != nil {
			return err
		}
		native := d.availableMember(m.ID)
		if m.Removed || m.Draining || native == nil {
			return nil
		}
		if _, ok := native.(core.FileCreator); !ok {
			readOnly = true
			return nil
		}
		if width == 0 || m.MaxBytes == 0 || int64(width) <= m.MaxBytes-m.UsedBytes {
			visit(m)
		}
		return nil
	})
	return
}

type placementCandidate struct {
	memberRecord
	rank [3]int64
}

func (d *Driver) candidates(tx *bolt.Tx, exclude map[string]bool, width int) (eligible []placementCandidate, err error) {
	// Count whole-shard slots by failure domain. Uncapped members have unknown
	// headroom and are still eligible after members with known slots.
	slots := make(map[string]int64)
	_, err = d.visitWritable(tx, width, func(m memberRecord) {
		if exclude[m.ID] {
			return
		}
		known := max(0, m.MaxBytes-m.UsedBytes) / int64(width)
		slots[m.FailureDomain] = min(math.MaxInt64-known, slots[m.FailureDomain]) + known
		eligible = append(eligible, placementCandidate{memberRecord: m, rank: [3]int64{0, known, -m.UsedBytes}})
	})
	for i := range eligible {
		eligible[i].rank[0] = slots[eligible[i].FailureDomain]
	}
	return
}
func chooseMember(eligible []placementCandidate, used map[string]bool, offset int) (memberRecord, error) {
	var best [3]int64
	count := 0
	for _, m := range eligible {
		if used[m.FailureDomain] {
			continue
		}
		if count == 0 || slices.Compare(m.rank[:], best[:]) > 0 {
			best, count = m.rank, 0
		}
		if m.rank == best {
			count++
		}
	}
	if count == 0 {
		return memberRecord{}, core.Fail(core.CapacityExceeded, errors.New("no eligible private shard capacity"))
	}
	chosen := offset % count
	for _, m := range eligible {
		if used[m.FailureDomain] || m.rank != best {
			continue
		}
		if chosen == 0 {
			used[m.FailureDomain] = true
			return m.memberRecord, nil
		}
		chosen--
	}
	return memberRecord{}, core.Fail(core.InternalError, nil)
}
func (d *Driver) coverage(tx *bolt.Tx, width int) error {
	domains := make(map[string]bool)
	readOnly, err := d.visitWritable(tx, width, func(m memberRecord) { domains[m.FailureDomain] = true })
	if err != nil {
		return err
	}
	if len(domains) < d.layout.Data+d.layout.Parity {
		code := core.CapacityExceeded
		if readOnly {
			code = core.UnsupportedOperation
		}
		return core.Fail(code, errors.New("full writable redundancy is unavailable"))
	}
	return nil
}
func (d *Driver) writeStripe(ctx context.Context, id string, index int64, size int, data [][]byte, catalogBytes *int) error {
	s := stripeRecord{Bytes: size, NextAttempt: 1, Shards: make([]shardRecord, len(data))}
	width := len(data[0])
	if width != d.layout.ShardBytes {
		s.ShardBytes = width
	}
	for i, shard := range data {
		s.Shards[i].Hash = sha256.Sum256(shard)
	}
	used := make(map[string]bool)
	d.state.Lock()
	err := d.update(func(tx *bolt.Tx) error {
		var cfg layout
		if err := decode(tx.Bucket(configKey).Get(headerKey), &cfg); err != nil {
			return err
		}
		s.Membership = cfg.Membership
		eligible, err := d.candidates(tx, nil, width)
		if err != nil {
			return err
		}
		for i := range data {
			m, err := chooseMember(eligible, used, int(index%256)+i)
			if err != nil {
				return err
			}
			s.Shards[i].Member, s.Shards[i].Path = m.ID, shardPath(id, index, i, 0)
		}
		return d.putStripe(tx, id, index, s, nil)
	})
	d.state.Unlock()
	if err != nil {
		return err
	}
	results := make([]error, len(data))
	write := func(i int) {
		r := &s.Shards[i]
		if err := ctx.Err(); err != nil {
			r.Effect = core.Unchanged
			results[i] = err
			return
		}
		n := int64(len(data[i]))
		change, err := d.createShard(ctx, *r, bytes.NewReader(data[i]), n)
		r.Effect = change.Effect
		if change.Effect != core.Applied || err != nil {
			if err == nil {
				err = core.Fail(core.InvalidUpstreamResponse, nil)
			}
			results[i] = err
		}
	}
	parallel(len(data), d.opts.Concurrency, write)
	for i := range data {
		for results[i] != nil && ctx.Err() == nil {
			d.state.Lock()
			err = d.update(func(tx *bolt.Tx) error {
				eligible, err := d.candidates(tx, nil, width)
				if err != nil {
					return err
				}
				m, err := chooseMember(eligible, used, i)
				if err != nil {
					return err
				}
				next := shardRecord{Member: m.ID, Path: shardPath(id, index, i, s.NextAttempt), Attempt: s.NextAttempt, Hash: s.Shards[i].Hash}
				s.NextAttempt++
				s.Abandoned = append(s.Abandoned, s.Shards[i])
				s.Shards[i] = next
				var cfg layout
				if err := decode(tx.Bucket(configKey).Get(headerKey), &cfg); err != nil {
					return err
				}
				s.Membership = cfg.Membership
				return d.putStripe(tx, id, index, s, nil)
			})
			d.state.Unlock()
			if err != nil {
				break
			}
			results[i] = nil
			write(i)
		}
	}
	return errors.Join(errors.Join(results...), d.saveStripe(id, index, s, catalogBytes), ctx.Err())
}

var _ core.FilePublisher = (*Driver)(nil)
