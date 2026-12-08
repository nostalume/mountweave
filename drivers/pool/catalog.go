package pool

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

const maxCatalogRecord = 16 << 20

// These JSON values bound actual stripe records from below, including the
// comma budget. Retries and longer strings can still hit the exact limit.
var (
	minCatalogStripe = len(encode(stripeRecord{Shards: []shardRecord{}}))
	minCatalogShard  = len(encode(shardRecord{})) + 1
)

func (d *Driver) maxCatalogStripes() int64 {
	return int64(maxCatalogRecord / (minCatalogStripe + (d.layout.Data+d.layout.Parity)*minCatalogShard))
}

func catalogTooLarge() error {
	return core.Fail(core.CapacityExceeded, errors.New("pool catalog record is too large"))
}

var (
	catalogHeadKey    = []byte("catalog head")
	catalogPendingKey = []byte("catalog pending")
	errRestored       = errors.New("restored pool is read-only until catalog and private attempts are reconciled")
)

type catalogPosition struct {
	ID       string
	Members  [2]string
	Next     uint64
	Previous [32]byte
	ReadOnly bool `json:",omitempty"`
}

type catalogRecord struct {
	Position                 catalogPosition
	Geometry                 *layout                    `json:",omitempty"`
	Members                  map[string]json.RawMessage `json:",omitempty"`
	Key, Retired, Generation string
	File                     *fileRecord       `json:",omitempty"`
	Stripes                  []json.RawMessage `json:",omitempty"`
	Index                    int64
	Member                   *memberRecord `json:",omitempty"`
}

func (d *Driver) isCatalogMember(id string) bool {
	return id == d.opts.CatalogMembers[0] || id == d.opts.CatalogMembers[1]
}

func catalogName(id string, seq uint64) string {
	return fmt.Sprintf("/mweave-catalog-%s-%016x", id, seq)
}

func (d *Driver) readCatalog(ctx context.Context, member, path string) ([]byte, error) {
	u, err := d.borrowMember(ctx, member)
	if err != nil {
		return nil, err
	}
	defer u.finish()
	opened, err := u.native.Open(u.ctx, u.address(path), core.OpenOptions{})
	if opened.Body == nil {
		if u.ctx.Err() == nil && core.CodeOf(err) == core.NotFound {
			return nil, nil
		}
		if err == nil {
			err = core.Fail(core.InvalidUpstreamResponse, nil)
		}
		return nil, errors.Join(u.ctx.Err(), err)
	}
	var raw []byte
	if err == nil && opened.Metadata.Kind == core.File && opened.Range == nil {
		raw, err = io.ReadAll(io.LimitReader(opened.Body, maxCatalogRecord+1))
	}
	u.cleanupErr = opened.Body.Close()
	d.retain(u.cleanupErr, opened.Body)
	size := int64(len(raw))
	if err = errors.Join(err, u.cleanupErr, u.ctx.Err()); err != nil || size == 0 || size > maxCatalogRecord ||
		opened.Length != nil && size != *opened.Length || opened.Metadata.Size != nil && size != *opened.Metadata.Size {
		return nil, core.Fail(core.InvalidUpstreamResponse, err)
	}
	return raw, nil
}

func (d *Driver) probeCatalog(ctx context.Context, seq uint64, cold bool) ([]byte, error) {
	path := catalogName(d.opts.CatalogID, seq)
	primary, primaryErr := d.readCatalog(ctx, d.opts.CatalogMembers[0], path)
	secondary, secondaryErr := d.readCatalog(ctx, d.opts.CatalogMembers[1], path)
	if primary != nil && secondary != nil && !bytes.Equal(primary, secondary) {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("divergent pool catalog replicas"))
	}
	if !cold && (primaryErr != nil || secondaryErr != nil) {
		return nil, errors.Join(primaryErr, secondaryErr)
	}
	if secondary != nil {
		// The secondary is written only after the primary acknowledged.
		return secondary, nil
	}
	if primary != nil {
		if !cold {
			return primary, nil
		}
		receipt, err := d.readCatalog(ctx, d.opts.CatalogMembers[0], path+"-ack")
		if receipt == nil && err == nil {
			return nil, nil
		}
		hash := sha256.Sum256(primary)
		if err != nil || !bytes.Equal(receipt, hash[:]) {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.Join(err, errors.New("invalid pool catalog receipt")))
		}
		return primary, nil
	}
	if primaryErr == nil || secondaryErr == nil {
		return nil, nil
	}
	return nil, errors.Join(primaryErr, secondaryErr)
}

func (d *Driver) position() catalogPosition {
	return catalogPosition{ID: d.opts.CatalogID, Members: d.opts.CatalogMembers}
}

func nextCatalog(position catalogPosition, raw []byte) catalogPosition {
	position.Next++
	position.Previous = sha256.Sum256(raw)
	return position
}

func (d *Driver) freezeCatalog(err error) error {
	err = core.Fail(core.UpstreamFailure, errors.Join(ErrUncertain, err))
	d.mu.Lock()
	d.writeErr = err
	d.mu.Unlock()
	return err
}

func (d *Driver) openCatalog(ctx context.Context) error {
	pos := d.position()
	var pending []byte
	err := d.db.View(func(tx *bolt.Tx) error {
		cfg := tx.Bucket(configKey)
		pending = bytes.Clone(cfg.Get(catalogPendingKey))
		if head := cfg.Get(catalogHeadKey); head != nil {
			return decode(head, &pos)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if pos.ID != d.opts.CatalogID || pos.Members != d.opts.CatalogMembers {
		return core.Fail(core.InvalidRequest, errors.New("stored catalog identity must match"))
	}
	if pos.ReadOnly {
		d.freezeCatalog(errRestored)
		return nil
	}
	stored := pos.Next != 0
	if pending != nil {
		var record catalogRecord
		record, err := decodeCatalog(pending, pos)
		if err != nil {
			return err
		}
		if err = d.finishCatalog(ctx, record, pending); err != nil {
			d.freezeCatalog(err)
			if !stored {
				return err
			}
		}
		return nil
	}
	raw, err := d.probeCatalog(ctx, pos.Next, false)
	if err != nil {
		if !stored {
			return err
		}
		d.freezeCatalog(err)
		return nil
	}
	if raw != nil {
		return core.Fail(core.AlreadyExists, errors.New("local index is missing or behind the catalog; restore it"))
	}
	if stored {
		return nil
	}
	first := catalogRecord{Position: pos, Geometry: &d.layout, Members: make(map[string]json.RawMessage)}
	if err := d.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(membersKey).ForEach(func(id, raw []byte) error {
			first.Members[string(id)] = bytes.Clone(raw)
			return nil
		})
	}); err != nil {
		return err
	}
	_, err = d.appendCatalog(ctx, first)
	return err
}

func (d *Driver) publish(ctx context.Context, key string, next *fileRecord, check func(*bolt.Tx) error) (core.Change, error) {
	result, err := d.sealCatalog(ctx, func(tx *bolt.Tx, record *catalogRecord) error {
		if err := check(tx); err != nil {
			return err
		}
		record.Key, record.Retired, record.File = key, string(tx.Bucket(entriesKey).Get([]byte(key))), next
		if next == nil {
			return nil
		}
		b := tx.Bucket(uploadsKey).Bucket([]byte(next.ID))
		if b == nil {
			return core.Fail(core.InvalidUpstreamResponse, nil)
		}
		size := 0
		for i := int64(0); i < next.Stripes; i++ {
			raw := b.Get(stripeKey(i))
			size += len(raw)
			if size > maxCatalogRecord {
				return catalogTooLarge()
			}
			if raw == nil {
				return core.Fail(core.InvalidUpstreamResponse, errors.New("missing private stripe"))
			}
			record.Stripes = append(record.Stripes, bytes.Clone(raw))
		}
		return nil
	})
	if result.Effect == core.Applied && next != nil {
		result.Evidence = metadata(key, *next).Evidence
	}
	return result, err
}

func (d *Driver) publishPlacement(ctx context.Context, id string, index int64, stripe stripeRecord) (core.Change, error) {
	return d.sealCatalog(ctx, func(tx *bolt.Tx, record *catalogRecord) error {
		record.Generation, record.Index, record.Stripes = id, index, []json.RawMessage{encode(stripe)}
		if tx.Bucket(refsKey).Get([]byte(id)) == nil {
			return core.Fail(core.NotFound, nil)
		}
		return nil
	})
}

func (d *Driver) publishMember(ctx context.Context, prepare func(*bolt.Tx) (memberRecord, error)) (core.Change, error) {
	return d.sealCatalog(ctx, func(tx *bolt.Tx, record *catalogRecord) error {
		member, err := prepare(tx)
		if err != nil {
			return err
		}
		member.UsedBytes = 0
		if raw := tx.Bucket(membersKey).Get([]byte(member.ID)); raw != nil {
			var prior memberRecord
			if err := decode(raw, &prior); err != nil {
				return err
			}
			prior.UsedBytes = 0
			if prior == member {
				return nil
			}
		}
		record.Member = &member
		return nil
	})
}

func (d *Driver) sealCatalog(ctx context.Context, prepare func(*bolt.Tx, *catalogRecord) error) (core.Change, error) {
	d.catalog.Lock()
	defer d.catalog.Unlock()
	d.mu.Lock()
	stopped := d.writeErr
	d.mu.Unlock()
	if stopped != nil {
		return core.Change{Effect: core.Unchanged}, stopped
	}
	var record catalogRecord
	err := d.db.View(func(tx *bolt.Tx) error {
		if err := errors.Join(ctx.Err(), d.life.Err()); err != nil {
			return err
		}
		b := tx.Bucket(configKey)
		if err := decode(b.Get(catalogHeadKey), &record.Position); err != nil {
			return err
		}
		if b.Get(catalogPendingKey) != nil {
			return ErrUncertain
		}
		return prepare(tx, &record)
	})
	if err != nil || record.Key == "" && record.Generation == "" && record.Member == nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	return d.appendCatalog(ctx, record)
}

func (d *Driver) appendCatalog(ctx context.Context, record catalogRecord) (core.Change, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.InvalidUpstreamResponse, err)
	}
	if len(raw) > maxCatalogRecord {
		return core.Change{Effect: core.Unchanged}, catalogTooLarge()
	}
	if err := d.update(func(tx *bolt.Tx) error {
		return tx.Bucket(configKey).Put(catalogPendingKey, raw)
	}); err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	if err := d.finishCatalog(ctx, record, raw); err != nil {
		return core.Change{Effect: core.Unknown}, d.freezeCatalog(err)
	}
	return core.Change{Effect: core.Applied}, ctx.Err()
}

func (d *Driver) finishCatalog(ctx context.Context, record catalogRecord, raw []byte) error {
	pos := record.Position
	path := catalogName(pos.ID, pos.Next)
	for _, member := range pos.Members {
		if err := d.createCatalog(ctx, member, path, raw); err != nil {
			return err
		}
	}
	// The primary receipt proves the second copy existed even if that domain
	// is lost before a cold restore.
	hash := sha256.Sum256(raw)
	if err := d.createCatalog(ctx, pos.Members[0], path+"-ack", hash[:]); err != nil {
		return err
	}
	d.state.Lock()
	defer d.state.Unlock()
	return d.db.Update(func(tx *bolt.Tx) error {
		if err := d.applyCatalog(tx, record, false); err != nil {
			return err
		}
		cfg := tx.Bucket(configKey)
		if err := cfg.Put(catalogHeadKey, encode(nextCatalog(pos, raw))); err != nil {
			return err
		}
		return cfg.Delete(catalogPendingKey)
	})
}

func (d *Driver) createCatalog(ctx context.Context, member, path string, raw []byte) error {
	change, writeErr := d.createShard(ctx, shardRecord{Member: member, Path: path}, bytes.NewReader(raw), int64(len(raw)))
	if change.Effect == core.Applied && writeErr == nil {
		return nil
	}
	observed, readErr := d.readCatalog(ctx, member, path)
	if readErr != nil || !bytes.Equal(observed, raw) {
		return errors.Join(writeErr, readErr, errors.New("catalog replica is unconfirmed"))
	}
	return nil
}

func (d *Driver) applyCatalog(tx *bolt.Tx, record catalogRecord, cold bool) error {
	switch {
	case record.Position.Next == 0:
		return nil
	case record.Member != nil:
		member := *record.Member
		if !supportsMemberNamespace(nil, member.Namespace) {
			return core.Fail(core.InvalidUpstreamResponse, errors.New("invalid catalog member namespace"))
		}
		b := tx.Bucket(membersKey)
		if raw := b.Get([]byte(member.ID)); raw != nil {
			var old memberRecord
			if err := decode(raw, &old); err != nil {
				return err
			}
			if !old.sameRoot(member) {
				return core.Fail(core.InvalidUpstreamResponse, errors.New("catalog changes a private member root"))
			}
			member.UsedBytes = old.UsedBytes
		}
		if err := b.Put([]byte(member.ID), encode(member)); err != nil {
			return err
		}
		return bumpMembership(tx)
	case record.Generation != "":
		if len(record.Stripes) != 1 {
			return core.Fail(core.InvalidUpstreamResponse, nil)
		}
		if cold {
			b := tx.Bucket(uploadsKey).Bucket([]byte(record.Generation))
			if b == nil {
				return core.Fail(core.InvalidUpstreamResponse, nil)
			}
			return b.Put(stripeKey(record.Index), record.Stripes[0])
		}
		var stripe stripeRecord
		if err := decode(record.Stripes[0], &stripe); err != nil {
			return err
		}
		return d.putStripe(tx, record.Generation, record.Index, stripe, nil)
	}
	keys := tx.Bucket(entriesKey)
	key := []byte(record.Key)
	if len(key) == 0 || string(keys.Get(key)) != record.Retired {
		return core.Fail(core.InvalidUpstreamResponse, errors.New("catalog object predecessor mismatch"))
	}
	if record.Retired != "" {
		if err := markUnreferenced(tx, record.Retired); err != nil {
			return err
		}
		if cold {
			if err := d.prune(tx, record.Retired); err != nil {
				return err
			}
		}
	}
	if record.File == nil {
		return keys.Delete(key)
	}
	f := *record.File
	id := []byte(f.ID)
	uploads := tx.Bucket(uploadsKey)
	b := uploads.Bucket(id)
	if cold {
		var err error
		b, err = uploads.CreateBucket(id)
		if err != nil {
			return err
		}
		for i, s := range record.Stripes {
			if err = b.Put(stripeKey(int64(i)), s); err != nil {
				return err
			}
		}
	}
	if b == nil || int64(len(record.Stripes)) != f.Stripes {
		return core.Fail(core.InvalidUpstreamResponse, nil)
	}
	var u uploadRecord
	if !cold {
		if err := decode(b.Get(headerKey), &u); err != nil {
			return err
		}
	}
	u.Complete = true
	if err := b.Put(headerKey, encode(u)); err != nil {
		return err
	}
	if err := tx.Bucket(filesKey).Put(id, encode(f)); err != nil {
		return err
	}
	if err := tx.Bucket(refsKey).Put(id, key); err != nil {
		return err
	}
	if err := queueGarbage(tx, f.ID, u); err != nil {
		return err
	}
	return keys.Put(key, id)
}

func decodeCatalog(raw []byte, position catalogPosition) (record catalogRecord, err error) {
	if err = decode(raw, &record); err == nil && record.Position != position {
		err = core.Fail(core.InvalidUpstreamResponse, errors.New("invalid catalog chain"))
	}
	return
}

func (d *Driver) restoreCatalog(ctx context.Context) error {
	pos := d.position()
	raw, err := d.probeCatalog(ctx, 0, true)
	if err != nil {
		return err
	}
	if raw == nil {
		return os.ErrNotExist
	}
	first, err := decodeCatalog(raw, pos)
	if err != nil {
		return err
	}
	g := first.Geometry
	if g == nil || g.Membership != 1 {
		return core.Fail(core.InvalidRequest, errors.New("invalid catalog genesis"))
	}
	if err := d.matchLayout(*g); err != nil {
		return err
	}
	g.Version = poolFormat
	d.layout = *g
	pos = nextCatalog(pos, raw)
	// The local index is private during restore. Transaction rollback keeps an
	// incomplete remote prefix from becoming a local writable database.
	err = d.db.Update(func(tx *bolt.Tx) error {
		for _, key := range poolBuckets {
			if _, err := tx.CreateBucket(key); err != nil {
				return err
			}
		}
		cfg := tx.Bucket(configKey)
		if err := cfg.Put(headerKey, encode(*g)); err != nil {
			return err
		}
		for id, member := range first.Members {
			if err := tx.Bucket(membersKey).Put([]byte(id), member); err != nil {
				return err
			}
		}
		if err := d.matchMembers(tx, true); err != nil {
			return err
		}
		for {
			raw, err := d.probeCatalog(ctx, pos.Next, true)
			if err != nil {
				return err
			}
			if raw == nil {
				break
			}
			record, err := decodeCatalog(raw, pos)
			if err != nil {
				return err
			}
			if err := d.applyCatalog(tx, record, true); err != nil {
				return err
			}
			pos = nextCatalog(pos, raw)
		}
		if err := d.matchMembers(tx, false); err != nil {
			return err
		}
		pos.ReadOnly = true
		return cfg.Put(catalogHeadKey, encode(pos))
	})
	if err == nil {
		d.freezeCatalog(errRestored)
	}
	return err
}
