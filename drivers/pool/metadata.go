package pool

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

var configKey = []byte("config")
var filesKey = []byte("files")
var uploadsKey = []byte("uploads")
var headerKey = []byte("header")
var membersKey = []byte("members")
var entriesKey = []byte("entries")
var refsKey = []byte("references")
var garbageKey = []byte("garbage")
var jobsKey = []byte("maintenance")
var poolBuckets = [][]byte{configKey, filesKey, uploadsKey, membersKey, entriesKey, refsKey, garbageKey, jobsKey}

const (
	poolFormat      = 4
	fullWidthFormat = 3
	poolCodec       = "reedsolomon-vandermonde-gf256-v1"
)

type memberRecord struct {
	ID, Identity, FailureDomain string
	Namespace                   core.Namespace `json:",omitempty"`
	MaxBytes, UsedBytes         int64
	Draining, Removed           bool
	Policy                      uint64
}

func (m memberRecord) sameRoot(other memberRecord) bool {
	return m.Identity == other.Identity && m.FailureDomain == other.FailureDomain && m.Namespace == other.Namespace
}

type layout struct {
	Version, Data, Parity, ShardBytes int
	Codec                             string
	Membership                        uint64
}
type fileRecord struct {
	ID              string
	Length, Stripes int64
	ModifiedAt      time.Time `json:",omitzero"`
}
type uploadRecord struct {
	Complete         bool
	Objects, Garbage int64
}
type shardRecord struct {
	Member, Path string
	Attempt      int
	Hash         [32]byte
	Effect       core.Effect
	Reclaimed    bool `json:",omitempty"`
}
type stripeRecord struct {
	Bytes       int
	ShardBytes  int `json:",omitempty"`
	Membership  uint64
	NextAttempt int
	Shards      []shardRecord
	Abandoned   []shardRecord `json:",omitempty"`
}

func (l layout) stripeBytes() int64 {
	return int64(l.Data) * int64(l.ShardBytes)
}

func (l layout) widthFor(bytes int64) int {
	return int(stripeCount(min(bytes, l.stripeBytes()), int64(l.Data)))
}

func (l layout) shardWidth(s stripeRecord) int {
	if s.ShardBytes == 0 {
		return l.ShardBytes
	}
	return s.ShardBytes
}

func (l layout) validWidth(s stripeRecord) bool {
	return s.Bytes > 0 && int64(s.Bytes) <= l.stripeBytes() &&
		(s.ShardBytes == 0 || s.ShardBytes == l.widthFor(int64(s.Bytes)))
}

func encode(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
func decode(b []byte, v any) error {
	if b == nil {
		return core.Fail(core.InvalidUpstreamResponse, errors.New("missing pool metadata"))
	}
	if err := json.Unmarshal(b, v); err != nil {
		return core.Fail(core.InvalidUpstreamResponse, err)
	}
	return nil
}
func stripeKey(index int64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(index))
	return b[:]
}
func stripeCount(length, size int64) int64 {
	n := length / size
	if length%size != 0 {
		n++
	}
	return n
}
func shardPath(id string, stripe int64, slot, attempt int) string {
	return fmt.Sprintf("/%s-%x-%x-%x", id, stripe, slot, attempt)
}

// ErrIncompatibleFormat identifies a Pool database from a different format.
var ErrIncompatibleFormat = errors.New("use the previous Pool version to read legacy metadata")

func (d *Driver) matchLayout(stored layout) error {
	if stored.Version != poolFormat && stored.Version != fullWidthFormat {
		return core.Fail(core.InvalidRequest, ErrIncompatibleFormat)
	}
	if stored.Codec != poolCodec || stored.Membership == 0 || stored.Data != d.opts.DataShards || stored.Parity != d.opts.ParityShards || stored.ShardBytes != d.opts.ShardBytes {
		return core.Fail(core.InvalidRequest, errors.New("stored pool layout must match"))
	}
	return nil
}

func (d *Driver) matchMembers(tx *bolt.Tx, catalogOnly bool) error {
	for _, m := range d.opts.Members {
		if catalogOnly && !d.isCatalogMember(m.ID) {
			continue
		}
		stored, err := findMember(tx, m.ID)
		if err != nil {
			return err
		}
		if stored.Removed || !stored.sameRoot(m.record()) {
			return core.Fail(core.InvalidRequest, errors.New("stored member identity and namespace must match"))
		}
	}
	return d.matchCatalogMembers(tx)
}

func (d *Driver) matchCatalogMembers(tx *bolt.Tx) error {
	a, err := findMember(tx, d.opts.CatalogMembers[0])
	b, otherErr := findMember(tx, d.opts.CatalogMembers[1])
	if err != nil || otherErr != nil || a.Removed || b.Removed || a.FailureDomain == b.FailureDomain {
		return core.Fail(core.InvalidRequest, errors.New("catalog members must use different failure domains"))
	}
	return nil
}

func (d *Driver) initialize(requireExisting bool) error {
	err := d.db.View(func(tx *bolt.Tx) error {
		if cfg := tx.Bucket(configKey); cfg != nil && cfg.Get(headerKey) != nil {
			if err := decode(cfg.Get(headerKey), &d.layout); err != nil {
				return err
			}
			if err := d.matchLayout(d.layout); err != nil {
				return err
			}
			for _, key := range poolBuckets {
				if tx.Bucket(key) == nil {
					return core.Fail(core.InvalidUpstreamResponse, errors.New("missing pool metadata bucket"))
				}
			}
			return d.matchMembers(tx, false)
		}
		if key, _ := tx.Cursor().First(); key != nil {
			return core.Fail(core.InvalidRequest, errors.New("unrecognized pool database"))
		}
		return os.ErrNotExist
	})
	if err != os.ErrNotExist || requireExisting {
		return err
	}
	// The database writer lock keeps the empty index private until provisioning.
	d.layout = layout{
		Version: poolFormat, Codec: poolCodec, Membership: 1,
		Data: d.opts.DataShards, Parity: d.opts.ParityShards, ShardBytes: d.opts.ShardBytes,
	}
	if len(d.opts.Members) < d.layout.Data+d.layout.Parity {
		return core.Fail(core.InvalidRequest, errors.New("initial membership cannot satisfy the layout"))
	}
	return d.db.Update(func(tx *bolt.Tx) error {
		if err := createIndex(tx, d.layout); err != nil {
			return err
		}
		for _, m := range d.opts.Members {
			if err := tx.Bucket(membersKey).Put([]byte(m.ID), encode(m.record())); err != nil {
				return err
			}
		}
		return d.matchCatalogMembers(tx)
	})
}

func createIndex(tx *bolt.Tx, geometry layout) error {
	for _, key := range poolBuckets {
		if _, err := tx.CreateBucket(key); err != nil {
			return err
		}
	}
	return tx.Bucket(configKey).Put(headerKey, encode(geometry))
}

func (d *Driver) update(run func(*bolt.Tx) error) error {
	d.mu.Lock()
	stopped := d.writeErr
	d.mu.Unlock()
	if stopped != nil {
		return stopped
	}
	var callbackErr error
	err := d.db.Update(func(tx *bolt.Tx) error { callbackErr = run(tx); return callbackErr })
	if err != nil && callbackErr == nil {
		d.mu.Lock()
		d.writeErr = core.Fail(core.UpstreamFailure, err)
		d.mu.Unlock()
	}
	return err
}
func changeUsage(tx *bolt.Tx, id string, delta int64) error {
	var m memberRecord
	b := tx.Bucket(membersKey)
	if err := decode(b.Get([]byte(id)), &m); err != nil {
		return err
	}
	if delta > 0 && (m.Removed || delta > math.MaxInt64-m.UsedBytes || (m.MaxBytes > 0 && delta > m.MaxBytes-m.UsedBytes)) {
		return core.Fail(core.CapacityExceeded, nil)
	}
	if delta < -m.UsedBytes {
		return core.Fail(core.InvalidUpstreamResponse, nil)
	}
	m.UsedBytes += delta
	return b.Put([]byte(id), encode(m))
}
func countOutstanding(s stripeRecord, deltas map[string]int64, sign int64) (total, garbage int64) {
	for group, shards := range [2][]shardRecord{s.Shards, s.Abandoned} {
		for _, r := range shards {
			if !r.Reclaimed && r.Effect != core.Unchanged {
				deltas[r.Member] += sign
				total++
				if group != 0 {
					garbage++
				}
			}
		}
	}
	return
}
func queueGarbage(tx *bolt.Tx, id string, u uploadRecord) error {
	if !u.Complete || u.Garbage > 0 || tx.Bucket(refsKey).Get([]byte(id)) == nil {
		return tx.Bucket(garbageKey).Put([]byte(id), []byte{1})
	}
	return tx.Bucket(garbageKey).Delete([]byte(id))
}
func (d *Driver) putStripe(tx *bolt.Tx, id string, index int64, s stripeRecord, catalogBytes *int) error {
	if !d.layout.validWidth(s) {
		return core.Fail(core.InvalidUpstreamResponse, errors.New("invalid shard width"))
	}
	b := tx.Bucket(uploadsKey).Bucket([]byte(id))
	if b == nil {
		return core.Fail(core.InvalidUpstreamResponse, nil)
	}
	var old stripeRecord
	if raw := b.Get(stripeKey(index)); raw != nil {
		if err := decode(raw, &old); err != nil {
			return err
		}
	}
	width := d.layout.shardWidth(s)
	if old.Bytes != 0 && (old.Bytes != s.Bytes || d.layout.shardWidth(old) != width) {
		return core.Fail(core.InvalidUpstreamResponse, errors.New("stripe geometry changed"))
	}
	deltas := make(map[string]int64)
	oldObjects, oldGarbage := countOutstanding(old, deltas, -1)
	objects, garbage := countOutstanding(s, deltas, 1)
	for member, delta := range deltas {
		if delta != 0 {
			if err := changeUsage(tx, member, delta*int64(width)); err != nil {
				return err
			}
		}
	}
	var u uploadRecord
	if err := decode(b.Get(headerKey), &u); err != nil {
		return err
	}
	u.Objects += objects - oldObjects
	u.Garbage += garbage - oldGarbage
	if u.Objects < 0 || u.Garbage < 0 {
		return core.Fail(core.InvalidUpstreamResponse, nil)
	}
	if members := d.active[id]; members != nil {
		// The active generation already recorded members from its previous stripes.
		for member := range deltas {
			members[member] = true
		}
	}
	encoded := encode(s)
	if catalogBytes != nil {
		*catalogBytes += len(encoded) + 1 // One separator per stripe is covered by the outer object.
	}
	if err := b.Put(stripeKey(index), encoded); err != nil {
		return err
	}
	if objects != oldObjects || garbage != oldGarbage {
		if err := b.Put(headerKey, encode(u)); err != nil {
			return err
		}
	}
	return queueGarbage(tx, id, u)
}

func metadata(key string, f fileRecord) core.Metadata {
	n := f.Length
	entry := core.Metadata{
		Name: key, Kind: core.File, Size: &n,
		Evidence: core.Evidence{
			Validator: core.Validator{Domain: "pool-generation", Tag: "\"" + f.ID + "\""},
			Version:   core.Version(f.ID),
		},
	}
	if !f.ModifiedAt.IsZero() {
		entry.ModifiedAt = &f.ModifiedAt
	}
	return entry
}

func (d *Driver) stripe(f fileRecord, index int64) (s stripeRecord, err error) {
	err = d.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(uploadsKey).Bucket([]byte(f.ID))
		if b == nil {
			return core.Fail(core.InvalidUpstreamResponse, nil)
		}
		if err := decode(b.Get(stripeKey(index)), &s); err != nil {
			return err
		}
		return d.validateStripe(tx, f, index, s)
	})
	return
}

func (d *Driver) validateStripe(tx *bolt.Tx, f fileRecord, index int64, s stripeRecord) error {
	n, size := d.layout.Data+d.layout.Parity, d.layout.stripeBytes()
	if index < 0 || index >= f.Stripes || int64(s.Bytes) != min(size, f.Length-index*size) || !d.layout.validWidth(s) || len(s.Shards) != n || s.Membership == 0 {
		return core.Fail(core.InvalidUpstreamResponse, nil)
	}
	domains := make(map[string]bool)
	for slot, shard := range s.Shards {
		var member memberRecord
		if err := decode(tx.Bucket(membersKey).Get([]byte(shard.Member)), &member); err != nil {
			return err
		}
		if member.Removed || domains[member.FailureDomain] || shard.Reclaimed || shard.Effect != core.Applied || shard.Attempt < 0 || shard.Path != shardPath(f.ID, index, slot, shard.Attempt) {
			return core.Fail(core.InvalidUpstreamResponse, errors.New("invalid shard placement"))
		}
		domains[member.FailureDomain] = true
	}
	return nil
}
