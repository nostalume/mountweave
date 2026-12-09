package pool

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

// ErrUncertain requires provider-specific reconciliation of an upload, not a
// delete based on an absent Stat. Its reservation remains charged.
var ErrUncertain = errors.New("unconfirmed private upload requires reconciliation")

// Maintenance reports bounded, partial work. Visited counts stripe/boundary records;
// Changed counts reclaimed objects or published placements. Bytes counts their
// private bytes. More can remain true with no progress (pins or uncertain work).
type Maintenance struct {
	Visited, Changed int
	Bytes            int64
	More             bool
}
type scanCursor struct {
	ID    string
	Index int64
}
type drainState struct {
	Cursor scanCursor
	Policy uint64
}
type stripeWork struct {
	ID     string
	Index  int64
	Stripe stripeRecord
	Live   bool
}

// nextStripe uses a short transaction and a runtime cursor, not a whole-pool plan.
// Collection already holds state across the scan and its cleanup decision.
// A generation boundary has Index=-1 for intent cleanup.
func (d *Driver) nextStripe(cursor *scanCursor, kind MaintenanceKind) (work stripeWork, found bool, err error) {
	if kind != CollectWork {
		d.state.Lock()
		defer d.state.Unlock()
	}
	err = d.db.View(func(tx *bolt.Tx) error {
		root := tx.Bucket(uploadsKey)
		if kind == CollectWork {
			root = tx.Bucket(garbageKey)
		}
		c := root.Cursor()
		id, _ := c.Seek([]byte(cursor.ID))
		if id == nil {
			*cursor = scanCursor{}
			return nil
		}
		work.ID = string(id)
		work.Live = tx.Bucket(refsKey).Get(id) != nil
		b := tx.Bucket(uploadsKey).Bucket(id)
		if b == nil {
			return core.Fail(core.InvalidUpstreamResponse, nil)
		}
		index := int64(0)
		if work.ID == cursor.ID {
			index = cursor.Index
		}
		k, v := b.Cursor().Seek(stripeKey(index))
		if len(k) == 8 {
			work.Index = int64(binary.BigEndian.Uint64(k))
			if work.Index < 0 {
				return core.Fail(core.InvalidUpstreamResponse, nil)
			}
			if err := decode(v, &work.Stripe); err != nil {
				return err
			}
			if !d.layout.validWidth(work.Stripe) {
				return core.Fail(core.InvalidUpstreamResponse, errors.New("invalid shard width"))
			}
			*cursor = scanCursor{ID: work.ID, Index: work.Index + 1}
		} else {
			work.Index = -1
			*cursor = scanCursor{ID: work.ID + "\x00"}
		}
		found = true
		if kind != CollectWork {
			work.Live = work.Live && work.Index >= 0 && d.active[work.ID] == nil
		}
		if kind == RepairWork && work.Live {
			file, err := fileGeneration(tx, id)
			if err != nil {
				return err
			}
			return d.validateStripe(tx, file, work.Index, work.Stripe)
		}
		return nil
	})
	return
}

func (d *Driver) prune(tx *bolt.Tx, id string) error {
	b := tx.Bucket(uploadsKey).Bucket([]byte(id))
	if b == nil {
		return nil
	}
	var u uploadRecord
	if err := decode(b.Get(headerKey), &u); err != nil {
		return err
	}
	if d.active[id] != nil || d.pins[id] != 0 {
		return nil
	}
	if tx.Bucket(refsKey).Get([]byte(id)) == nil && u.Objects == 0 {
		if err := tx.Bucket(uploadsKey).DeleteBucket([]byte(id)); err != nil {
			return err
		}
		if err := tx.Bucket(filesKey).Delete([]byte(id)); err != nil {
			return err
		}
		return tx.Bucket(garbageKey).Delete([]byte(id))
	}
	return queueGarbage(tx, id, u)
}
func (d *Driver) maintenanceStart(ctx context.Context, limit int) (*operation, error) {
	if limit < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	err = d.writeErr
	d.mu.Unlock()
	if err != nil {
		o.finish()
		return nil, err
	}
	if !d.maintenance.TryLock() {
		o.finish()
		return nil, core.Fail(core.UpstreamThrottled, nil)
	}
	return o, nil
}

// Collect reclaims only inactive, unreferenced generations or abandoned placement
// attempts with no old readers. Unconfirmed uploads require terminal native
// reconciliation or remain charged. The roots are exclusive with never-reused keys.
func (d *Driver) Collect(ctx context.Context, limit int) (result Maintenance, err error) {
	o, err := d.maintenanceStart(ctx, limit)
	if err != nil {
		return result, err
	}
	defer o.finish()
	defer d.maintenance.Unlock()
	return d.collect(o, limit, &d.gcCursor)
}

func (d *Driver) collect(o *operation, limit int, cursor *scanCursor) (result Maintenance, err error) {
	result.More = true
	for result.Visited < limit {
		if cause := o.ctx.Err(); cause != nil {
			err = errors.Join(err, cause)
			break
		}
		d.state.Lock()
		d.mu.Lock()
		stopped := d.writeErr
		d.mu.Unlock()
		if stopped != nil {
			d.state.Unlock()
			return result, errors.Join(err, stopped)
		}
		work, found, scanErr := d.nextStripe(cursor, CollectWork)
		if scanErr != nil || !found {
			d.state.Unlock()
			err = errors.Join(err, scanErr)
			break
		}
		result.Visited++
		if d.active[work.ID] != nil || d.pins[work.ID] != 0 {
			*cursor = scanCursor{ID: work.ID + "\x00"}
			d.state.Unlock()
			continue
		}
		if work.Index < 0 {
			scanErr = d.update(func(tx *bolt.Tx) error { return d.prune(tx, work.ID) })
			d.state.Unlock()
			if scanErr != nil {
				err = errors.Join(err, scanErr)
				break
			}
			continue
		}
		d.state.Unlock()
		s := work.Stripe
		width := int64(d.layout.shardWidth(s))
		lists := [][]shardRecord{s.Abandoned}
		if !work.Live {
			lists = append(lists, s.Shards)
		}
		for _, list := range lists {
			for j := range list {
				r := &list[j]
				if r.Reclaimed || r.Effect == core.Unchanged {
					continue
				}
				if cause := o.ctx.Err(); cause != nil {
					err = errors.Join(err, cause)
					break
				}
				if r.Effect != core.Applied {
					resolved, resolveErr := d.resolveUpload(o.ctx, *r, width)
					if resolved == core.Applied || resolved == core.Unchanged {
						r.Effect = resolved
						if saveErr := d.saveStripe(work.ID, work.Index, s, nil); saveErr != nil {
							return result, errors.Join(err, resolveErr, saveErr)
						}
					}
					err = errors.Join(err, resolveErr)
					if r.Effect == core.Unchanged {
						result.Changed++
						result.Bytes += width
						continue
					}
					if r.Effect != core.Applied {
						continue
					}
				}
				change, removeErr := d.removeShard(o.ctx, *r)
				if removeErr == nil && change.Effect != core.Applied {
					removeErr = core.Fail(core.InvalidUpstreamResponse, nil)
				}
				code := core.CodeOf(removeErr)
				if change.Effect != core.Applied && !(change.Effect == core.Unchanged && code == core.NotFound) {
					err = errors.Join(err, removeErr)
					continue
				}
				r.Reclaimed = true
				result.Changed++
				result.Bytes += width
				if code == core.NotFound {
					removeErr = nil
				}
				err = errors.Join(err, removeErr)
				// Persist every acknowledged release; a lost delete confirmation is
				// safe to repeat because confirmed uploads cannot recreate this key.
				if saveErr := d.saveStripe(work.ID, work.Index, s, nil); saveErr != nil {
					return result, errors.Join(err, saveErr)
				}
			}
		}
		abandoned := len(s.Abandoned)
		s.Abandoned = slices.DeleteFunc(s.Abandoned, func(r shardRecord) bool {
			return r.Reclaimed || r.Effect == core.Unchanged
		})
		d.state.Lock()
		saveErr := d.update(func(tx *bolt.Tx) error {
			if len(s.Abandoned) != abandoned {
				if err := d.putStripe(tx, work.ID, work.Index, s, nil); err != nil {
					return err
				}
			}
			return d.prune(tx, work.ID)
		})
		d.state.Unlock()
		if saveErr != nil {
			err = errors.Join(err, saveErr)
			break
		}
	}
	stateErr := d.db.View(func(tx *bolt.Tx) error {
		k, _ := tx.Bucket(garbageKey).Cursor().First()
		result.More = k != nil
		return nil
	})
	return result, errors.Join(err, stateErr, o.ctx.Err())
}

// Drain stops new placement, then moves at most limit stripe records. It copies
// immutable shards, verifies the destination, and atomically switches locations.
// Old readers keep their source objects until Collect can prove them unused.
func (d *Driver) Drain(ctx context.Context, id string, limit int) (result Maintenance, err error) {
	o, err := d.maintenanceStart(ctx, limit)
	if err != nil {
		return result, err
	}
	defer o.finish()
	defer d.maintenance.Unlock()
	saved := d.drainCursors[id]
	result, err = d.drain(o, id, limit, &saved)
	d.drainCursors[id] = saved
	return
}

func (d *Driver) drain(o *operation, id string, limit int, saved *drainState) (result Maintenance, err error) {
	var policy uint64
	_, err = d.publishMember(o.ctx, func(tx *bolt.Tx) (memberRecord, error) {
		m, err := findMember(tx, id)
		if err != nil {
			return m, err
		}
		if m.Removed {
			return m, core.Fail(core.MountUnavailable, nil)
		}
		if !m.Draining {
			m.Draining = true
			m.Policy++
		}
		policy = m.Policy
		return m, nil
	})
	cursor := saved.Cursor
	if saved.Policy != policy {
		cursor = scanCursor{}
	}
	if err != nil {
		return result, err
	}
	var buffers [][]byte
	defer func() {
		if buffers != nil {
			d.release(d.layout.ShardBytes)
		}
	}()
	for result.Visited < limit {
		if err = o.ctx.Err(); err != nil {
			break
		}
		work, found, scanErr := d.nextStripe(&cursor, DrainWork)
		if scanErr != nil || !found {
			err = scanErr
			break
		}
		result.Visited++
		if !work.Live {
			cursor = scanCursor{ID: work.ID + "\x00"}
			continue
		}
		slot := -1
		for i, r := range work.Stripe.Shards {
			if r.Member == id {
				slot = i
				break
			}
		}
		if slot < 0 {
			continue
		}
		if buffers == nil {
			if err = d.reserve(o.ctx, d.layout.ShardBytes); err != nil {
				break
			}
			buffers = d.buffers(d.layout.ShardBytes)
		}
		payload := buffers[slot][:d.layout.shardWidth(work.Stripe)]
		moveErr := d.readShard(o.ctx, work.Stripe.Shards[slot], payload)
		if moveErr != nil && o.ctx.Err() == nil {
			var cleanup *cleanupFailure
			if !errors.As(moveErr, &cleanup) {
				if _, recoverErr := d.loadVerified(o.ctx, work.Stripe, buffers, slot); recoverErr == nil {
					moveErr = nil
				} else {
					moveErr = errors.Join(moveErr, recoverErr)
				}
			}
		}
		changed := false
		if moveErr == nil {
			changed, moveErr = d.placeShard(o, &work, slot, payload, nil, true)
		}
		if changed {
			result.Changed++
			result.Bytes += int64(len(payload))
		}
		if moveErr != nil {
			err = moveErr
			break
		}
	}
	if err != nil {
		cursor = scanCursor{}
	}
	d.state.Lock()
	var current memberRecord
	stateErr := d.db.View(func(tx *bolt.Tx) error {
		var err error
		current, err = findMember(tx, id)
		return err
	})
	if stateErr == nil && current.Policy != policy {
		cursor = scanCursor{}
		err = errors.Join(err, core.Fail(core.InvalidRequest, errors.New("drain policy changed")))
	}
	err = errors.Join(err, stateErr)
	*saved = drainState{Cursor: cursor, Policy: current.Policy}
	result.More = cursor.ID != "" || err != nil
	for _, members := range d.active {
		result.More = result.More || members[id]
	}
	d.state.Unlock()
	return result, errors.Join(err, o.ctx.Err())
}

func (d *Driver) placeShard(o *operation, work *stripeWork, slot int, payload []byte, exclude map[string]bool, draining bool) (bool, error) {
	s := work.Stripe
	old := s.Shards[slot]
	used := make(map[string]bool)
	d.state.Lock()
	err := d.update(func(tx *bolt.Tx) error {
		source, err := findMember(tx, old.Member)
		if err != nil {
			return err
		}
		if draining && !source.Draining {
			return core.Fail(core.InvalidRequest, errors.New("drain policy changed"))
		}
		var cfg layout
		if err := decode(tx.Bucket(configKey).Get(headerKey), &cfg); err != nil {
			return err
		}
		s.Membership = cfg.Membership
		for i, r := range s.Shards {
			if i == slot {
				continue
			}
			m, err := findMember(tx, r.Member)
			if err != nil {
				return err
			}
			used[m.FailureDomain] = true
		}
		eligible, err := d.candidates(tx, exclude, len(payload))
		if err != nil {
			return err
		}
		m, err := chooseMember(eligible, used, slot)
		if err != nil {
			return err
		}
		next := shardRecord{Member: m.ID, Path: shardPath(work.ID, work.Index, slot, s.NextAttempt), Attempt: s.NextAttempt, Hash: old.Hash}
		s.NextAttempt++
		s.Abandoned = append(s.Abandoned, next)
		return d.putStripe(tx, work.ID, work.Index, s, nil)
	})
	d.state.Unlock()
	if err != nil {
		return false, err
	}
	next := &s.Abandoned[len(s.Abandoned)-1]
	change, createErr := d.createShard(o.ctx, *next, bytes.NewReader(payload), int64(len(payload)))
	next.Effect, err = change.Effect, createErr
	if err == nil && change.Effect != core.Applied {
		err = core.Fail(core.InvalidUpstreamResponse, nil)
	}
	if err == nil {
		err = d.readShard(o.ctx, *next, payload)
	}
	if err == nil {
		published := s
		published.Shards, published.Abandoned = slices.Clone(s.Shards), slices.Clone(s.Abandoned)
		published.Shards[slot], published.Abandoned[len(published.Abandoned)-1] = *next, old
		change, publishErr := d.publishPlacement(o.ctx, work.ID, work.Index, published)
		if change.Effect == core.Applied {
			work.Stripe = published
			return true, publishErr
		}
		if change.Effect == core.Unknown {
			return false, publishErr
		}
		err = publishErr
	}
	saveErr := d.saveStripe(work.ID, work.Index, s, nil)
	if saveErr == nil {
		work.Stripe = s
	}
	return false, errors.Join(err, saveErr, o.ctx.Err())
}
