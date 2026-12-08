package pool

import (
	"context"
	"crypto/sha256"
	"errors"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

// Repair verifies committed stripes and restores missing/corrupt shards onto
// eligible private members. It never publishes an interrupted user upload.
// Every switched location has been read back and verified; old objects remain
// owned until Collect, including unreachable or uncertain locations.
func (d *Driver) Repair(ctx context.Context, limit int) (Maintenance, error) {
	o, err := d.maintenanceStart(ctx, limit)
	if err != nil {
		return Maintenance{}, err
	}
	defer o.finish()
	defer d.maintenance.Unlock()
	return d.repair(o, limit, &d.repairCursor)
}

func (d *Driver) repair(o *operation, limit int, cursor *scanCursor) (result Maintenance, err error) {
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
		work, found, scanErr := d.liveStripe(cursor)
		if scanErr != nil || !found {
			err = scanErr
			break
		}
		result.Visited++
		if !work.Live {
			continue
		}
		// Validate recorded placement before making native requests.
		var f fileRecord
		err = d.db.View(func(tx *bolt.Tx) error { return decode(tx.Bucket(filesKey).Get([]byte(work.ID)), &f) })
		if err != nil {
			break
		}
		work.Stripe, err = d.stripe(f, work.Index)
		if err != nil {
			break
		}
		if buffers == nil {
			if err = d.reserve(o.ctx, d.layout.ShardBytes); err != nil {
				break
			}
			buffers = d.buffers(d.layout.ShardBytes)
		}
		failures, loadErr := d.loadVerified(o.ctx, work.Stripe, buffers, -1)
		if loadErr != nil {
			err = loadErr
			break
		}
		exclude := make(map[string]bool)
		for slot, failure := range failures {
			// Missing/corrupt objects do not alone make an attached root unwritable.
			if failure != nil && core.CodeOf(failure) != core.NotFound && core.CodeOf(failure) != core.InvalidUpstreamResponse {
				exclude[work.Stripe.Shards[slot].Member] = true
			}
		}
		width := d.layout.shardWidth(work.Stripe)
		for slot, failure := range failures {
			if failure == nil {
				continue
			}
			changed, placeErr := d.placeShard(o, &work, slot, buffers[slot][:width], exclude, false)
			if changed {
				result.Changed++
				result.Bytes += int64(width)
			}
			if placeErr != nil {
				err = placeErr
				break
			}
		}
		if err != nil {
			break
		}
	}
	if err != nil {
		*cursor = scanCursor{}
	}
	result.More = cursor.ID != "" || err != nil
	return result, errors.Join(err, o.ctx.Err())
}

// loadVerified reuses the caller's stripe budget. Missing slots have zero length
// but retain capacity, so the codec reconstructs into the same buffers.
// skip is an already-failed source, avoiding its repeated native request in Drain.
func (d *Driver) loadVerified(ctx context.Context, s stripeRecord, buffers [][]byte, skip int) ([]error, error) {
	shards, failures := make([][]byte, len(s.Shards)), make([]error, len(s.Shards))
	width := d.layout.shardWidth(s)
	for slot := range shards {
		shards[slot] = buffers[slot][:0]
	}
	count := len(shards)
	if skip >= 0 {
		// With one parity shard, recovery needs every other slot.
		failures[skip] = core.Fail(core.MountUnavailable, nil)
		count--
	}
	parallel(count, d.opts.Concurrency, func(slot int) {
		if skip >= 0 && slot >= skip {
			slot++
		}
		payload := buffers[slot][:width]
		failures[slot] = d.readShard(ctx, s.Shards[slot], payload)
		if failures[slot] == nil {
			shards[slot] = payload
		}
	})
	valid := 0
	for i, failure := range failures {
		var cleanup *cleanupFailure
		if errors.As(failure, &cleanup) {
			return nil, failure
		}
		if len(shards[i]) != 0 {
			valid++
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if valid < d.layout.Data {
		return nil, core.Fail(core.UpstreamFailure, errors.Join(errors.New("insufficient verified shards for repair"), errors.Join(failures...)))
	}
	if valid != len(shards) {
		if err := d.codec.Reconstruct(shards); err != nil {
			return nil, core.Fail(core.InvalidUpstreamResponse, err)
		}
		for slot := range shards {
			if sha256.Sum256(shards[slot]) != s.Shards[slot].Hash {
				return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("reconstructed shard checksum mismatch"))
			}
		}
	}
	return failures, nil
}
