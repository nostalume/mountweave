package pool

import (
	"context"
	"crypto/rand"
	"errors"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

type MaintenanceKind string

const (
	RepairWork  MaintenanceKind = "repair"
	DrainWork   MaintenanceKind = "drain"
	CollectWork MaintenanceKind = "collect"
)

type MaintenanceRequest struct {
	Kind   MaintenanceKind
	Member string // Required only for drain.
}

// MaintenanceJob is the durable intent and latest acknowledged batch receipt.
// Last is not an exactly-once cumulative counter: a crash may repeat a batch.
// Done marks one finite pass, not a promise that future writes need no repair.
type MaintenanceJob struct {
	ID         string
	Generation string
	Request    MaintenanceRequest
	Done       bool
	Last       Maintenance
}

// MaintenanceOptions fences delayed commands against a forgotten/reused ID.
// It is neither authorization nor a lease across multiple Pool owners.
type MaintenanceOptions struct{ ExpectedGeneration string }

func (r *maintenanceRecord) expect(options []MaintenanceOptions) error {
	if len(options) > 1 || (len(options) == 1 && options[0].ExpectedGeneration == "") {
		return core.Fail(core.InvalidRequest, nil)
	}
	if len(options) == 1 && options[0].ExpectedGeneration != r.Generation {
		return core.Fail(core.AlreadyExists, nil)
	}
	return nil
}

type maintenanceRecord struct {
	MaintenanceJob
	Scan drainState
}

func decodeJob(raw []byte) (job maintenanceRecord, err error) {
	err = decode(raw, &job)
	if err == nil && job.Generation == "" {
		err = core.Fail(core.InvalidUpstreamResponse, nil)
	}
	return job, err
}

func (d *Driver) commitJob(ctx context.Context, run func(*bolt.Tx) error) (core.Change, error) {
	effect := core.Unchanged
	err := d.update(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := run(tx); err != nil {
			return err
		}
		effect = core.Unknown
		return nil
	})
	if err == nil {
		effect = core.Applied
	}
	return core.Change{Effect: effect}, errors.Join(err, ctx.Err())
}

// PlanMaintenance durably accepts a caller-chosen ID. Repeating the same ID and
// request is unchanged and does not replay a completed pass; another request at
// that ID is rejected. No work is started and no queue becomes an authority.
func (d *Driver) PlanMaintenance(ctx context.Context, id string, request MaintenanceRequest) (core.Change, error) {
	if !core.ValidName(id) || len(id) > 128 ||
		(request.Kind != RepairWork && request.Kind != DrainWork && request.Kind != CollectWork) ||
		(request.Kind == DrainWork && !core.ValidName(request.Member)) ||
		(request.Kind != DrainWork && request.Member != "") {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer o.finish()
	repeated := false
	change, err := d.commitJob(o.ctx, func(tx *bolt.Tx) error {
		b := tx.Bucket(jobsKey)
		if raw := b.Get([]byte(id)); raw != nil {
			old, err := decodeJob(raw)
			if err != nil {
				return err
			}
			if old.Request != request {
				return core.Fail(core.AlreadyExists, nil)
			}
			repeated = true
			return nil
		}
		if request.Kind == DrainWork {
			m, err := findMember(tx, request.Member)
			if err != nil {
				return err
			}
			if m.Removed {
				return core.Fail(core.MountUnavailable, nil)
			}
		}
		job := maintenanceRecord{MaintenanceJob: MaintenanceJob{ID: id, Generation: rand.Text(), Request: request}}
		return b.Put([]byte(id), encode(job))
	})
	if repeated && change.Effect == core.Applied {
		change.Effect = core.Unchanged
	}
	return change, err
}

// MaintenanceJobs returns up to limit intents ordered by ID, strictly after
// after. The host retains/removes terminal receipts explicitly, and may submit
// unfinished IDs to the existing task.Queue with RunMaintenance as its closure.
func (d *Driver) MaintenanceJobs(ctx context.Context, after string, limit int) (jobs []MaintenanceJob, err error) {
	if limit < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer o.finish()
	err = d.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(jobsKey)
		cursor := b.Cursor()
		k, raw := cursor.Seek([]byte(after))
		if string(k) == after {
			k, raw = cursor.Next()
		}
		for k != nil && len(jobs) < limit {
			if err := o.ctx.Err(); err != nil {
				return err
			}
			record, err := decodeJob(raw)
			if err != nil {
				return err
			}
			jobs = append(jobs, record.MaintenanceJob)
			k, raw = cursor.Next()
		}
		return nil
	})
	return
}

func findJob(tx *bolt.Tx, id string) (maintenanceRecord, error) {
	raw := tx.Bucket(jobsKey).Get([]byte(id))
	if raw == nil {
		return maintenanceRecord{}, core.Fail(core.NotFound, nil)
	}
	return decodeJob(raw)
}

// MaintenanceStatus reads the latest committed intent without loading shard data.
func (d *Driver) MaintenanceStatus(ctx context.Context, id string) (job MaintenanceJob, err error) {
	o, err := d.begin(ctx)
	if err != nil {
		return job, err
	}
	defer o.finish()
	err = d.db.View(func(tx *bolt.Tx) error {
		r, e := findJob(tx, id)
		job = r.MaintenanceJob
		return e
	})
	return job, err
}

// RunMaintenance resumes one bounded batch from its persisted checkpoint. Native
// receipts are saved before progress. A crash between them replays only safe,
// conditional work; it never publishes an incomplete borrowed user stream.
func (d *Driver) RunMaintenance(ctx context.Context, id string, limit int, options ...MaintenanceOptions) (job MaintenanceJob, err error) {
	o, err := d.maintenanceStart(ctx, limit)
	if err != nil {
		return job, err
	}
	defer o.finish()
	defer d.maintenance.Unlock()
	var record maintenanceRecord
	err = d.db.View(func(tx *bolt.Tx) error {
		var e error
		record, e = findJob(tx, id)
		return e
	})
	if err != nil {
		return job, err
	}
	if err = record.expect(options); err != nil {
		return job, err
	}
	if record.Done {
		return record.MaintenanceJob, nil
	}
	switch record.Request.Kind {
	case RepairWork:
		record.Last, err = d.repair(o, limit, &record.Scan.Cursor)
	case DrainWork:
		record.Last, err = d.drain(o, record.Request.Member, limit, &record.Scan)
	case CollectWork:
		record.Last, err = d.collect(o, limit, &record.Scan.Cursor)
	default:
		return record.MaintenanceJob, core.Fail(core.InvalidUpstreamResponse, nil)
	}
	record.Done = err == nil && !record.Last.More
	saveErr := d.update(func(tx *bolt.Tx) error { return tx.Bucket(jobsKey).Put([]byte(id), encode(record)) })
	return record.MaintenanceJob, errors.Join(err, saveErr, o.ctx.Err())
}

// ForgetMaintenance drops an inactive intent/receipt without undoing effects.
// Private object ownership remains in the shard ledger. A running batch must
// first acknowledge cancellation/return. Reusing the ID creates a new pass.
func (d *Driver) ForgetMaintenance(ctx context.Context, id string, options ...MaintenanceOptions) (core.Change, error) {
	o, err := d.maintenanceStart(ctx, 1)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer o.finish()
	defer d.maintenance.Unlock()
	return d.commitJob(o.ctx, func(tx *bolt.Tx) error {
		b := tx.Bucket(jobsKey)
		record, err := findJob(tx, id)
		if err != nil {
			return err
		}
		if err = record.expect(options); err != nil {
			return err
		}
		return b.Delete([]byte(id))
	})
}
