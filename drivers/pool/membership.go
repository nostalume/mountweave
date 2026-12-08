package pool

import (
	"context"
	"errors"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

// MemberInfo describes attached resources and private-byte accounting. Attached
// is not a claim that the provider is healthy. MaxBytes zero adds no pool cap.
type MemberInfo struct {
	ID, Identity, FailureDomain string
	Namespace                   core.Namespace
	MaxBytes, UsedBytes         int64
	Draining, Removed, Attached bool
	Retiring                    bool
}
type MemberPolicy struct {
	MaxBytes int64
	Draining bool
}

func (d *Driver) Members(ctx context.Context) (items []MemberInfo, err error) {
	o, err := d.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer o.finish()
	d.state.Lock()
	defer d.state.Unlock()
	err = d.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(membersKey).ForEach(func(_, raw []byte) error {
			if err := o.ctx.Err(); err != nil {
				return err
			}
			var m memberRecord
			if err := decode(raw, &m); err != nil {
				return err
			}
			runtime := d.members[m.ID]
			items = append(items, MemberInfo{ID: m.ID, Identity: m.Identity, FailureDomain: m.FailureDomain, Namespace: m.Namespace, MaxBytes: m.MaxBytes, UsedBytes: m.UsedBytes, Draining: m.Draining, Removed: m.Removed, Attached: !m.Removed && d.availableMember(m.ID) != nil, Retiring: runtime != nil && runtime.retiring})
			return nil
		})
	})
	return
}

// AddMember transfers Driver ownership only when Effect is Applied, including
// Applied with a cancellation error. Any other result leaves it with the caller;
// a metadata confirmation failure freezes writes without adopting the instance.
func (d *Driver) AddMember(ctx context.Context, m Member) (core.Change, error) {
	if !validMember(m) {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer o.finish()
	d.state.Lock()
	if d.members[m.ID] != nil {
		d.state.Unlock()
		return core.Change{Effect: core.Unchanged}, core.Fail(core.AlreadyExists, nil)
	}
	d.members[m.ID] = &memberRuntime{retiring: true, changing: true}
	d.state.Unlock()
	change, err := d.publishMember(o.ctx, func(tx *bolt.Tx) (memberRecord, error) {
		b := tx.Bucket(membersKey)
		if b.Get([]byte(m.ID)) != nil {
			return memberRecord{}, core.Fail(core.AlreadyExists, nil)
		}
		if err := b.ForEach(func(_, raw []byte) error {
			var old memberRecord
			if err := decode(raw, &old); err != nil {
				return err
			}
			if !old.Removed && old.Identity == m.Identity {
				return core.Fail(core.AlreadyExists, nil)
			}
			return nil
		}); err != nil {
			return memberRecord{}, err
		}
		return m.record(), nil
	})
	d.state.Lock()
	if change.Effect == core.Applied {
		d.members[m.ID] = newMemberRuntime(m.Driver, m.Namespace, m.ReclaimOnDelete)
	} else {
		delete(d.members, m.ID)
	}
	d.state.Unlock()
	return change, err
}

func validMember(m Member) bool {
	return m.MaxBytes >= 0 && core.ValidName(m.ID) && len(m.ID) <= 128 &&
		m.Identity != "" && len(m.Identity) <= 1024 && m.FailureDomain != "" && len(m.FailureDomain) <= 256 &&
		supportsMemberNamespace(m.Driver, m.Namespace)
}

func (m Member) record() memberRecord {
	return memberRecord{ID: m.ID, Identity: m.Identity, FailureDomain: m.FailureDomain, Namespace: m.Namespace, MaxBytes: m.MaxBytes}
}

func bumpMembership(tx *bolt.Tx) error {
	var cfg layout
	if err := decode(tx.Bucket(configKey).Get(headerKey), &cfg); err != nil {
		return err
	}
	cfg.Membership++
	return tx.Bucket(configKey).Put(headerKey, encode(cfg))
}

func findMember(tx *bolt.Tx, id string) (m memberRecord, err error) {
	raw := tx.Bucket(membersKey).Get([]byte(id))
	if raw == nil {
		return m, core.Fail(core.NotFound, nil)
	}
	err = decode(raw, &m)
	if err == nil && !supportsMemberNamespace(nil, m.Namespace) {
		err = core.Fail(core.InvalidUpstreamResponse, errors.New("invalid stored member namespace"))
	}
	return m, err
}

// ConfigureMember persists quota and placement policy. Draining disables new
// reservations but preserves existing reservations and all historical reads.
func (d *Driver) ConfigureMember(ctx context.Context, id string, policy MemberPolicy) (core.Change, error) {
	if policy.MaxBytes < 0 {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer o.finish()
	return d.publishMember(o.ctx, func(tx *bolt.Tx) (memberRecord, error) {
		m, err := findMember(tx, id)
		if err != nil {
			return m, err
		}
		if m.Removed {
			return m, core.Fail(core.MountUnavailable, nil)
		}
		if m.Draining != policy.Draining {
			m.Policy++
		}
		m.MaxBytes, m.Draining = policy.MaxBytes, policy.Draining
		return m, nil
	})
}

// RemoveMember requires draining and zero private reservations. Tombstones are
// retained so another account cannot reuse the old identity. Native Close runs
// once after removal and its failure remains owned, independently of the receipt.
func (d *Driver) RemoveMember(ctx context.Context, id string) (core.Change, error) {
	unchanged := core.Change{Effect: core.Unchanged}
	if d.isCatalogMember(id) {
		return unchanged, core.Fail(core.InvalidRequest, errors.New("catalog member cannot be removed"))
	}
	o, err := d.begin(ctx)
	if err != nil {
		return unchanged, err
	}
	defer o.finish()
	d.state.Lock()
	native := d.members[id]
	if native != nil && native.changing {
		d.state.Unlock()
		return unchanged, core.Fail(core.UpstreamThrottled, nil)
	}
	offline := native == nil
	if offline {
		native = newMemberRuntime(nil, core.TreeNamespace, false)
		d.members[id] = native
	}
	wasRetiring := native.retiring
	native.retiring, native.changing = true, true
	d.state.Unlock()
	change, err := d.publishMember(o.ctx, func(tx *bolt.Tx) (memberRecord, error) {
		m, err := findMember(tx, id)
		if err != nil {
			return m, err
		}
		if m.Removed {
			return m, core.Fail(core.AlreadyExists, nil)
		}
		if !m.Draining || m.UsedBytes != 0 {
			return m, core.Fail(core.CapacityExceeded, errors.New("member still owns private objects or reservations"))
		}
		m.Removed = true
		return m, nil
	})
	if change.Effect != core.Unchanged {
		native.cancel()
		<-native.idle
		err = errors.Join(err, native.close())
	}
	d.state.Lock()
	native.changing = false
	if change.Effect == core.Unchanged {
		native.retiring = wasRetiring
	}
	if offline {
		native.cancel()
		delete(d.members, id)
	}
	d.state.Unlock()
	return change, err
}
