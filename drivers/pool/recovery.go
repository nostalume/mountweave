package pool

import (
	"context"
	"errors"

	core "github.com/nostalume/mountweave"
)

// PrivateUpload names a never-reused immutable tree member attempt.
type PrivateUpload struct {
	Path   string
	Size   int64
	SHA256 [32]byte
}

// UploadResolver is an optional member capability for native reconciliation.
// Applied proves exact bytes/hash and terminal creation; Unchanged proves final
// absence. Both MUST exclude any delayed writer creating/changing this key later.
// A list, Stat or hash without that native termination proof is insufficient.
// Unknown/Incomplete leaves the original receipt and charge intact. A confirmed
// terminal receipt survives an accompanying error, including cancellation.
// The member owns native operation IDs/checkpoints needed to establish this fact.
type UploadResolver interface {
	ResolveUpload(context.Context, PrivateUpload) (core.Change, error)
}

// privateFileRemover guards removal of an immutable shard. Whether a provider
// releases quota after this delete depends on its retention policy.
type privateFileRemover interface {
	RemovePrivateFile(context.Context, core.NativeAddress) (core.Change, error)
}

func (d *Driver) resolveUpload(ctx context.Context, r shardRecord, size int64) (core.Effect, error) {
	u, err := d.borrowMember(ctx, r.Member)
	if err != nil {
		return core.Unknown, errors.Join(ErrUncertain, err)
	}
	defer u.finish()
	resolver, ok := u.native.(UploadResolver)
	if !ok || u.owner.namespace != core.TreeNamespace {
		return core.Unknown, ErrUncertain
	}
	change, err := resolver.ResolveUpload(u.ctx, PrivateUpload{Path: r.Path, Size: size, SHA256: r.Hash})
	if change.Effect != core.Applied && change.Effect != core.Unchanged {
		return core.Unknown, errors.Join(ErrUncertain, err, u.ctx.Err())
	}
	return change.Effect, errors.Join(err, u.ctx.Err())
}

func (d *Driver) removeShard(ctx context.Context, r shardRecord) (core.Change, error) {
	u, err := d.borrowMember(ctx, r.Member)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer u.finish()
	target := u.address(r.Path)
	if remover, ok := u.native.(privateFileRemover); ok && u.owner.reclaimOnDelete {
		change, err := remover.RemovePrivateFile(u.ctx, target)
		return change, errors.Join(err, u.ctx.Err())
	}
	if remover, ok := u.native.(core.DispositionRemover); ok {
		change, err := remover.RemoveWithDisposition(u.ctx, target, core.RemoveOptions{Disposition: core.RemovePermanent, Target: core.RemoveNonDirectory})
		return change, errors.Join(err, u.ctx.Err())
	}
	if remover, ok := u.native.(core.Remover); ok && u.owner.reclaimOnDelete {
		change, err := remover.Remove(u.ctx, target)
		return change, errors.Join(err, u.ctx.Err())
	}
	return core.Change{Effect: core.Unchanged}, core.Fail(core.UnsupportedOperation, errors.New("private delete has no confirmed quota reclamation"))
}
