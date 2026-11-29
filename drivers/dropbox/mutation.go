package dropbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"

	core "github.com/nostalume/mountweave"
)

// RemoveWithDisposition recycles a regular file at the selected native revision.
func (d *Driver) RemoveWithDisposition(ctx context.Context, address core.NativeAddress, options core.RemoveOptions) (change core.Change, err error) {
	change.Effect = core.Unchanged
	if !d.allowCreate || address.Namespace() != core.TreeNamespace ||
		options.Disposition != core.RemoveTrash || !options.When.Empty() ||
		(options.Target != "" && options.Target != core.RemoveNonDirectory) {
		return change, core.Fail(core.UnsupportedOperation, nil)
	}
	file, err := d.resolve(ctx, address.Value())
	if err != nil {
		return change, err
	}
	if file.meta.Kind != core.File || file.symlink {
		return change, core.Fail(core.NotFile, nil)
	}
	if file.revision == "" {
		return change, core.Fail(core.InvalidUpstreamResponse, errors.New("Dropbox did not supply the file revision"))
	}
	req, err := rpcRequest(ctx, "/files/delete_v2", map[string]string{"path": file.ID, "parent_rev": file.revision})
	if err != nil {
		return change, err
	}
	req.GetBody = nil
	response, entered, err := d.do(req)
	if entered {
		change.Effect = core.Unknown
	}
	if err != nil {
		return change, err
	}
	defer func() { err = errors.Join(err, d.closeBody(response.Body, false), ctx.Err()) }()
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		change.Effect = core.Unchanged
		return change, core.Fail(core.UpstreamAccessDenied, nil)
	case http.StatusConflict:
		change.Effect = core.Unchanged
		return change, core.Fail(core.UpstreamFailure, errors.New("Dropbox rejected recycling the selected file revision"))
	case http.StatusTooManyRequests:
		return change, core.Fail(core.UpstreamThrottled, nil)
	default:
		return change, core.Fail(core.UpstreamFailure, fmt.Errorf("Dropbox recycle returned HTTP %d", response.StatusCode))
	}
	var reply struct {
		Metadata nativeMetadata `json:"metadata"`
	}
	if err := d.readJSON(response, &reply, false); err != nil {
		return change, err
	}
	if m := reply.Metadata; m.Tag != "file" || m.ID != file.ID || m.Revision != file.revision {
		return change, core.Fail(core.InvalidUpstreamResponse, errors.New("Dropbox recycle receipt did not match the selected file and revision"))
	}
	return core.Change{Effect: core.Applied, Before: core.TargetPresent}, nil
}

// Relocate moves a selected native item to an exact child of an admitted parent.
func (d *Driver) Relocate(ctx context.Context, source, target core.NativeAddress, policies ...core.MoveOptions) (core.Change, error) {
	unchanged := core.Change{Effect: core.Unchanged}
	if len(policies) > 1 {
		return unchanged, core.Fail(core.InvalidRequest, nil)
	}
	if len(policies) == 1 && (!policies[0].Source.Empty() || !policies[0].Target.Empty() ||
		policies[0].Existing != "" && policies[0].Existing != core.CreateNew) {
		return unchanged, core.Fail(core.UnsupportedOperation, nil)
	}
	_, change, err := d.relocate(ctx, source, target, false)
	return change, err
}

// RelocateInto moves a selected item to a directory, letting Dropbox assign
// an available name on collision.
func (d *Driver) RelocateInto(ctx context.Context, source, directory core.NativeAddress) (string, core.Change, error) {
	return d.relocate(ctx, source, directory, true)
}

func (d *Driver) relocate(ctx context.Context, source, target core.NativeAddress, into bool) (actual string, result core.Change, err error) {
	result.Effect = core.Unchanged
	if !d.allowCreate || source.Namespace() != core.TreeNamespace || target.Namespace() != core.TreeNamespace {
		return "", result, core.Fail(core.UnsupportedOperation, nil)
	}
	from, to := source.Value(), target.Value()
	if err := d.admit(ctx, from); err != nil {
		return "", result, err
	}
	if err := core.ValidatePath(to); err != nil {
		return "", result, err
	}
	if from == "/" || core.Within(to, from) || !into && to == "/" {
		return "", result, core.Fail(core.InvalidRequest, nil)
	}
	directory, name := path.Dir(to), path.Base(to)
	if into {
		directory, name = to, path.Base(from)
		if strings.EqualFold(path.Dir(from), directory) {
			return "", result, core.Fail(core.InvalidRequest, nil)
		}
	} else if strings.EqualFold(from, to) {
		return "", result, core.Fail(core.UnsupportedOperation, nil)
	}
	entry, err := d.walk(ctx, from)
	if err != nil {
		return "", result, err
	}
	if entry.symlink {
		return "", result, core.Fail(core.UnsupportedOperation, nil)
	}
	parent, err := d.walk(ctx, directory)
	if err != nil {
		return "", result, err
	}
	if parent.meta.Kind != core.Directory {
		return "", result, core.Fail(core.NotDirectory, nil)
	}
	if parent.ID != "" && core.ValidatePath(parent.pathLower) != nil {
		return "", result, core.Fail(core.InvalidUpstreamResponse, nil)
	}
	req, err := rpcRequest(ctx, "/files/move_v2", map[string]any{
		"from_path": entry.ID, "to_path": childPath(parent, name),
		"autorename": into, "allow_ownership_transfer": false,
	})
	if err != nil {
		return "", result, err
	}
	req.GetBody = nil
	response, entered, err := d.do(req)
	if entered {
		result.Effect = core.Unknown
	}
	if err != nil {
		return "", result, err
	}
	defer func() { err = errors.Join(err, d.closeBody(response.Body, false), ctx.Err()) }()
	if response.StatusCode != http.StatusOK {
		_, failure := d.failure(response, relocationFailure)
		switch core.CodeOf(failure) {
		case core.AlreadyExists:
			return "", core.Change{Effect: core.Unchanged, Before: core.TargetPresent}, failure
		case core.NotDirectory, core.UpstreamAccessDenied:
			result.Effect = core.Unchanged
		}
		return "", result, failure
	}
	var receipt struct {
		Metadata nativeMetadata `json:"metadata"`
	}
	if err := d.readJSON(response, &receipt, false); err != nil {
		return "", result, err
	}
	moved, err := accept(receipt.Metadata, false)
	if err != nil {
		return "", result, err
	}
	actual = moved.meta.Name
	if moved.ID != entry.ID || !into && actual != name || moved.meta.Kind != entry.meta.Kind || moved.symlink ||
		!strings.EqualFold(moved.pathLower, parent.pathLower+"/"+actual) {
		return "", result, core.Fail(core.InvalidUpstreamResponse, errors.New("Dropbox relocation receipt did not match the selected item and destination"))
	}
	return actual, core.Change{Effect: core.Applied, Before: core.TargetMissing}, nil
}

var (
	_ core.DispositionRemover = (*Driver)(nil)
	_ core.Relocator          = (*Driver)(nil)
	_ core.DirectoryRelocator = (*Driver)(nil)
)
