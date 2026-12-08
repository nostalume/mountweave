package webdav

import (
	"context"
	"path"
	"strings"
	"time"

	core "github.com/nostalume/mountweave"
)

func markerTime(entry core.Entry) (*time.Time, error) {
	if entry.Size == nil || *entry.Size != 0 {
		return nil, core.Fail(core.PathAmbiguous, nil)
	}
	return entry.ModifiedAt, nil
}

func (h *Handler) inspectMarker(ctx context.Context, p core.Principal, marker core.Address) (*time.Time, error) {
	entry, err := h.files.Stat(ctx, p, core.Key(marker.Space(), marker.Value()))
	if core.CodeOf(err) == core.NotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return markerTime(entry)
}

func allowsMethod(allowed, method string) bool {
	for item := range strings.SplitSeq(allowed, ", ") {
		if item == method {
			return true
		}
	}
	return false
}

func (h *Handler) viewContext(ctx context.Context, address core.Address) (context.Context, error) {
	if h.options.Root.IsPrefix() {
		address = h.options.Root
	}
	selection, err := h.files.Capture(ctx, core.AddressAccess{Address: address})
	if err != nil {
		return ctx, err
	}
	return selection.Context(ctx), nil
}

func (h *Handler) keyEntry(ctx context.Context, p core.Principal, address core.Address, action core.Action, selection core.ReadSelection) (core.Entry, error) {
	root := h.options.Root
	prefix := address
	var file core.Entry
	var statErr error
	if address != root {
		// An exact object cannot also be the parent of a resource in this view.
		relative := strings.TrimPrefix(address.Value(), root.Value())
		for i := range len(relative) {
			if relative[i] != '/' {
				continue
			}
			ancestor := core.Key(address.Space(), root.Value()+relative[:i])
			if _, err := h.files.Stat(ctx, p, ancestor); core.CodeOf(err) != core.NotFound {
				if err == nil {
					err = core.Fail(core.PathAmbiguous, nil)
				}
				return core.Entry{}, err
			}
			marker := core.Prefix(ancestor.Space(), ancestor.Value()+"/")
			if _, err := h.inspectMarker(ctx, p, marker); err != nil {
				return core.Entry{}, err
			}
		}
		file, statErr = h.files.Inspect(ctx, p, action, address)
		if statErr != nil && core.CodeOf(statErr) != core.NotFound {
			return core.Entry{}, statErr
		}
		prefix = core.Prefix(address.Space(), address.Value()+"/")
	}
	first, found, err := h.files.FirstKey(ctx, p, prefix)
	if err != nil {
		return core.Entry{}, err
	}
	var modified *time.Time
	if found && first.Address.Value() == prefix.Value() {
		modified = first.ModifiedAt
	}
	if address != root {
		if !found {
			if statErr != nil {
				return core.Entry{}, statErr
			}
			file.Name = path.Base(file.Name)
			return file, selection.Check(file.Evidence)
		}
		if statErr == nil {
			return core.Entry{}, core.Fail(core.PathAmbiguous, nil)
		}
		if first.Address.Value() == prefix.Value() {
			modified, err = markerTime(first)
		} else {
			modified, err = h.inspectMarker(ctx, p, prefix)
		}
		if err != nil {
			return core.Entry{}, err
		}
	}
	if selection.Version != "" {
		return core.Entry{}, core.Fail(core.UnsupportedOperation, nil)
	}
	name := ""
	if address != root {
		name = path.Base(address.Value())
	}
	return core.Entry{Address: prefix, Kind: core.Directory, Name: name, ModifiedAt: modified, Virtual: true}, selection.When.Check(core.Evidence{}, true)
}
