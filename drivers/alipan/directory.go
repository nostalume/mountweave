package alipan

import (
	"context"

	core "github.com/nostalume/mountweave"
)

type directoryScope struct{ *iterator }

func (d *Driver) OpenDirectory(ctx context.Context, pAddress core.NativeAddress) (core.DirectoryScope, error) {
	if pAddress.Namespace() != core.TreeNamespace {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolveFolder(ctx, pAddress.Value())
	if err != nil {
		return nil, err
	}
	return &directoryScope{iterator: &iterator{driver: d, parent: f.ID, children: make(map[string]entryRef)}}, nil
}

func (s *directoryScope) OpenFile(ctx context.Context, name string) (core.Opened, error) {
	if s.closed || !s.done || !core.ValidName(name) {
		return core.Opened{}, core.Fail(core.InvalidRequest, nil)
	}
	ref, exists := s.children[name]
	if !exists {
		return core.Opened{}, core.Fail(core.NotFound, nil)
	}
	if !ref.regular {
		return core.Opened{}, core.Fail(core.NotFile, nil)
	}
	return s.driver.openFile(ctx, name, ref, nil)
}

var _ core.DirectoryReader = (*Driver)(nil)
