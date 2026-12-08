package yandex

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/childscan"
)

func (d *Driver) Enumerate(ctx context.Context, q core.NativeQuery) (core.Iterator, error) {
	if q.Delimiter() != "" || q.StartAfter() != "" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	target, err := d.target(ctx, q.Address())
	if err != nil {
		return nil, err
	}
	return d.newIterator(ctx, target), nil
}

const trashRoot = "trash:/"

// EnumerateTrash reads the recycle bin of a verified personal drive root.
func (d *Driver) EnumerateTrash(ctx context.Context, p core.NativeAddress) (core.Iterator, error) {
	target, err := d.target(ctx, p)
	if err != nil {
		return nil, err
	}
	if target != "disk:/" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	return d.newIterator(ctx, trashRoot), nil
}

func (d *Driver) newIterator(ctx context.Context, target string) *iterator {
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &iterator{d: d, target: target, life: life, cancel: cancel}
}

type iterator struct {
	d            *Driver
	target       string
	life         context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	offset       int64
	priorIDs     map[string]struct{}
	done, closed bool
	failed       error
}

func (i *iterator) Close() error {
	i.cancel()
	i.mu.Lock()
	defer i.mu.Unlock()
	i.closed = true
	i.priorIDs = nil
	return nil
}

func (i *iterator) Next(ctx context.Context, n int) (items []core.Metadata, err error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return nil, io.ErrClosedPipe
	}
	if n < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if i.failed != nil {
		return nil, i.failed
	}
	if i.done {
		return nil, io.EOF
	}
	call, scope := childscan.PageContext(ctx, i.life)
	defer func() {
		scope.End()
		if err != nil && err != io.EOF {
			i.failed = err
		}
	}()
	if i.d.closed.Load() {
		return nil, core.Fail(core.MountUnavailable, nil)
	}
	limit := min(n, 1000)
	trash := i.target == trashRoot
	target, route, sort := i.target, "/resources", "name"
	if trash {
		target, route, sort = "/", "/trash/resources", "path"
	}
	query := url.Values{"path": {target}, "offset": {strconv.FormatInt(i.offset, 10)}, "limit": {strconv.Itoa(limit)}, "sort": {sort}}
	response, err := i.d.request(call, "GET", i.d.address(route, query))
	if err != nil {
		return nil, err
	}
	var r resource
	if _, err = i.d.decode(response, &r); err != nil {
		return nil, err
	}
	parent := i.d.observed(target)
	if trash {
		if !isTrashRoot(r.Path) || r.Type != "dir" {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("reply is not the recycle bin root"))
		}
	} else {
		meta, err := r.metadata(parent)
		if err != nil {
			return nil, err
		}
		if meta.Kind != core.Directory {
			return nil, core.Fail(core.NotDirectory, nil)
		}
	}
	page := r.Embedded
	if page == nil || page.Offset == nil || page.Limit == nil || page.Total == nil || page.Items == nil ||
		*page.Offset != i.offset || *page.Limit < 1 || *page.Total < i.offset || int64(len(page.Items)) > *page.Limit || int64(len(page.Items)) > *page.Total-i.offset {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid native page bounds"))
	}
	if trash {
		if !isTrashRoot(page.Path) {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("listing changed recycle bin root"))
		}
	} else if actual, err := nativePath(page.Path); err != nil || actual != parent {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("listing changed parent"))
	}
	if len(page.Items) == 0 && i.offset < *page.Total {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("empty page has no advancing offset"))
	}
	items = make([]core.Metadata, len(page.Items))
	if trash {
		current := make(map[string]struct{}, len(page.Items))
		for index, child := range page.Items {
			meta, err := child.recycledMetadata()
			if err != nil {
				return nil, err
			}
			_, same := current[child.Path]
			_, prior := i.priorIDs[child.Path]
			if same || prior {
				return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("repeated recycle entry identity"))
			}
			current[child.Path], items[index] = struct{}{}, meta
		}
		i.priorIDs = current
	} else {
		parent = strings.TrimSuffix(parent, "/") + "/"
		for index, child := range page.Items {
			if !core.ValidName(child.Name) {
				return nil, core.Fail(core.UnrepresentableName, nil)
			}
			items[index], err = child.metadata(parent + child.Name)
			if err != nil {
				return nil, err
			}
		}
	}
	if err = call.Err(); err != nil {
		return nil, err
	}
	i.offset += int64(len(page.Items))
	i.done = i.offset == *page.Total
	if i.done {
		i.priorIDs = nil
		return items, io.EOF
	}
	return items, nil
}

func isTrashRoot(v string) bool { return v == trashRoot || v == "/" }

func (r resource) recycledMetadata() (core.Metadata, error) {
	id, inTrash := strings.CutPrefix(r.Path, trashRoot)
	original, inDisk := strings.CutPrefix(r.OriginPath, "disk:")
	if !inTrash || !core.ValidName(id) || !inDisk || original == "/" || core.ValidatePath(original) != nil {
		return core.Metadata{}, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid recycle identity or original path"))
	}
	meta, err := r.metadataValue()
	if err != nil {
		return core.Metadata{}, err
	}
	meta.Name = original[strings.LastIndexByte(original, '/')+1:]
	meta.Recycle = &core.RecycleInfo{OriginalPath: original}
	return meta, nil
}
