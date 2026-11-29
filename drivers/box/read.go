package box

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/childscan"
	"github.com/nostalume/mountweave/drivers/internal/httpcontent"
)

type item struct {
	ID, Name, Type string
	Size           *int64
	Modified       *time.Time `json:"modified_at"`
	Deleted        *time.Time `json:"trashed_at"`
	Parent         *struct{ ID, Type string }
	meta           core.Metadata
}

type listing struct {
	d      *Driver
	parent string // Empty selects the account recycle bin.
	tokens childscan.PageTokens
	done   bool
}

func (s *listing) next(ctx context.Context) ([]item, error) {
	if s.done {
		return nil, io.EOF
	}
	parent, fields := s.parent, "id,type,name,parent,size,modified_at"
	if parent == "" {
		parent, fields = "trash", "id,type,name,size,trashed_at"
	}
	q := url.Values{"usemarker": {"true"}, "limit": {"100"}, "fields": {fields}}
	if s.tokens.Current != "" {
		q.Set("marker", s.tokens.Current)
	}
	var page struct {
		Entries []item
		Next    string `json:"next_marker"`
	}
	if err := s.d.getJSON(ctx, folderURL(parent)+"/items?"+q.Encode(), &page); err != nil {
		return nil, err
	}
	if page.Entries == nil {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("Box page omitted its entries"))
	}
	for k := range page.Entries {
		f := &page.Entries[k]
		if !core.ValidName(f.ID) || f.Type == "folder" && (f.ID == "0" || f.ID == s.parent) ||
			s.parent != "" && f.Parent != nil && (f.Parent.ID != s.parent || f.Parent.Type != "folder") {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("Box page contains an invalid child identity"))
		}
		if !core.ValidName(f.Name) {
			return nil, core.Fail(core.UnrepresentableName, nil)
		}
		f.meta = core.Metadata{Name: f.Name, Kind: core.File, ModifiedAt: f.Modified}
		switch f.Type {
		case "folder":
			f.meta.Kind = core.Directory
		case "file":
			if f.Size != nil && *f.Size < 0 {
				return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("Box returned a negative file size"))
			}
			f.meta.Size = f.Size
		case "web_link":
		default:
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("Box page contains an unknown item type"))
		}
		if s.parent == "" && f.Deleted != nil {
			f.meta.Recycle = &core.RecycleInfo{DeletedAt: f.Deleted}
		}
	}
	if !s.tokens.Advance(page.Next) {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("Box repeated a page marker"))
	}
	s.done = page.Next == ""
	if s.done {
		return page.Entries, io.EOF
	}
	return page.Entries, nil
}

func (d *Driver) resolve(ctx context.Context, address core.NativeAddress) (item, error) {
	if err := d.check(ctx, address); err != nil {
		return item{}, err
	}
	current := item{ID: d.root, meta: core.Metadata{Kind: core.Directory}}
	if address.Value() == "/" {
		return current, nil
	}
	for name := range strings.SplitSeq(address.Value()[1:], "/") {
		if current.meta.Kind != core.Directory {
			return item{}, core.Fail(core.NotDirectory, nil)
		}
		scan := listing{d: d, parent: current.ID}
		found, exists, err := childscan.Unique(ctx, name, scan.next, func(f item) ([2]string, string) {
			return [2]string{f.Type, f.ID}, f.Name
		})
		if err != nil {
			return item{}, err
		}
		if !exists {
			return item{}, core.Fail(core.NotFound, nil)
		}
		current = found
	}
	return current, nil
}

func (d *Driver) Stat(ctx context.Context, a core.NativeAddress, selections ...core.ReadSelection) (core.Metadata, error) {
	if len(selections) > 1 {
		return core.Metadata{}, core.Fail(core.InvalidRequest, nil)
	}
	if len(selections) == 1 && (selections[0].Version != "" || !selections[0].When.Empty()) {
		return core.Metadata{}, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolve(ctx, a)
	if err == nil && a.Value() == "/" {
		err = d.confirmRoot(ctx)
	}
	return f.meta, err
}

func (d *Driver) Enumerate(ctx context.Context, q core.NativeQuery) (core.Iterator, error) {
	if q.Delimiter() != "" || q.StartAfter() != "" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolve(ctx, q.Address())
	if err != nil {
		return nil, err
	}
	if f.meta.Kind != core.Directory {
		return nil, core.Fail(core.NotDirectory, nil)
	}
	return (listing{d: d, parent: f.ID}).iterator(ctx), nil
}

// EnumerateTrash opens the account recycle bin when the account root is mounted.
func (d *Driver) EnumerateTrash(ctx context.Context, a core.NativeAddress) (core.Iterator, error) {
	if err := d.check(ctx, a); err != nil {
		return nil, err
	}
	if d.root != "0" || a.Value() != "/" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	return (listing{d: d}).iterator(ctx), nil
}

func (s listing) iterator(ctx context.Context) *iterator {
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &iterator{scan: s, life: life, cancel: cancel}
}

type iterator struct {
	mu     sync.Mutex
	scan   listing
	life   context.Context
	cancel context.CancelFunc
}

func (i *iterator) Next(ctx context.Context, n int) ([]core.Metadata, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	items, err := childscan.ReadPage(ctx, i.life, n, i.scan.next)
	if err != nil && err != io.EOF {
		return nil, err
	}
	result := make([]core.Metadata, len(items))
	for k, item := range items {
		result[k] = item.meta
	}
	return result, err
}

func (i *iterator) Close() error {
	i.cancel()
	i.mu.Lock()
	i.scan.tokens = childscan.PageTokens{}
	i.mu.Unlock()
	return nil
}

func (d *Driver) Open(ctx context.Context, a core.NativeAddress, o core.OpenOptions) (core.Opened, error) {
	if err := o.Validate(); err != nil {
		return core.Opened{}, err
	}
	if o.Mode != core.StreamRead || o.NoFollow || o.Selection.Version != "" || !o.Selection.When.Empty() {
		return core.Opened{}, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolve(ctx, a)
	if err != nil {
		return core.Opened{}, err
	}
	if f.Type == "web_link" {
		return core.Opened{}, core.Fail(core.UnsupportedOperation, errors.New("Box web links have no file body"))
	}
	if f.meta.Kind != core.File {
		return core.Opened{}, core.Fail(core.NotFile, nil)
	}
	target := endpoint + "/files/" + url.PathEscape(f.ID) + "/content"
	byteRange := httpcontent.Header(o.Range)
	response, err := httpcontent.FollowDownload(target, func(target string, delegated bool) (*http.Response, error) {
		client := &d.api
		if delegated {
			client = &d.content
		}
		return d.get(ctx, client, target, "", byteRange)
	}, d.cleanup.CloseBody)
	if err != nil {
		return core.Opened{}, err
	}
	switch response.StatusCode {
	case http.StatusOK, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
		return d.cleanup.OpenBody(response, o.Range, f.Name)
	default:
		return core.Opened{}, errors.Join(responseError(response), d.cleanup.CloseBody(response.Body))
	}
}
