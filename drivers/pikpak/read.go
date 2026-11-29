package pikpak

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/childscan"
	"github.com/nostalume/mountweave/drivers/internal/httpcontent"
)

type nativeItem struct {
	ID, Kind, Name string
	Parent         string          `json:"parent_id"`
	Owner          string          `json:"user_id"`
	Size           json.RawMessage `json:"size"`
	Modified       *time.Time      `json:"modified_time"`
	meta           core.Metadata
}

func fileSize(raw json.RawMessage) (int64, error) {
	size, err := strconv.ParseInt(strings.Trim(string(raw), `"`), 10, 64)
	if err != nil || size < 0 {
		return 0, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid PikPak file size"))
	}
	return size, nil
}

type listing struct {
	driver        *Driver
	parent, token string
	seen          map[string]struct{}
	done          bool
}

func (s *listing) next(ctx context.Context) ([]nativeItem, error) {
	if s.done {
		return nil, io.EOF
	}
	query := url.Values{"parent_id": {s.parent}, "limit": {"100"},
		"filters": {`{"trashed":{"eq":false},"phase":{"eq":"PHASE_TYPE_COMPLETE"}}`}}
	if s.token != "" {
		query.Set("page_token", s.token)
	}
	var page struct {
		Files []nativeItem
		Next  string `json:"next_page_token"`
	}
	if err := s.driver.getJSON(ctx, filesURL+"?"+query.Encode(), &page); err != nil {
		return nil, err
	}
	if page.Files == nil {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("PikPak page omitted its files"))
	}
	for i := range page.Files {
		f := &page.Files[i]
		if !validID(f.ID) || f.ID == s.parent || f.Parent != s.parent {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid PikPak child identity"))
		}
		if !core.ValidName(f.Name) {
			return nil, core.Fail(core.UnrepresentableName, nil)
		}
		f.meta = core.Metadata{Name: f.Name, ModifiedAt: f.Modified}
		switch f.Kind {
		case "drive#folder":
			f.meta.Kind = core.Directory
		case "drive#file":
			size, err := fileSize(f.Size)
			if err != nil {
				return nil, err
			}
			f.meta.Kind, f.meta.Size = core.File, &size
		default:
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("unknown PikPak item kind"))
		}
	}
	if page.Next == "" {
		s.done, s.seen = true, nil
		return page.Files, io.EOF
	}
	if _, repeated := s.seen[page.Next]; repeated {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("PikPak repeated a page token"))
	}
	if s.seen == nil {
		s.seen = make(map[string]struct{})
	}
	s.seen[page.Next] = struct{}{}
	s.token = page.Next
	return page.Files, nil
}

func (d *Driver) resolve(ctx context.Context, address core.NativeAddress) (nativeItem, error) {
	if err := d.check(ctx, address); err != nil {
		return nativeItem{}, err
	}
	current := nativeItem{ID: d.root, meta: core.Metadata{Kind: core.Directory}}
	if address.Value() == "/" {
		return current, nil
	}
	for _, name := range strings.Split(address.Value()[1:], "/") {
		if current.meta.Kind != core.Directory {
			return nativeItem{}, core.Fail(core.NotDirectory, nil)
		}
		scan := listing{driver: d, parent: current.ID}
		child, found, err := childscan.Unique(ctx, name, scan.next, func(f nativeItem) (string, string) {
			return f.ID, f.Name
		})
		if err != nil {
			return nativeItem{}, err
		}
		if !found {
			return nativeItem{}, core.Fail(core.NotFound, nil)
		}
		current = child
	}
	return current, nil
}

func (d *Driver) Stat(ctx context.Context, address core.NativeAddress, selections ...core.ReadSelection) (core.Metadata, error) {
	if len(selections) > 1 {
		return core.Metadata{}, core.Fail(core.InvalidRequest, nil)
	}
	if len(selections) == 1 && (selections[0].Version != "" || !selections[0].When.Empty()) {
		return core.Metadata{}, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolve(ctx, address)
	return f.meta, err
}

func (d *Driver) Enumerate(ctx context.Context, query core.NativeQuery) (core.Iterator, error) {
	if query.Delimiter() != "" || query.StartAfter() != "" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	return d.directory(ctx, query.Address())
}

func (d *Driver) directory(ctx context.Context, address core.NativeAddress) (*iterator, error) {
	f, err := d.resolve(ctx, address)
	if err != nil {
		return nil, err
	}
	if f.meta.Kind != core.Directory {
		return nil, core.Fail(core.NotDirectory, nil)
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &iterator{scan: listing{driver: d, parent: f.ID}, life: life, cancel: cancel}, nil
}

type fileRef struct {
	id, owner string
	size      int64
}

func (f nativeItem) fileRef() fileRef {
	return fileRef{id: f.ID, owner: f.Owner, size: *f.meta.Size}
}

type iterator struct {
	mu     sync.Mutex
	scan   listing
	life   context.Context
	cancel context.CancelFunc
	files  map[string]fileRef
	left   int64
}

func (i *iterator) Next(ctx context.Context, n int) (_ []core.Metadata, err error) {
	i.mu.Lock()
	defer func() {
		if i.files != nil && err != nil && err != io.EOF {
			i.cancel()
			i.files, i.scan.seen = nil, nil
		}
		i.mu.Unlock()
	}()
	items, err := childscan.ReadPage(ctx, i.life, n, i.scan.next)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if i.files != nil {
		if retainErr := i.retain(items, err != io.EOF); retainErr != nil {
			return nil, retainErr
		}
	}
	result := make([]core.Metadata, len(items))
	for k, item := range items {
		result[k] = item.meta
	}
	return result, err
}

// Charge fixed record overhead as well as retained text against the control
// response budget. Nonterminal empty pages still retain a page token.
func (i *iterator) retain(items []nativeItem, more bool) error {
	if more {
		i.left -= int64(len(i.scan.token)) + 64
	}
	for _, item := range items {
		if _, exists := i.files[item.Name]; exists {
			return core.Fail(core.PathAmbiguous, nil)
		}
		var ref fileRef
		if item.meta.Kind == core.File {
			ref = item.fileRef()
		}
		i.left -= int64(len(item.Name)) + int64(len(ref.id)) + int64(len(ref.owner)) + 64
		if i.left < 0 {
			break
		}
		i.files[item.Name] = ref
	}
	if i.left < 0 {
		return core.Fail(core.CapacityExceeded, nil)
	}
	return nil
}

func (i *iterator) Close() error {
	i.cancel()
	i.mu.Lock()
	i.files, i.scan.seen = nil, nil
	i.mu.Unlock()
	return nil
}

type directoryScope struct{ *iterator }

func (d *Driver) OpenDirectory(ctx context.Context, address core.NativeAddress) (core.DirectoryScope, error) {
	i, err := d.directory(ctx, address)
	if err != nil {
		return nil, err
	}
	i.files, i.left = make(map[string]fileRef), d.limit
	return &directoryScope{i}, nil
}

func (s *directoryScope) OpenFile(ctx context.Context, name string) (core.Opened, error) {
	s.mu.Lock()
	ref, found := s.files[name]
	ready := s.life.Err() == nil && s.scan.done
	s.mu.Unlock()
	if !ready || !core.ValidName(name) {
		return core.Opened{}, core.Fail(core.InvalidRequest, nil)
	}
	if !found {
		return core.Opened{}, core.Fail(core.NotFound, nil)
	}
	if ref.id == "" {
		return core.Opened{}, core.Fail(core.NotFile, nil)
	}
	return s.scan.driver.openFile(ctx, name, ref, nil)
}

var _ core.DirectoryReader = (*Driver)(nil)

func (d *Driver) Open(ctx context.Context, address core.NativeAddress, options core.OpenOptions) (core.Opened, error) {
	if err := options.Validate(); err != nil {
		return core.Opened{}, err
	}
	if options.Mode != core.StreamRead || options.NoFollow || options.Selection.Version != "" || !options.Selection.When.Empty() {
		return core.Opened{}, core.Fail(core.UnsupportedOperation, nil)
	}
	f, err := d.resolve(ctx, address)
	if err != nil {
		return core.Opened{}, err
	}
	if f.meta.Kind != core.File {
		return core.Opened{}, core.Fail(core.NotFile, nil)
	}
	return d.openFile(ctx, f.Name, f.fileRef(), options.Range)
}

func (d *Driver) openFile(ctx context.Context, name string, f fileRef, wanted *core.Range) (core.Opened, error) {
	var grant struct {
		ID, Kind string
		Owner    string          `json:"user_id"`
		Size     json.RawMessage `json:"size"`
		URL      string          `json:"web_content_link"`
	}
	if err := d.getJSON(ctx, fileURL(f.id, "FETCH"), &grant); err != nil {
		return core.Opened{}, err
	}
	if grant.ID != "" && grant.ID != f.id || grant.Kind != "" && grant.Kind != "drive#file" ||
		grant.Owner != "" && f.owner != "" && grant.Owner != f.owner {
		return core.Opened{}, core.Fail(core.InvalidUpstreamResponse, errors.New("PikPak grant refers to a different file"))
	}
	if grant.URL == "" {
		return core.Opened{}, core.Fail(core.UpstreamAccessDenied, errors.New("PikPak did not issue an original download"))
	}
	size := f.size
	if len(grant.Size) > 0 && string(grant.Size) != "null" {
		var err error
		size, err = fileSize(grant.Size)
		if err != nil {
			return core.Opened{}, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, grant.URL, nil)
	if err != nil || req.URL.Hostname() == "" || req.URL.User != nil || req.URL.Opaque != "" || strings.Contains(grant.URL, "#") ||
		(req.URL.Scheme != "https" && req.URL.Scheme != "http") {
		return core.Opened{}, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid PikPak download address"))
	}
	req.Header.Set("Accept-Encoding", "identity")
	if wanted != nil {
		req.Header.Set("Range", httpcontent.Header(wanted))
	}
	res, err := d.content.Do(req)
	if err != nil {
		if errors.Is(err, httpcontent.ErrContentRedirect) {
			return core.Opened{}, core.Fail(core.InvalidUpstreamResponse, httpcontent.ErrContentRedirect)
		}
		return core.Opened{}, errors.Join(httpcontent.UpstreamIOError(err), ctx.Err())
	}
	switch res.StatusCode {
	case http.StatusOK, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
		return d.cleanup.OpenSizedBody(res, wanted, name, size)
	default:
		return core.Opened{}, errors.Join(responseError(res.StatusCode), d.cleanup.CloseBody(res.Body))
	}
}
