package baidupan

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"slices"
	"strconv"
	"sync"
	"time"

	core "github.com/nostalume/mountweave"
)

const websitePageSize = 100

var (
	// ErrWebsiteSignIn identifies an expired or missing Baidu website sign-in.
	ErrWebsiteSignIn = errors.New("Baidu website sign-in required")
	// ErrWebsiteBindingMismatch identifies a change in the mounted account or folder.
	ErrWebsiteBindingMismatch = errors.New("Baidu website account or folder differs from the saved binding")
)

// WebsitePage binds the response to the account and listing request observed by
// the transport. Number is the one-based native page. Directory is empty for
// the independently observed personal recycle bin.
type WebsitePage struct {
	Account, Directory string
	Number             int
	Body               json.RawMessage
}

type WebsiteOptions struct {
	Account  string
	RootPath string
	RootID   string // Optional ID checked on open. The account root uses "0".
	// ReadPage obtains a completed first-party directory response in the active
	// session. It binds the observed account and successful request, without
	// copying browser credentials. One call owns the whole navigation and receipt.
	// It must honor cancellation and be safe for concurrent calls.
	ReadPage func(context.Context, string, int) (WebsitePage, error)
	// ReadTrashPage optionally observes a completed personal recycle-bin page
	// with the same receipt, cancellation, and concurrency rules as ReadPage.
	ReadTrashPage func(context.Context, int) (WebsitePage, error)
	// ReadFile opens the exact selected original through the authenticated site.
	// It is optional for directory-only sources and must honor cancellation.
	ReadFile func(context.Context, WebsiteFile) (WebsiteDownload, error)
	// Release closes the borrowed session after a successful open.
	Release func() error
}

// Website implements Core reads through an authenticated website transport.
type Website struct {
	account, root, id string
	read              func(context.Context, string, int) (WebsitePage, error)
	readTrash         func(context.Context, int) (WebsitePage, error)
	openFile          func(context.Context, WebsiteFile) (WebsiteDownload, error)
	life              context.Context
	close             func() error
}

// OpenWebsite verifies the account, directory and its first page before taking
// ownership of Release. An unsuccessful open leaves the session with the caller.
func OpenWebsite(ctx context.Context, options WebsiteOptions) (*Website, error) {
	if options.Account == "" || options.ReadPage == nil || options.Release == nil {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	if err := core.ValidatePath(options.RootPath); err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(context.Background())
	d := &Website{account: options.Account, root: options.RootPath, read: options.ReadPage,
		readTrash: options.ReadTrashPage, openFile: options.ReadFile, life: life}
	root, err := d.lookup(ctx, d.root)
	if err == nil && root.meta.Kind != core.Directory {
		err = core.Fail(core.NotDirectory, nil)
	}
	if err == nil {
		d.id = strconv.FormatUint(root.id, 10)
		if options.RootID != "" && options.RootID != d.id {
			err = core.Fail(core.UpstreamAccessDenied, ErrWebsiteBindingMismatch)
		}
	}
	if err == nil {
		_, err = d.readPage(ctx, life, d.root, 1, nil)
	}
	if err != nil {
		cancel()
		return nil, err
	}
	d.close = sync.OnceValue(func() error {
		cancel()
		return options.Release()
	})
	return d, nil
}

func (d *Website) RootID() string { return d.id }

func (d *Website) Close() error { return d.close() }

func (d *Website) Stat(ctx context.Context, address core.NativeAddress, selections ...core.ReadSelection) (core.Metadata, error) {
	if len(selections) > 1 {
		return core.Metadata{}, core.Fail(core.InvalidRequest, nil)
	}
	if len(selections) == 1 && (selections[0].Version != "" || !selections[0].When.Empty()) {
		return core.Metadata{}, core.Fail(core.UnsupportedOperation, nil)
	}
	full, err := d.address(address)
	if err != nil {
		return core.Metadata{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.Metadata{}, err
	}
	if address.Value() == "/" {
		if _, err := d.readPage(ctx, d.life, full, 1, nil); err != nil {
			return core.Metadata{}, err
		}
		return core.Metadata{Kind: core.Directory}, nil
	}
	node, err := d.lookup(ctx, full)
	return node.meta, err
}

func (d *Website) Enumerate(ctx context.Context, query core.NativeQuery) (core.Iterator, error) {
	if query.Delimiter() != "" || query.StartAfter() != "" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	full, err := d.address(query.Address())
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if query.Address().Value() != "/" {
		node, err := d.lookup(ctx, full)
		if err != nil {
			return nil, err
		}
		if node.meta.Kind != core.Directory {
			return nil, core.Fail(core.NotDirectory, nil)
		}
	}
	return d.newIterator(full), nil
}

// EnumerateTrash reads original paths within the verified personal root.
func (d *Website) EnumerateTrash(ctx context.Context, address core.NativeAddress) (core.Iterator, error) {
	if _, err := d.address(address); err != nil {
		return nil, err
	}
	if d.readTrash == nil || d.root != "/" || d.id != "0" || address.Value() != "/" {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.newIterator(""), nil
}

func (d *Website) newIterator(directory string) *websiteIterator {
	life, cancel := context.WithCancel(d.life)
	return &websiteIterator{driver: d, directory: directory, pages: websitePages{number: 1},
		life: life, cancel: cancel}
}

func (d *Website) address(address core.NativeAddress) (string, error) {
	if d.life.Err() != nil {
		return "", core.Fail(core.MountUnavailable, nil)
	}
	return rootedPath(d.root, address)
}

type websiteNode struct {
	meta core.Metadata
	id   uint64
}

func (d *Website) lookup(ctx context.Context, target string) (websiteNode, error) {
	if target == "/" {
		return websiteNode{meta: core.Metadata{Kind: core.Directory}}, nil
	}
	dir, name := path.Dir(target), path.Base(target)
	pages := websitePages{number: 1}
	for {
		nodes, err := pages.next(ctx, d.life, d, dir)
		if err != nil && err != io.EOF {
			return websiteNode{}, err
		}
		for i, meta := range nodes {
			if meta.Name == name {
				return websiteNode{meta: meta, id: pages.before[i]}, nil
			}
		}
		if err == io.EOF {
			return websiteNode{}, core.Fail(core.NotFound, nil)
		}
	}
}

// A nil identity destination requests validation only, without building a page.
func (d *Website) readPage(ctx, life context.Context, dir string, number int, identities *[websitePageSize]uint64) ([]core.Metadata, error) {
	call, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(life, cancel)
	defer func() { stop(); cancel() }()
	if err := call.Err(); err != nil {
		return nil, err
	}
	if err := life.Err(); err != nil {
		return nil, err
	}
	var got WebsitePage
	var err error
	trash := dir == ""
	if trash {
		got, err = d.readTrash(call, number)
	} else {
		got, err = d.read(call, dir, number)
	}
	if err := call.Err(); err != nil {
		return nil, err
	}
	if err := life.Err(); err != nil {
		return nil, err
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, core.Fail(core.InvalidUpstreamResponse, io.ErrUnexpectedEOF)
		}
		return nil, err
	}
	if got.Account == "" || got.Directory != dir || got.Number != number {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("website receipt does not identify the requested listing and page"))
	}
	if got.Account != d.account {
		return nil, core.Fail(core.UpstreamAccessDenied, ErrWebsiteBindingMismatch)
	}
	if len(got.Body) > 4<<20 {
		return nil, core.Fail(core.ResponseBudgetExceeded, nil)
	}
	var native reply
	if json.Unmarshal(got.Body, &native) != nil || native.Errno == nil {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid website listing response"))
	}
	if *native.Errno == -6 {
		return nil, core.Fail(core.UpstreamAccessDenied, ErrWebsiteSignIn)
	}
	if *native.Errno != 0 {
		return nil, nativeFailure(*native.Errno, reply{}, "")
	}
	if native.List == nil || len(*native.List) > websitePageSize {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid website listing page size"))
	}
	var rows []core.Metadata
	if identities != nil {
		rows = make([]core.Metadata, len(*native.List))
	}
	ids := make(map[uint64]bool, len(*native.List))
	var names map[string]bool
	if !trash {
		names = make(map[string]bool, len(*native.List))
	}
	for i, raw := range *native.List {
		if raw.Errno != nil && *raw.Errno != 0 {
			return nil, nativeFailure(*raw.Errno, reply{}, "")
		}
		if raw.ID == nil || *raw.ID == 0 || ids[*raw.ID] {
			return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("website listing returned a duplicate or missing item identity"))
		}
		var node item
		if trash {
			node, err = acceptRecycled(raw)
		} else {
			node, err = acceptChild(raw, dir)
		}
		if err != nil {
			return nil, err
		}
		if !trash {
			if names[node.meta.Name] {
				return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("website directory returned a duplicate name"))
			}
			names[node.meta.Name] = true
		}
		ids[*raw.ID] = true
		if identities != nil {
			rows[i], identities[i] = node.meta, *raw.ID
		}
	}
	return rows, nil
}

func acceptRecycled(raw nativeItem) (item, error) {
	if raw.Path == "/" || core.ValidatePath(raw.Path) != nil ||
		raw.Directory == nil || (*raw.Directory != 0 && *raw.Directory != 1) {
		return item{}, core.Fail(core.InvalidUpstreamResponse, errors.New("recycle entry has invalid original path or type"))
	}
	name := path.Base(raw.Path)
	if (raw.Name != "" && raw.Name != name) || (raw.Filename != "" && raw.Filename != name) {
		return item{}, core.Fail(core.InvalidUpstreamResponse, errors.New("recycle entry name and original path disagree"))
	}
	meta := core.Metadata{Name: name, Kind: core.Directory, Recycle: &core.RecycleInfo{OriginalPath: raw.Path}}
	if raw.Modified != nil {
		deleted := time.Unix(*raw.Modified, 0).UTC()
		if year := deleted.Year(); year < 1970 || year > 9999 {
			return item{}, core.Fail(core.InvalidUpstreamResponse, errors.New("invalid recycle deletion time"))
		}
		meta.Recycle.DeletedAt = &deleted
	}
	if *raw.Directory == 0 {
		if raw.Size != nil && *raw.Size < 0 {
			return item{}, core.Fail(core.InvalidUpstreamResponse, errors.New("recycle entry size is invalid"))
		}
		meta.Kind, meta.Size = core.File, raw.Size
	}
	return item{meta: meta}, nil
}

type websitePages struct {
	number int
	before [websitePageSize]uint64
}

func (p *websitePages) next(ctx, life context.Context, driver *Website, dir string) ([]core.Metadata, error) {
	if p.number == 0 {
		return []core.Metadata{}, io.EOF
	}
	var identities [websitePageSize]uint64
	rows, err := driver.readPage(ctx, life, dir, p.number, &identities)
	if err != nil {
		return nil, err
	}
	if dir == "" && p.number > 1 {
		for _, id := range identities[:len(rows)] {
			if _, found := slices.BinarySearch(p.before[:], id); found {
				return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("recycle pages repeat an item identity"))
			}
		}
	}
	if len(rows) < websitePageSize {
		p.number, p.before = 0, identities
		return rows, io.EOF
	}
	if dir == "" {
		slices.Sort(identities[:])
	} else if identities == p.before {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New("website directory repeated the preceding full page"))
	}
	p.number, p.before = p.number+1, identities
	return rows, nil
}

type websiteIterator struct {
	driver    *Website
	directory string
	pages     websitePages
	life      context.Context
	cancel    context.CancelFunc
}

func (i *websiteIterator) Close() error {
	i.cancel()
	return nil
}

func (i *websiteIterator) Next(ctx context.Context, n int) ([]core.Metadata, error) {
	if i.life.Err() != nil {
		return nil, io.ErrClosedPipe
	}
	if n < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	return i.pages.next(ctx, i.life, i.driver, i.directory)
}

var _ core.Driver = (*Website)(nil)
