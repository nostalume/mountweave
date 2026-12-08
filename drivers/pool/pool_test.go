package pool

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/local"
	"github.com/nostalume/mountweave/protocols/webdav"
	bolt "go.etcd.io/bbolt"
)

func (d *Driver) file(key string) (f fileRecord, err error) {
	err = d.db.View(func(tx *bolt.Tx) error {
		f, err = fileAt(tx, key)
		return err
	})
	return
}

type memberFixture struct {
	*local.Driver
	mu           sync.Mutex
	used, quota  int64
	opens        int
	offline      bool
	failStripe   string
	closeFailure error
	create       func(context.Context, string, io.Reader, *int64) (core.Change, error)
}

func (m *memberFixture) Create(ctx context.Context, pAddress core.NativeAddress, r io.Reader, n *int64) (core.Change, error) {
	if pAddress.Namespace() != core.TreeNamespace {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.UnsupportedOperation, nil)
	}
	p := pAddress.Value()
	if catalogFixturePath(p) {
		return m.Driver.Create(ctx, pAddress, r, n)
	}

	m.mu.Lock()
	hook, offline := m.create, m.offline
	if offline {
		m.mu.Unlock()
		return core.Change{Effect: core.Unchanged}, core.Fail(core.UpstreamTimeout, nil)
	}
	if n == nil || *n > m.quota-m.used {
		m.mu.Unlock()
		return core.Change{Effect: core.Unchanged}, core.Fail(core.CapacityExceeded, nil)
	}
	m.used += *n
	m.mu.Unlock()
	if hook != nil {
		return hook(ctx, p, r, n)
	}
	return m.Driver.Create(ctx, core.NativePath(p), r, n)
}
func (m *memberFixture) Open(ctx context.Context, pAddress core.NativeAddress, options core.OpenOptions) (core.Opened, error) {
	if pAddress.Namespace() != core.TreeNamespace {
		return core.Opened{}, core.Fail(core.UnsupportedOperation, nil)
	}
	p := pAddress.Value()
	if catalogFixturePath(p) {
		return m.Driver.Open(ctx, pAddress, options)
	}

	m.mu.Lock()
	m.opens++
	offline, fail := m.offline, m.failStripe
	m.mu.Unlock()
	parts := strings.Split(strings.TrimPrefix(p, "/"), "-")
	if offline || (fail != "" && len(parts) == 4 && parts[1] == fail) {
		return core.Opened{}, core.Fail(core.UpstreamTimeout, nil)
	}
	opened, err := m.Driver.Open(ctx, core.NativePath(p), options)
	if opened.Body != nil && m.closeFailure != nil {
		opened.Body = &failedClose{ReadCloser: opened.Body, err: m.closeFailure}
	}
	return opened, err
}

type failedClose struct {
	io.ReadCloser
	err error
}

func (b *failedClose) Close() error { return errors.Join(b.ReadCloser.Close(), b.err) }

type readOnly struct{ core.Driver }

func catalogFixturePath(path string) bool { return strings.HasPrefix(path, "/mweave-catalog-") }

func rig(t *testing.T, count int) (Options, []*memberFixture, []string) {
	t.Helper()
	opts := Options{MetadataPath: filepath.Join(t.TempDir(), "pool.db"), LockTimeout: time.Second,
		CatalogID: "fixture", CatalogMembers: [2]string{"B", "C"},
		DataShards: 2, ParityShards: 1, ShardBytes: 8, MaxBufferedBytes: 48, Concurrency: 2}
	var fixtures []*memberFixture
	var roots []string
	for i := 0; i < count; i++ {
		root := t.TempDir()
		native, err := local.New(root)
		if err != nil {
			t.Fatal(err)
		}
		m := &memberFixture{Driver: native, quota: 128}
		id := string(rune('A' + i))
		opts.Members = append(opts.Members, Member{ID: id, Identity: "private-root-" + id, FailureDomain: id, Driver: m})
		fixtures = append(fixtures, m)
		roots = append(roots, root)
	}
	return opts, fixtures, roots
}
func attach(t *testing.T, opts Options) (*Driver, *core.Core) {
	t.Helper()
	d, err := New(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	c, err := core.New(core.Options{MaxCursors: 1, Authorize: func(context.Context, core.Principal, core.Action, core.Address) error {
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Install("/pool", d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return d, c
}
func read(t *testing.T, c *core.Core, p string, r *core.Range) ([]byte, error) {
	t.Helper()
	opened, err := c.Open(context.Background(), "user", core.Key("/pool", strings.TrimPrefix(p, "/pool/")), core.OpenOptions{Range: r})
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(opened.Body)
	return b, errors.Join(err, opened.Body.Close())
}

func TestLegacyPoolFormatsAreLeftIntact(t *testing.T) {
	opts := Options{DataShards: 1, ParityShards: 1, ShardBytes: 1, MaxBufferedBytes: 2, CatalogID: "legacy", CatalogMembers: [2]string{"a", "b"}}
	for _, version := range []int{1, 2} {
		opts.MetadataPath = filepath.Join(t.TempDir(), "old.db")
		old, err := bolt.Open(opts.MetadataPath, 0600, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = old.Update(func(tx *bolt.Tx) error {
			config, err := tx.CreateBucket(configKey)
			if err != nil {
				return err
			}
			return config.Put(headerKey, encode(layout{Version: version}))
		})
		if err := errors.Join(err, old.Close()); err != nil {
			t.Fatal(err)
		}
		before, err := os.ReadFile(opts.MetadataPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := New(context.Background(), opts); !errors.Is(err, ErrIncompatibleFormat) {
			t.Fatalf("version %d: %v", version, err)
		}
		after, err := os.ReadFile(opts.MetadataPath)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("version %d was changed: %v", version, err)
		}
	}
}

func TestPoolLiteralPrefixPages(t *testing.T) {
	ctx := t.Context()
	opts, _, _ := rig(t, 3)
	d, err := New(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var onRead func() error
	c, err := core.New(core.Options{MaxCursors: 1, Authorize: func(_ context.Context, _ core.Principal, action core.Action, _ core.Address) error {
		if action == core.ReadAction && onRead != nil {
			return onRead()
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	mount, err := c.Install("/pool", d)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"x", "x::a", "x::b", "xz"} {
		if _, err := d.Create(ctx, core.NativeKey(key), strings.NewReader("123"), nil); err != nil {
			t.Fatal(err)
		}
	}
	q := core.NativeKeys("x", "::")
	for _, after := range []string{"x", "x::a"} {
		it, err := d.Enumerate(ctx, q.After(after))
		if err != nil {
			t.Fatal(err)
		}
		if after == "x" {
			page, err := it.Next(ctx, 1)
			if err != nil || len(page) != 1 || page[0].Name != "x::" || page[0].Kind != core.PrefixGroup || page[0].GroupMarker != core.GroupMarkerClear {
				t.Fatal(page, err)
			}
		}
		page, end := it.Next(ctx, 1)
		if err := it.Close(); err != nil || end != io.EOF || len(page) != 1 || page[0].Name != "xz" || page[0].Kind != core.File {
			t.Fatal(page, end, err)
		}
	}

	handler, err := webdav.New(c, webdav.Options{Prefix: "/", Root: core.Prefix("/pool", ""), CursorTTL: time.Minute,
		Limits: webdav.Limits{XMLBytes: 256, ListEntries: 16, ListNameBytes: 512}, Tree: core.TreeOptions{MaxEntries: 16, MaxPlanBytes: 512},
		Authenticate: func(http.ResponseWriter, *http.Request) (core.Principal, bool) { return "user", true }})
	if err != nil {
		t.Fatal(err)
	}
	call := func(method, path, header, value string, status int, body string) {
		t.Helper()
		request := httptest.NewRequestWithContext(ctx, method, path, nil)
		request.Header.Set(header, value)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != status || response.Body.String() != body {
			t.Fatalf("%s %s: got HTTP %d %q", method, path, response.Code, response.Body.String())
		}
	}
	cursor, err := c.List(ctx, "user", core.ListRequest{Query: core.Keys("/pool", "x", ""), Limit: 1, CursorTTL: time.Minute})
	if err != nil || cursor.NextCursor == nil {
		t.Fatal(cursor, err)
	}
	call("GET", "/xz", "Range", "bytes=1-1", 206, "2")
	if err := c.ReleaseCursor(ctx, "user", *cursor.NextCursor); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(ctx, core.NativeKey("bad/"), strings.NewReader("file bytes"), nil); err != nil {
		t.Fatal(err)
	}
	call("PROPFIND", "/bad/", "Depth", "0", 409, "path_ambiguous\n")
	call("PROPFIND", "/", "Depth", "1", 409, "path_ambiguous\n")

	onRead = func() error { return errors.New("denied") }
	call("GET", "/xz", "Range", "bytes=1-1", 403, "permission_denied\n")
	nextOpts, _, _ := rig(t, 3)
	next, err := New(ctx, nextOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	for _, key := range []string{"xz", "xz/child"} {
		if _, err := next.Create(ctx, core.NativeKey(key), strings.NewReader("new"), nil); err != nil {
			t.Fatal(err)
		}
	}
	reads := 0
	onRead = func() error {
		reads++
		if reads == 2 {
			if err := mount.Retire(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Install("/pool", next); err != nil {
				t.Fatal(err)
			}
		}
		return nil
	}
	call("GET", "/xz", "Range", "bytes=1-1", 503, "mount_unavailable\n")
	call("GET", "/xz", "Range", "bytes=1-1", 409, "path_ambiguous\n")
}

func TestDistributedPublicationRangeAndDegradedRestore(t *testing.T) {
	opts, members, roots := rig(t, 3)
	for _, m := range members {
		m.quota = 32
	}
	d, c := attach(t, opts)
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJK") // 47 > each member's 32-byte quota.
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "movie"), bytes.NewReader(payload), nil); err != nil || change.Effect != core.Applied {
		t.Fatal(change, err)
	}
	for i, root := range roots {
		entries, err := os.ReadDir(root)
		n := 0
		for _, entry := range entries {
			if !catalogFixturePath("/" + entry.Name()) {
				n++
			}
		}
		if err != nil || n != 3 || members[i].used != 24 {
			t.Fatal("content not distributed", entries, err, members[i].used)
		}
	}
	t.Run("bound read shard selection", func(t *testing.T) {
		ctx := context.Background()
		opened, err := c.Open(ctx, "user", core.Key("/pool", "movie"), core.OpenOptions{Mode: core.BoundRead})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := opened.File.Close(); err != nil {
				t.Error(err)
			}
		}()
		total := 0
		for _, tc := range []struct {
			offset         int64
			size, n, opens int
			err            error
		}{
			{3, 1, 1, 1, nil},
			{7, 2, 2, 2, nil},
			{46, 2, 1, 1, io.EOF},
			{math.MaxInt64, 2, 0, 0, io.EOF},
			{math.MaxInt64, 0, 0, 0, nil},
		} {
			got := make([]byte, tc.size)
			n, err := opened.File.ReadAt(ctx, got, tc.offset)
			total += tc.opens
			opens := members[0].opens + members[1].opens + members[2].opens
			if n != tc.n || !errors.Is(err, tc.err) || opens != total ||
				n > 0 && !bytes.Equal(got[:n], payload[tc.offset:tc.offset+int64(n)]) {
				t.Fatalf("offset=%d size=%d read=%d body=%q opens=%d want=%d error=%v", tc.offset, tc.size, n, got[:n], opens, total, err)
			}
		}
	})
	if got, err := read(t, c, "/pool/movie", nil); err != nil || !bytes.Equal(got, payload) {
		t.Fatal(string(got), err)
	}
	r := &core.Range{Start: 7, End: 34}
	if got, err := read(t, c, "/pool/movie", r); err != nil || !bytes.Equal(got, payload[7:35]) {
		t.Fatal(string(got), err)
	}
	// Each stripe position (including the padded tail) loses or corrupts one
	// private shard. Recovery must verify output rather than accepting zeros.
	f, err := d.file("movie")
	if err != nil {
		t.Fatal(err)
	}
	for index := int64(0); index < f.Stripes; index++ {
		s, err := d.stripe(f, index)
		if err != nil {
			t.Fatal(err)
		}
		shard := s.Shards[0]
		memberIndex := int(shard.Member[0] - 'A')
		file := filepath.Join(roots[memberIndex], shard.Path[1:])
		old, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if index%2 == 0 {
			err = os.Remove(file)
		} else {
			damaged := bytes.Clone(old)
			damaged[0] ^= 0xff
			err = os.WriteFile(file, damaged, 0600)
		}
		if err != nil {
			t.Fatal(err)
		}
		if got, err := read(t, c, "/pool/movie", nil); err != nil || !bytes.Equal(got, payload) {
			t.Fatal("degraded read", index, got, err)
		}
		if err = os.WriteFile(file, old, 0600); err != nil {
			t.Fatal(err)
		}
	}
	// A is entirely offline; B/C still cover every stripe despite rotation.
	members[0].mu.Lock()
	members[0].offline = true
	members[0].mu.Unlock()
	if got, err := read(t, c, "/pool/movie", r); err != nil || !bytes.Equal(got, payload[7:35]) {
		t.Fatal("member outage", got, err)
	}
	members[1].mu.Lock()
	members[1].failStripe = "1"
	members[1].mu.Unlock()
	if got, err := read(t, c, "/pool/movie", nil); err == nil || !bytes.Equal(got, payload[:16]) {
		t.Fatal("partial body was hidden", got, err)
	}
	members[0].mu.Lock()
	members[0].offline = false
	members[0].mu.Unlock()
	members[1].mu.Lock()
	members[1].failStripe = ""
	members[1].mu.Unlock()
	// Copy uses the ordinary Core API, including one reader and one writer budget.
	for _, m := range members {
		m.quota = 64
	}
	if result, err := c.Copy(context.Background(), "user", core.Key("/pool", "movie"), core.Key("/pool", "copy")); err != nil || result.Effect != core.Applied {
		t.Fatal(result, err)
	}
	zero := int64(0)
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "empty"), bytes.NewReader(nil), &zero); err != nil || change.Effect != core.Applied {
		t.Fatal(change, err)
	}
	if got, err := read(t, c, "/pool/empty", nil); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	if _, err := read(t, c, "/pool/empty", &core.Range{Start: 0, End: -1}); core.CodeOf(err) != core.RangeNotSatisfiable {
		t.Fatal(err)
	}
	var backup bytes.Buffer
	if err := d.Backup(context.Background(), &backup); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opts.MetadataPath = filepath.Join(t.TempDir(), "restored.db")
	if err := os.WriteFile(opts.MetadataPath, backup.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	// Rebuild only B/C: no stale runtime pointers or A credential are needed.
	opts.Members = opts.Members[1:]
	for i := range opts.Members {
		native, err := local.New(roots[i+1])
		if err != nil {
			t.Fatal(err)
		}
		opts.Members[i].Driver = readOnly{native}
	}
	_, restored := attach(t, opts)
	if got, err := read(t, restored, "/pool/copy", &core.Range{Start: 13, End: -1, Suffix: true}); err != nil || !bytes.Equal(got, payload[len(payload)-13:]) {
		t.Fatal("restored range", got, err)
	}
	untouched := &faultInput{}
	if change, err := restored.Write(context.Background(), "user", core.Key("/pool", "read-only"), untouched, nil); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged || untouched.reads != 0 {
		t.Fatal(change, err, untouched.reads)
	}
}

type faultInput struct {
	reads   int
	closed  bool
	failure error
}

func (r *faultInput) Read(p []byte) (int, error) {
	r.reads++
	if r.reads <= 2 {
		return copy(p, []byte("12345678")), nil
	}
	if r.failure != nil {
		return 0, r.failure
	}
	return 0, errors.New("input fault")
}
func (r *faultInput) Close() error { r.closed = true; return nil }

func TestPrivateIntentsSparePlacementAndBufferAdmission(t *testing.T) {
	opts, members, _ := rig(t, 4)
	opts.MaxBufferedBytes = 24
	// A stored bytes but lost its response. D is a spare; A's original Unknown
	// stays recorded for recovery instead of triggering a blind delete/replay.
	members[0].create = func(ctx context.Context, p string, r io.Reader, n *int64) (core.Change, error) {
		if _, err := members[0].Driver.Create(ctx, core.NativePath(p), r, n); err != nil {
			return core.Change{}, err
		}
		return core.Change{Effect: core.Unknown}, core.Fail(core.UpstreamTimeout, nil)
	}
	d, c := attach(t, opts)
	payload := []byte("one complete stripe")
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "file"), bytes.NewReader(payload), nil); err != nil || change.Effect != core.Applied {
		t.Fatal(change, err)
	}
	f, err := d.file("file")
	if err != nil {
		t.Fatal(err)
	}
	s, err := d.stripe(f, 0)
	if err != nil || len(s.Abandoned) != 1 || s.Abandoned[0].Effect != core.Unknown || s.Shards[0].Member != "D" {
		t.Fatal(s, err)
	}
	input := &faultInput{}
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "bad"), input, nil); err == nil || change.Effect != core.Unchanged || input.closed {
		t.Fatal(change, err, input.closed)
	}
	if _, err = c.Stat(context.Background(), "user", core.Key("/pool", "bad")); core.CodeOf(err) != core.NotFound {
		t.Fatal(err)
	}
	broken := &faultInput{failure: io.ErrUnexpectedEOF}
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "truncated"), broken, nil); !errors.Is(err, io.ErrUnexpectedEOF) || change.Effect != core.Unchanged {
		t.Fatal("truncation accepted as normal EOF", change, err)
	}
	declared := int64(16)
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "short"), strings.NewReader("short"), &declared); !errors.Is(err, io.ErrUnexpectedEOF) || change.Effect != core.Unchanged {
		t.Fatal(change, err)
	}
	page, err := c.List(context.Background(), "user", core.ListRequest{Query: core.Keys("/pool", "", ""), Limit: 10, CursorTTL: time.Minute})
	if err != nil || len(page.Items) != 1 || page.Items[0].Name != "file" {
		t.Fatal(page, err)
	}
	if err = d.db.View(func(tx *bolt.Tx) error {
		pending := 0
		err := tx.Bucket(uploadsKey).ForEach(func(k, _ []byte) error {
			var u uploadRecord
			if err := decode(tx.Bucket(uploadsKey).Bucket(k).Get(headerKey), &u); err != nil {
				return err
			}
			if !u.Complete {
				pending++
			}
			return nil
		})
		if err == nil && pending != 3 {
			t.Fatalf("unfinished intent not retained: %d", pending)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if result, err := c.Copy(context.Background(), "user", core.Key("/pool", "file"), core.Key("/pool", "copy-refused")); core.CodeOf(err) != core.CapacityExceeded || result.Effect != core.Unchanged {
		t.Fatal("same-pool copy waited on its own budget", result, err)
	}
	// A held read buffer fills the shared allowance. A further write refuses
	// before touching input rather than deadlocking on a potentially borrowed Body.
	content, err := c.Open(context.Background(), "user", core.Key("/pool", "file"), core.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(content.Body, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	untouched := &faultInput{}
	if change, err := c.Write(context.Background(), "user", core.Key("/pool", "full"), untouched, nil); core.CodeOf(err) != core.CapacityExceeded || change.Effect != core.Unchanged || untouched.reads != 0 {
		t.Fatal(change, err, untouched.reads)
	}
	if err := content.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := read(t, c, "/pool/file", nil); err != nil || !bytes.Equal(got, payload) {
		t.Fatal(got, err)
	}
	if result, err := d.Collect(context.Background(), 64); !errors.Is(err, ErrUncertain) || !result.More {
		t.Fatal("uncertain upload was reclaimed", result, err)
	}
	info, err := d.Members(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range info {
		if m.ID == "A" && m.UsedBytes == 0 {
			t.Fatal("uncertain reservation was released")
		}
	}
}

type ordinaryDeletion struct {
	core.Driver
	core.FileCreator
	core.Remover
	removed bool
}

func (m *ordinaryDeletion) Remove(ctx context.Context, key core.NativeAddress, options ...core.RemoveOptions) (core.Change, error) {
	m.removed = true
	return m.Remover.Remove(ctx, key, options...)
}

func TestHeterogeneousQuotaAndPrivateReclamation(t *testing.T) {
	t.Run("short stripe fits and reclaims", func(t *testing.T) {
		opts, _, _ := rig(t, 3)
		for i := range opts.Members {
			opts.Members[i].MaxBytes = 2
		}
		d, _ := attach(t, opts)
		ctx, key := t.Context(), core.NativeKey("short")
		size := int64(3)
		for _, length := range []*int64{&size, nil} {
			if change, err := d.Create(ctx, key, strings.NewReader("abc"), length); err != nil || change.Effect != core.Applied {
				t.Fatal(change, err)
			}
			if _, err := d.Remove(ctx, key); err != nil {
				t.Fatal(err)
			}
			if result, err := d.Collect(ctx, 20); err != nil || result.Bytes != 6 || result.Changed != 3 || result.More {
				t.Fatal(result, err)
			}
		}
	})
	opts, members, roots := rig(t, 4)
	want := []int64{32, 32, 16, 16}
	for i, n := range want {
		opts.Members[i].MaxBytes = n
	}
	unverified := &ordinaryDeletion{Driver: members[3], FileCreator: members[3], Remover: members[3]}
	opts.Members[3].Driver = unverified
	opts.Members[0].ReclaimOnDelete = true
	d, _ := attach(t, opts)
	ctx, key := t.Context(), core.NativeKey("four-full-stripes")
	tooLarge := int64(math.MaxInt64)
	untouched := &faultInput{}
	if change, err := d.Create(ctx, key, untouched, &tooLarge); core.CodeOf(err) != core.CapacityExceeded || change.Effect != core.Unchanged || untouched.reads != 0 {
		t.Fatal("size bound must reject before input", change, err, untouched.reads)
	}
	if change, err := d.Create(ctx, key, strings.NewReader(strings.Repeat("a", 64)), nil); err != nil || change.Effect != core.Applied {
		t.Fatal("four stripes fit across the four independent quota limits", change, err)
	}
	verified := new(ordinaryDeletion)
	if change, err := d.ReconnectMember(ctx, opts.Members[0].ID, opts.Members[0].Identity, func(context.Context) (core.Driver, error) {
		native, err := local.New(roots[0])
		if err != nil {
			return nil, err
		}
		*verified = ordinaryDeletion{Driver: native, FileCreator: native, Remover: native}
		return verified, nil
	}); err != nil || change.Effect != core.Applied {
		t.Fatal(change, err)
	}
	if change, err := d.Remove(ctx, key); err != nil || change.Effect != core.Applied {
		t.Fatal(change, err)
	}
	if result, err := d.Collect(ctx, 20); core.CodeOf(err) != core.UnsupportedOperation || result.Bytes != 80 || !result.More || unverified.removed || !verified.removed {
		t.Fatal("only confirmed reclamation returns quota", result, err, unverified.removed, verified.removed)
	}
	info, err := d.Members(ctx)
	if err != nil || len(info) != 4 || info[3].UsedBytes != 16 {
		t.Fatal("unconfirmed reclamation released quota", info, err)
	}
}

func TestCancellationAndRetirementWaitForNativeAcknowledgement(t *testing.T) {
	opts, members, _ := rig(t, 3)
	opts.Concurrency = 1
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	members[0].create = func(ctx context.Context, _ string, _ io.Reader, _ *int64) (core.Change, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-release
		return core.Change{Effect: core.Unchanged}, ctx.Err()
	}
	d, err := New(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		change, err := d.Create(ctx, core.NativeKey("cancel"), strings.NewReader("123456789"), nil)
		if change.Effect != core.Unchanged {
			err = errors.New("canceled input was published")
		}
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("native write did not start")
	}
	cancel()
	<-canceled
	closed := make(chan error, 1)
	go func() { closed <- d.Close() }()
	select {
	case err := <-closed:
		t.Fatal("close preceded native acknowledgement", err)
	default:
	}
	close(release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	// Reopen retains the private intent, while the logical name remains absent.
	for i := range opts.Members {
		opts.Members[i].Driver = nil
	}
	d, err = New(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err = d.Stat(context.Background(), core.NativeKey("cancel")); core.CodeOf(err) != core.NotFound {
		t.Fatal(err)
	}
	if err = d.Close(); err != nil {
		t.Fatal(err)
	}
	// Recoverable data must not conceal a failed native Body.Close.
	opts, members, _ = rig(t, 3)
	cleanup := errors.New("native close did not acknowledge")
	members[0].closeFailure = cleanup
	d, err = New(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err = d.Create(context.Background(), core.NativeKey("file"), strings.NewReader("content"), nil); err != nil {
		t.Fatal(err)
	}
	opened, err := d.Open(context.Background(), core.NativeKey("file"), core.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadAll(opened.Body); !errors.Is(err, cleanup) {
		t.Fatal("cleanup error was hidden by reconstruction", err)
	}
	if err = opened.Body.Close(); err != nil {
		t.Fatal(err)
	}
	untouched := &faultInput{}
	if change, err := d.Create(context.Background(), core.NativeKey("blocked"), untouched, nil); !errors.Is(err, cleanup) || change.Effect != core.Unchanged || untouched.reads != 0 {
		t.Fatal("failed cleanup admitted more I/O", change, err)
	}
	var snapshot bytes.Buffer
	if err = d.Backup(context.Background(), &snapshot); err != nil {
		t.Fatal("metadata recovery blocked by a member cleanup failure", err)
	}
	built := false
	if _, err = d.ReconnectMember(context.Background(), "A", "private-root-A", func(context.Context) (core.Driver, error) {
		built = true
		return nil, nil
	}); !errors.Is(err, cleanup) || built {
		t.Fatal("failed native body cleanup allowed a replacement owner", err)
	}
	if err = d.Close(); !errors.Is(err, cleanup) {
		t.Fatal("retirement lost cleanup ownership", err)
	}
}
