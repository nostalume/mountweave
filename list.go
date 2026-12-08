package core

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Iterator owns a native enumeration. Next has one caller; its positive size is
// a hint, not a required batch length. An empty batch without io.EOF continues
// the enumeration. Final entries may accompany io.EOF. Context applies only to
// the current call, not to the lifetime of the iterator.
type Iterator interface {
	Next(context.Context, int) ([]Metadata, error)
	Close() error
}

// TrashLister optionally enumerates recycled entries of the prepared tree
// root. Metadata.Name is a single name. Metadata.Recycle carries any original
// path and deletion time proved for the same native item. Drivers validate
// native identity and membership in the selected scope; native IDs stay private.
type TrashLister interface {
	EnumerateTrash(context.Context, NativeAddress) (Iterator, error)
}

type ListRequest struct {
	When  Condition
	Query Query
	// Limit bounds the public page, independently of native batch sizes.
	Limit  int
	Cursor string
	// CursorTTL is required on the first request; zero inherits on continuation.
	CursorTTL time.Duration
}

// Page contains observations. A Trash query returns entries without live
// addresses. Recycle holds any verified historical location or deletion time.
type Page struct {
	Items           []Entry    `json:"items"`
	NextCursor      *string    `json:"next_cursor"`
	CursorExpiresAt *time.Time `json:"cursor_expires_at"`
}

type session struct {
	core                 *Core
	principal            Principal
	query                Query
	limit                int
	ttl                  time.Duration
	mount                *Mount
	binding              *binding
	use                  *use
	version              uint64
	revision             uint64
	life                 context.Context
	cancel               context.CancelFunc
	mu                   sync.Mutex
	iter                 Iterator
	pending              []Metadata
	eof, iterClosed      bool
	closeErr             error
	lastInput, nextToken string
	replay               Page
	expires              time.Time
	timer                *time.Timer
	invalid              atomic.Bool
	cleaned              chan struct{}
}

func (c *Core) List(ctx context.Context, p Principal, r ListRequest) (Page, error) {
	ctx, turn, err := enterOrder(ctx, nil)
	if err != nil {
		return Page{}, err
	}
	defer turn.finish(false)
	if err := c.validateInput(ctx, r.Query.address); err != nil {
		return Page{}, err
	}
	if err := r.Query.validate(); err != nil {
		return Page{}, err
	}
	if err := r.When.Validate(); err != nil {
		return Page{}, err
	}
	if !r.When.Empty() && (r.Query.trash || r.Query.address.Namespace() != TreeNamespace) {
		return Page{}, Fail(UnsupportedOperation, nil)
	}
	if r.Cursor != "" {
		c.mu.Lock()
		s := c.tokens[r.Cursor]
		c.mu.Unlock()
		if !s.matches(p, r) {
			return Page{}, Fail(CursorUnavailable, nil)
		}
		if err := c.authorizeListCursor(ctx, p, r.Query, s); err != nil {
			return Page{}, err
		}
		return s.next(ctx, r.Cursor, r.When)
	}
	if r.Limit == 0 {
		r.Limit = DefaultPage
	}
	if r.Limit < 1 || r.Limit > MaxPage || r.CursorTTL <= 0 {
		return Page{}, Fail(InvalidRequest, nil)
	}
	s, err := c.beginList(ctx, p, r.Query, r.Limit, r.CursorTTL, r.When)
	if err != nil {
		return Page{}, err
	}
	return s.next(ctx, "", Condition{})
}

// FirstKey observes the first object under a key prefix. The request owns its
// iterator and releases it before returning, without reserving a cursor slot.
func (c *Core) FirstKey(ctx context.Context, p Principal, prefix Address) (_ Entry, _ bool, err error) {
	ctx, turn, err := enterOrder(ctx, nil)
	if err != nil {
		return Entry{}, false, err
	}
	defer turn.finish(false)
	if err := c.validateInput(ctx, prefix); err != nil {
		return Entry{}, false, err
	}
	if !prefix.IsPrefix() {
		return Entry{}, false, Fail(InvalidRequest, nil)
	}
	u, _, err := c.admitAddress(ctx, p, ListAction, prefix, true)
	if err != nil {
		return Entry{}, false, err
	}
	s := session{query: Keys(prefix.Space(), prefix.Value(), ""), limit: 1, use: u, mount: u.mount, binding: u.binding, life: u.ctx}
	defer func() {
		if !s.iterClosed {
			err = errors.Join(err, s.closeIterator())
		}
	}()
	s.iter, err = u.mount.driver.Enumerate(u.ctx, NativeKeys(u.path, ""))
	if err != nil {
		return Entry{}, false, err
	}
	if s.iter == nil {
		return Entry{}, false, Fail(InvalidUpstreamResponse, errors.New("enumeration has no iterator"))
	}
	for {
		page, more, err := s.advance(ctx)
		if err != nil {
			return Entry{}, false, err
		}
		if len(page.Items) != 0 {
			return page.Items[0], true, nil
		}
		if !more {
			return Entry{}, false, nil
		}
	}
}

func (q Query) action() Action {
	if q.trash {
		return TrashListAction
	}
	return ListAction
}

func trashRoot(at *location) bool {
	return at != nil && at.prefix == at.mount.path && at.path == "/"
}

func (c *Core) authorizeListCursor(ctx context.Context, p Principal, query Query, s *session) error {
	if !query.trash {
		return c.authorize(ctx, p, ListAction, query.address)
	}
	if err := c.authorizeChecked(ctx, p, TrashListAction, query.address); err != nil {
		return err
	}
	c.mu.Lock()
	at, _, err := c.resolveRequestLocked(ctx, query.address)
	inScope := trashRoot(at)
	sameBinding := inScope && c.validAtLocked(at) && (s == nil || at.binding == s.binding)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if !inScope {
		if s != nil {
			return Fail(CursorUnavailable, nil)
		}
		return Fail(InvalidRequest, errors.New("recycle bin requires a primary mount root"))
	}
	if !sameBinding {
		return Fail(CursorUnavailable, nil)
	}
	return ctx.Err()
}

func (c *Core) beginList(ctx context.Context, p Principal, query Query, limit int, ttl time.Duration, when Condition) (*session, error) {
	target, action := query.address, query.action()
	if err := c.authorizeChecked(ctx, p, action, target); err != nil {
		return nil, err
	}
	c.mu.Lock()
	at, names, err := c.resolveRequestLocked(ctx, target)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var trash TrashLister
	if query.trash {
		if !trashRoot(at) {
			return nil, Fail(InvalidRequest, errors.New("recycle bin requires a primary mount root"))
		}
		var ok bool
		trash, ok = at.mount.driver.(TrashLister)
		if !ok {
			return nil, Fail(UnsupportedOperation, nil)
		}
	}
	if at != nil {
		if !at.validExtent() {
			return nil, Fail(InvalidPath, nil)
		}
		if err = c.authorizeBinding(ctx, p, action, at); err != nil {
			return nil, err
		}
	}
	s := &session{core: c, principal: p, query: query, limit: limit, cleaned: make(chan struct{}), ttl: ttl, expires: time.Now().Add(ttl)}
	s.mu.Lock()
	c.mu.Lock()
	if c.opts.MaxCursors > 0 && len(c.sessions) >= c.opts.MaxCursors {
		c.mu.Unlock()
		s.mu.Unlock()
		return nil, Fail(CapacityExceeded, nil)
	}
	var u *use
	if at != nil {
		u, err = c.borrowAtLocked(context.Background(), at)
	} else if c.closed {
		err = Fail(MountUnavailable, nil)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		c.mu.Unlock()
		s.mu.Unlock()
		if u != nil {
			u.release()
		}
		return nil, err
	}
	s.use = u
	s.version = c.version
	if u != nil {
		s.mount = u.mount
		s.binding = u.binding
		s.revision = u.mount.revision
		s.life = u.ctx
		s.cancel = u.cancel
	} else {
		s.life, s.cancel = context.WithCancel(context.Background())
	}
	c.sessions[s] = struct{}{}
	c.mu.Unlock()
	s.timer = time.AfterFunc(time.Until(s.expires), s.invalidate)
	call, end := requestScope(ctx, s.life)
	if trash != nil {
		s.iter, err = trash.EnumerateTrash(call, u.native())
	} else if u != nil {
		native := NativeChildren(u.native())
		if target.namespace == KeyNamespace {
			native = NativeKeys(u.path, query.delimiter)
			if query.after != "" {
				native = native.After(u.keyBase() + query.after)
			}
		}
		s.iter, err = u.mount.driver.Enumerate(call, native)
	} else {
		items := make([]Metadata, 0, len(names))
		for _, name := range names {
			err = c.authorize(call, p, StatAction, Path(childPath(target.value, name)))
			if err == nil {
				items = append(items, Metadata{Name: name, Kind: Directory})
			} else if CodeOf(err) != PermissionDenied {
				break
			} else {
				err = nil
			}
		}
		err = observedCause(call, err)
		s.iter = &virtualIterator{items: items}
	}
	end()
	if err == nil && s.iter == nil {
		err = Fail(InvalidUpstreamResponse, errors.New("enumeration has no iterator"))
	}
	if err == nil {
		err = when.Check(Evidence{}, true)
	}
	if err != nil {
		s.invalidate()
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *session) next(ctx context.Context, token string, when Condition) (Page, error) {
	if !s.mu.TryLock() {
		return Page{}, Fail(CapacityExceeded, nil)
	}
	defer s.mu.Unlock()
	c := s.core
	c.mu.Lock()
	valid := s.validLocked()
	c.mu.Unlock()
	if !valid {
		s.invalidate()
		return Page{}, Fail(CursorUnavailable, nil)
	}
	replay := token != "" && token == s.lastInput
	if !replay && token != s.nextToken {
		return Page{}, Fail(CursorUnavailable, nil)
	}
	if err := when.Check(Evidence{}, true); err != nil {
		return Page{}, err
	}
	if replay {
		return clonePage(s.replay), nil
	}
	page, more, err := s.advance(ctx)
	if err != nil {
		s.invalidate()
		return Page{}, err
	}
	return s.publish(token, page, more)
}

func (s *session) matches(p Principal, r ListRequest) bool {
	return s != nil && s.principal == p && s.query == r.Query &&
		(r.Limit == 0 || r.Limit == s.limit) && (r.CursorTTL == 0 || r.CursorTTL == s.ttl)
}

// validLocked is evaluated under the core lock at admission and publication.
func (s *session) validLocked() bool {
	return !s.core.closed && !s.invalid.Load() && time.Now().Before(s.expires) &&
		((s.mount != nil && !s.mount.retiring && s.binding.active && s.revision == s.mount.revision) || (s.mount == nil && s.version == s.core.version))
}

// advance owns only native progress and projection. The caller owns the iterator.
func (s *session) advance(ctx context.Context) (Page, bool, error) {
	if len(s.pending) == 0 && !s.eof {
		call, end := requestScope(ctx, s.life)
		defer end()
		batch, err := s.iter.Next(call, s.limit)
		if err != nil && !errors.Is(err, io.EOF) {
			return Page{}, false, err
		}
		if err := call.Err(); err != nil {
			return Page{}, false, err
		}
		s.pending = batch
		s.eof = errors.Is(err, io.EOF)
	}
	n := min(s.limit, len(s.pending))
	page := Page{Items: make([]Entry, n)}
	root := s.query.address
	room := childRoom(root.value)
	for i, meta := range s.pending[:n] {
		if s.query.trash {
			entry, err := projectRecycled(root.value, meta)
			if err != nil {
				return Page{}, false, err
			}
			page.Items[i] = entry
			continue
		}
		var target Address
		if root.namespace == TreeNamespace {
			if !ValidName(meta.Name) || len(meta.Name) > room {
				return Page{}, false, Fail(UnrepresentableName, nil)
			}
			target = Path(childPath(root.value, meta.Name))
		} else {
			base := s.binding.keyBase()
			if !utf8.ValidString(meta.Name) || !strings.HasPrefix(meta.Name, base) {
				return Page{}, false, Fail(InvalidUpstreamResponse, nil)
			}
			key := strings.TrimPrefix(meta.Name, base)
			if !strings.HasPrefix(key, root.value) || key == "" || (meta.Kind != File && meta.Kind != PrefixGroup) {
				return Page{}, false, Fail(InvalidUpstreamResponse, nil)
			}
			target = Key(root.space, key)
			if meta.Kind == PrefixGroup {
				if s.query.delimiter == "" || !strings.HasSuffix(key, s.query.delimiter) {
					return Page{}, false, Fail(InvalidUpstreamResponse, nil)
				}
				target = Prefix(root.space, key)
			}
			meta.Name = key
		}
		entry, err := project(target, meta)
		if err != nil {
			return Page{}, false, err
		}
		if s.mount == nil {
			entry.Virtual = true
		}
		page.Items[i] = entry
	}
	clear(s.pending[:n])
	s.pending = s.pending[n:]
	if len(s.pending) == 0 {
		s.pending = nil
	}
	more := len(s.pending) > 0 || !s.eof
	if !more {
		if err := s.closeIterator(); err != nil {
			return Page{}, false, err
		}
	}
	return page, more, nil
}

func projectRecycled(root string, meta Metadata) (Entry, error) {
	if !ValidName(meta.Name) {
		return Entry{}, Fail(UnrepresentableName, nil)
	}
	meta.Evidence = Evidence{}
	entry, err := project(Address{}, meta)
	if err != nil {
		return Entry{}, err
	}
	entry.Name = meta.Name
	if meta.Recycle == nil {
		return entry, nil
	}
	recycle := *meta.Recycle
	if original := recycle.OriginalPath; original != "" {
		if original == "/" || ValidatePath(original) != nil || original[strings.LastIndexByte(original, '/')+1:] != meta.Name {
			return Entry{}, Fail(InvalidUpstreamResponse, errors.New("invalid original recycle path"))
		}
		recycle.OriginalPath = joinPath(root, original)
		if !pathExtent(recycle.OriginalPath) {
			return Entry{}, Fail(UnrepresentableName, nil)
		}
	}
	if recycle.DeletedAt != nil {
		at := recycle.DeletedAt.UTC()
		if year := at.Year(); year < 1 || year > 9999 {
			return Entry{}, Fail(InvalidUpstreamResponse, errors.New("invalid recycle deletion time"))
		}
		recycle.DeletedAt = &at
	}
	if recycle.OriginalPath != "" || recycle.DeletedAt != nil {
		entry.Recycle = &recycle
	}
	return entry, nil
}

// publish commits progress and replay aliases atomically with invalidation.
func (s *session) publish(token string, page Page, more bool) (Page, error) {
	c := s.core
	c.mu.Lock()
	valid := s.validLocked()
	if !valid {
		c.mu.Unlock()
		s.invalidate()
		return Page{}, Fail(CursorUnavailable, nil)
	}
	if s.lastInput != "" {
		delete(c.tokens, s.lastInput)
	}
	if s.nextToken != "" {
		delete(c.tokens, s.nextToken)
	}
	s.lastInput = token
	s.nextToken = ""
	if more {
		next := rand.Text()
		s.nextToken = next
		c.tokens[next] = s
		page.NextCursor = &next
		expires := s.expires.UTC()
		page.CursorExpiresAt = &expires
	}
	if token != "" {
		c.tokens[token] = s
	}
	c.mu.Unlock()
	if token != "" {
		s.replay = clonePage(page)
	} else if !more {
		s.invalidate()
	}
	return page, nil
}

func (s *session) closeIterator() error {
	if s.iterClosed {
		return s.closeErr
	}
	s.iterClosed = true
	if s.iter != nil {
		s.closeErr = s.iter.Close()
	}
	if s.use != nil {
		if s.closeErr == nil {
			s.use.release()
			s.use = nil
		} else {
			s.use.failed(s.closeErr, s.iter)
		}
	}
	if s.closeErr == nil {
		s.iter = nil
	}
	return s.closeErr
}

func (s *session) invalidate() {
	if !s.invalid.CompareAndSwap(false, true) {
		return
	}
	s.cancel()
	c := s.core
	c.mu.Lock()
	if c.tokens[s.lastInput] == s {
		delete(c.tokens, s.lastInput)
	}
	if c.tokens[s.nextToken] == s {
		delete(c.tokens, s.nextToken)
	}
	c.mu.Unlock()
	go func() {
		s.mu.Lock()
		if s.timer != nil {
			s.timer.Stop()
		}
		err := s.closeIterator()
		s.pending = nil
		s.replay = Page{}
		s.mu.Unlock()
		c.mu.Lock()
		if err == nil {
			delete(c.sessions, s)
		}
		close(s.cleaned)
		c.mu.Unlock()
	}()
}

func (s *session) cleanupError() error { s.mu.Lock(); defer s.mu.Unlock(); return s.closeErr }

func waitForCursors(ctx context.Context, cursors []*session, err error) error {
	for _, s := range cursors {
		select {
		case <-s.cleaned:
			err = errors.Join(err, s.cleanupError())
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}

func clonePage(p Page) Page {
	q := Page{
		Items:           make([]Entry, len(p.Items)),
		NextCursor:      copyPointer(p.NextCursor),
		CursorExpiresAt: copyPointer(p.CursorExpiresAt),
	}
	copy(q.Items, p.Items)
	for i := range q.Items {
		entry := &q.Items[i]
		entry.Size = copyPointer(entry.Size)
		entry.ModifiedAt = copyPointer(entry.ModifiedAt)
		if recycle := copyPointer(entry.Recycle); recycle != nil {
			recycle.DeletedAt = copyPointer(recycle.DeletedAt)
			entry.Recycle = recycle
		}
	}
	return q
}

type virtualIterator struct{ items []Metadata }

func (v *virtualIterator) Next(ctx context.Context, n int) ([]Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n > len(v.items) {
		n = len(v.items)
	}
	items := v.items[:n]
	v.items = v.items[n:]
	if len(v.items) == 0 {
		return items, io.EOF
	}
	return items, nil
}

func (v *virtualIterator) Close() error { v.items = nil; return nil }

// CheckCursor validates a continuation without advancing it.
// No I/O or extra enumeration is performed.
func (c *Core) CheckCursor(ctx context.Context, p Principal, r ListRequest) error {
	if err := c.validateInput(ctx, r.Query.address); err != nil {
		return err
	}
	if err := r.Query.validate(); err != nil {
		return err
	}
	if r.Cursor == "" {
		return c.authorizeListCursor(ctx, p, r.Query, nil)
	}
	c.mu.Lock()
	s := c.tokens[r.Cursor]
	valid := s.matches(p, r) && s.validLocked()
	c.mu.Unlock()
	if !valid {
		return Fail(CursorUnavailable, nil)
	}
	return c.authorizeListCursor(ctx, p, r.Query, s)
}

// ReleaseCursor closes an owned enumeration, including in-flight work. A revoked
// read grant does not prevent cleanup of the principal's existing resource.
func (c *Core) ReleaseCursor(ctx context.Context, p Principal, token string) error {
	c.mu.Lock()
	s := c.tokens[token]
	valid := s != nil && p != "" && s.principal == p
	c.mu.Unlock()
	if !valid {
		return Fail(CursorUnavailable, nil)
	}
	s.invalidate()
	select {
	case <-s.cleaned:
		return s.cleanupError()
	case <-ctx.Done():
		return ctx.Err()
	}
}
