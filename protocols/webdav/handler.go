// Package webdav exposes bounded tree and object views through an HTTP handler.
// The host owns authentication and the server. All file effects enter Core.
// This basic endpoint does not advertise a WebDAV compliance class or locking.
//
// Handler directly exposes OPTIONS, PROPFIND, GET/HEAD, PUT
// MKCOL, COPY, MOVE and DELETE through the same Core. Its PUT selects complete publication and
// reports observed creation/replacement; If-None-Match:* selects IfAbsent.
// The host supplies identity, route/root, XML/list/tree budgets and cursor lifetime.
// COPY maps Depth 0/infinity to Self/Recursive, and Overwrite T/F maps to
// Replace/CreateNew. MOVE and DELETE accept infinity. Destination must stay in
// this export and authority; no remote URL is fetched. Actual tree failures use
// 207 with failed hrefs, omitting default success and inferred dependency rows.
// List responses reuse existing cursor cleanup. No WebDAV class, locking or
// user-property transaction is advertised.
package webdav

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/protocols/internal/httpwire"
)

type Limits struct {
	XMLBytes    int64
	ListEntries int
	// ListNameBytes bounds retained name, address and evidence string bytes.
	ListNameBytes int
}

type Options struct {
	Prefix string
	Root   core.Address
	// ProjectedWrite permits file changes and MKCOL when the host has checked
	// that this key view can enforce its constraints at commit.
	ProjectedWrite bool
	// Authenticate writes its own challenge/response on failure and returns false.
	Authenticate func(http.ResponseWriter, *http.Request) (core.Principal, bool)
	CursorTTL    time.Duration
	Limits       Limits
	// Tree bounds each COPY/MOVE/DELETE discovery plan. Both MaxEntries and
	// MaxPlanBytes must be positive; Concurrency defaults to serial execution.
	Tree core.TreeOptions
	// CreateOnly allows new files and byte-equivalent PUT retries. COPY and MOVE
	// require Overwrite:F in this mode.
	CreateOnly bool
	// RequireLength rejects PUT without a known body length.
	RequireLength bool
}

// NegotiateWrite checks the selected PUT policy against a mounted source.
// A nil selection chooses the strongest declared mode. Undeclared sources
// retain the legacy default and are checked by Core when a request executes.
func NegotiateWrite(cap core.PublicationCapabilities, createOnly *bool) (bool, error) {
	if !cap.Known {
		return createOnly != nil && *createOnly, nil
	}
	if cap.ObserveTarget {
		if cap.Replace && (createOnly == nil || !*createOnly) {
			return false, nil
		}
		if cap.Create && (createOnly == nil || *createOnly) {
			return true, nil
		}
	}
	return false, core.Fail(core.UnsupportedOperation, errors.New("mount cannot publish files in the requested WebDAV write mode"))
}

type Handler struct {
	files   *core.Core
	options Options
}

func New(files *core.Core, options Options) (*Handler, error) {
	prefix := strings.TrimSuffix(options.Prefix, "/")
	if prefix == "" {
		prefix = "/"
	}
	root := options.Root
	if files == nil || options.Authenticate == nil || root.Validate() != nil ||
		(root.Namespace() == core.KeyNamespace && (!root.IsPrefix() || root.Value() != "" && !strings.HasSuffix(root.Value(), "/"))) ||
		options.Prefix == "" || core.ValidatePath(prefix) != nil ||
		options.CursorTTL <= 0 || options.Limits.XMLBytes <= 0 || options.Limits.ListEntries <= 0 || options.Limits.ListNameBytes <= 0 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	if options.Tree.MaxEntries <= 0 || options.Tree.MaxPlanBytes <= 0 || options.Tree.Concurrency < 0 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	options.Prefix = prefix
	return &Handler{files: files, options: options}, nil
}

const methods = "OPTIONS, PROPFIND, GET, HEAD, PUT, MKCOL, COPY, MOVE, DELETE"

func (h *Handler) allowedMethods() string {
	if !h.options.Root.IsPrefix() {
		return methods
	}
	if h.options.ProjectedWrite {
		return "OPTIONS, PROPFIND, GET, HEAD, PUT, MKCOL, DELETE"
	}
	return "OPTIONS, PROPFIND, GET, HEAD"
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p, ok := h.options.Authenticate(w, r)
	if !ok {
		return
	}
	if p == "" {
		fail(w, http.StatusForbidden, "forbidden")
		return
	}
	a, err := h.address(r.URL)
	if err != nil {
		h.failure(w, r, err)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	allow := h.allowedMethods()
	if h.options.Root.IsPrefix() && !allowsMethod(allow, r.Method) {
		w.Header().Set("Allow", allow)
		fail(w, http.StatusMethodNotAllowed, "unsupported-method")
		return
	}
	switch r.Method {
	case "OPTIONS":
		w.Header().Set("Allow", allow)
		w.WriteHeader(http.StatusNoContent)
	case "PROPFIND":
		h.propfind(w, r, p, a)
	case http.MethodGet, http.MethodHead:
		h.read(w, r, p, a)
	case http.MethodPut:
		if h.options.Root.IsPrefix() && (a.IsPrefix() || strings.HasSuffix(r.URL.Path, "/")) {
			h.failure(w, r, core.Fail(core.NotFile, nil))
			return
		}
		h.put(w, r, p, a)
	case "COPY", "MOVE", http.MethodDelete:
		h.manage(w, r, p, a)
	case "MKCOL":
		if !noConditions(w, r) {
			return
		}
		var one [1]byte
		var input io.Reader = r.Body
		if input == nil {
			input = http.NoBody
		}
		_, err := io.ReadFull(input, one[:])
		if err != io.EOF {
			fail(w, http.StatusUnsupportedMediaType, "unsupported-body")
			return
		}
		if h.options.Root.IsPrefix() {
			if a.IsPrefix() {
				fail(w, http.StatusMethodNotAllowed, "already-exists")
				return
			}
			zero := int64(0)
			marker := core.Key(a.Space(), a.Value()+"/")
			_, err = h.files.Write(r.Context(), p, marker, http.NoBody, &zero, core.WriteOptions{
				Policy: core.Publish(core.IfAbsent()), KeyConstraint: &core.KeyConstraint{Root: h.options.Root.Value()},
			})
		} else {
			_, err = h.files.Mkdir(r.Context(), p, a)
		}
		if core.CodeOf(err) == core.AlreadyExists || h.options.Root.IsPrefix() && core.CodeOf(err) == core.PreconditionFailed {
			fail(w, http.StatusMethodNotAllowed, "already-exists")
			return
		}
		if err != nil {
			h.failure(w, r, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
	default:
		w.Header().Set("Allow", methods)
		fail(w, http.StatusMethodNotAllowed, "unsupported-method")
	}
}

// URL.Path was decoded by net/http. Never decode it a second time or clean an
// invalid path into an accepted one; Root and Prefix have different ownership.
func (h *Handler) address(u *url.URL) (core.Address, error) {
	escaped := strings.ToLower(u.EscapedPath())
	if u.RawQuery != "" || strings.Contains(escaped, "%2f") || strings.Contains(escaped, "%5c") {
		return core.Address{}, core.Fail(core.InvalidPath, nil)
	}
	p := u.Path
	if h.options.Prefix != "/" {
		if p != h.options.Prefix && !strings.HasPrefix(p, h.options.Prefix+"/") {
			return core.Address{}, core.Fail(core.NotFound, nil)
		}
		p = strings.TrimPrefix(p, h.options.Prefix)
	}
	if p == "" || p == "/" {
		return h.options.Root, nil
	}
	p = strings.TrimSuffix(p, "/")
	if err := core.ValidatePath(p); err != nil {
		return core.Address{}, err
	}
	if h.options.Root.IsPrefix() {
		return core.Key(h.options.Root.Space(), h.options.Root.Value()+p[1:]), nil
	}
	root := strings.TrimSuffix(h.options.Root.Value(), "/")
	return core.Path(root + p), nil
}

func noConditions(w http.ResponseWriter, r *http.Request) bool {
	for _, name := range []string{"If", "If-Match", "If-None-Match", "If-Unmodified-Since", "If-Modified-Since", "If-Range", "Range", "Content-Range"} {
		if len(r.Header.Values(name)) != 0 {
			fail(w, http.StatusNotImplemented, "unsupported-condition")
			return false
		}
	}
	return true
}

func (h *Handler) put(w http.ResponseWriter, r *http.Request, p core.Principal, a core.Address) {
	conditions, parseErr := httpwire.ParseConditions(r.Header)
	if parseErr != nil {
		h.failure(w, r, parseErr)
		return
	}
	for _, name := range []string{"If-Range", "Range", "Content-Range"} {
		if len(r.Header.Values(name)) != 0 {
			fail(w, 501, "unsupported-condition")
			return
		}
	}
	if encoding := r.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
		fail(w, 415, "unsupported-encoding")
		return
	}
	if h.options.RequireLength && r.ContentLength < 0 {
		fail(w, http.StatusLengthRequired, "content-length-required")
		return
	}
	var length *int64
	if r.ContentLength >= 0 {
		n := r.ContentLength
		length = &n
	}
	var input io.Reader = r.Body
	if input == nil {
		input = http.NoBody
	}
	when := conditions.When
	var replay *putDigest
	if h.options.CreateOnly {
		if when.Empty() {
			replay = newPutDigest(input)
			input = replay
			when = core.IfAbsent()
		} else if !when.IsAbsent() {
			fail(w, http.StatusNotImplemented, "unsupported-condition")
			return
		}
	}
	write := core.WriteOptions{Policy: core.Publish(when), ObserveTarget: true}
	if h.options.Root.IsPrefix() {
		write.KeyConstraint = &core.KeyConstraint{Root: h.options.Root.Value()}
	}
	change, err := h.files.Write(r.Context(), p, a, input, length, write)
	if replay != nil && change.Effect == core.Unchanged && core.CodeOf(err) == core.PreconditionFailed {
		if err := h.confirmPut(r.Context(), p, a, replay, length); err != nil {
			h.failure(w, r, err)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	httpwire.EvidenceHeaders(w, change.Evidence)
	if err != nil {
		h.failure(w, r, err)
		return
	}
	switch change.Before {
	case core.TargetMissing:
		w.WriteHeader(http.StatusCreated)
	case core.TargetPresent:
		w.WriteHeader(http.StatusNoContent)
	default:
		fail(w, http.StatusBadGateway, "missing-publication-observation")
	}
}

func (h *Handler) read(w http.ResponseWriter, r *http.Request, p core.Principal, a core.Address) {
	conditions, parseErr := httpwire.ParseConditions(r.Header)
	if parseErr != nil {
		h.failure(w, r, parseErr)
		return
	}
	var wanted *core.Range
	var err error
	// If-Range uses the permitted full-representation fallback until conditional
	// native reading is available; there is no racy metadata preflight.
	if r.Method != http.MethodHead && len(r.Header.Values("If-Range")) == 0 {
		wanted, err = httpwire.ParseRange(r.Header)
		if err != nil {
			h.failure(w, r, err)
			return
		}
	}
	ctx := r.Context()
	projected := h.options.Root.IsPrefix()
	if projected {
		ctx, err = h.viewContext(ctx, a)
		if err != nil {
			h.failure(w, r, err)
			return
		}
	}
	if r.Method == http.MethodHead {
		selection := core.ReadSelection{When: conditions.When}
		var entry core.Entry
		if projected {
			entry, err = h.keyEntry(ctx, p, a, core.ReadAction, selection)
		} else {
			entry, err = h.files.Inspect(ctx, p, core.ReadAction, a, selection)
		}
		if err != nil {
			h.failure(w, r, err)
			return
		}
		if entry.Kind != core.File || projected && strings.HasSuffix(r.URL.Path, "/") {
			fail(w, 405, "not-file")
			return
		}
		contentHeaders(w, entry, entry.Size)
		w.WriteHeader(http.StatusOK)
		return
	}
	if projected {
		entry, err := h.keyEntry(ctx, p, a, core.ReadAction, core.ReadSelection{})
		if err != nil {
			h.failure(w, r, err)
			return
		}
		if entry.Kind != core.File || strings.HasSuffix(r.URL.Path, "/") {
			fail(w, http.StatusMethodNotAllowed, "not-file")
			return
		}
	}
	opened, err := h.files.Open(ctx, p, a, core.OpenOptions{Range: wanted, Selection: core.ReadSelection{When: conditions.When}})
	if err != nil {
		h.failure(w, r, err)
		return
	}
	contentHeaders(w, opened.Entry, opened.Length)
	copyErr, closeErr := httpwire.WriteBody(w, opened)
	if copyErr != nil || closeErr != nil {
		panic(http.ErrAbortHandler)
	}
}

func contentHeaders(w http.ResponseWriter, entry core.Entry, length *int64) {
	httpwire.EvidenceHeaders(w, entry.Evidence)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	httpwire.LengthHeader(w.Header(), length)
	if entry.ModifiedAt != nil {
		w.Header().Set("Last-Modified", entry.ModifiedAt.UTC().Format(http.TimeFormat))
	}
}

func (h *Handler) failure(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return
	}
	if status, ok := httpwire.ConditionStatus(w, r, err); ok {
		if status == 304 {
			w.WriteHeader(status)
		} else {
			fail(w, status, string(core.CodeOf(err)))
		}
		return
	}
	status := operationStatus(err)
	var operation *core.OperationError
	if errors.As(err, &operation) && operation.Side == core.TargetSide && core.CodeOf(err) == core.NotFound {
		status = 409
	}
	if core.CodeOf(err) == core.NotFound && (r.Method == "PUT" || r.Method == "MKCOL") {
		status = 409
	}
	if status == http.StatusRequestedRangeNotSatisfiable {
		httpwire.RangeErrorHeader(w.Header(), err)
	}
	fail(w, status, string(core.CodeOf(err)))
}

func fail(w http.ResponseWriter, status int, code string) {
	// Domain codes are safe identifiers. Native errors, paths and credentials
	// never enter the wire body.
	w.Header().Del("Content-Length")
	http.Error(w, code, status)
}

func (h *Handler) entries(ctx context.Context, p core.Principal, root core.Entry, children bool) (entries []core.Entry, err error) {
	remaining := h.options.Limits.ListNameBytes
	add := func(e core.Entry) error {
		n := len(e.Name) + len(e.Address.Value()) + len(e.Evidence.Validator.Domain) + len(e.Evidence.Validator.Tag) + len(e.Evidence.Version)
		if len(entries) >= h.options.Limits.ListEntries || n > remaining {
			return core.Fail(core.ResponseBudgetExceeded, nil)
		}
		remaining -= n
		entries = append(entries, e)
		return nil
	}
	if err = add(root); err != nil || !children || root.Kind != core.Directory {
		return
	}
	query := core.Children(root.Address)
	var seen map[string]bool
	if root.Address.IsPrefix() {
		prefix := root.Address.Value()
		query = core.Keys(root.Address.Space(), prefix, "/").After(prefix)
		seen = make(map[string]bool)
	}
	cursor := ""
	defer func() {
		if cursor != "" {
			cleanupErr := h.files.ReleaseCursor(context.WithoutCancel(ctx), p, cursor)
			if core.CodeOf(cleanupErr) != core.CursorUnavailable {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	for {
		page, listErr := h.files.List(ctx, p, core.ListRequest{Query: query, Limit: min(core.MaxPage, h.options.Limits.ListEntries), Cursor: cursor, CursorTTL: h.options.CursorTTL})
		if listErr != nil {
			return nil, listErr
		}
		cursor = ""
		if page.NextCursor != nil {
			cursor = *page.NextCursor
		}
		for _, e := range page.Items {
			if seen != nil {
				e.Name = strings.TrimPrefix(e.Address.Value(), root.Address.Value())
				if e.Kind == core.PrefixGroup {
					e.Name = strings.TrimSuffix(e.Name, "/")
					e.Kind, e.Virtual = core.Directory, true
					switch e.GroupMarker {
					case core.GroupMarkerNonempty:
						return nil, core.Fail(core.PathAmbiguous, nil)
					case core.GroupMarkerUnknown:
						e.ModifiedAt, err = h.inspectMarker(ctx, p, e.Address)
						if err != nil {
							return nil, err
						}
					}
				}
				if !core.ValidName(e.Name) || seen[e.Name] {
					return nil, core.Fail(core.PathAmbiguous, nil)
				}
				seen[e.Name] = true
			}
			if err = add(e); err != nil {
				return nil, err
			}
		}
		if cursor == "" {
			return
		}
	}
}
