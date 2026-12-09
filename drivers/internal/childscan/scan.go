// Package childscan works with native directory listings.
package childscan

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"

	core "github.com/nostalume/mountweave"
)

// Unique retains one candidate until native enumeration proves it unique.
// Only literal io.EOF confirms a complete scan and may accompany final entries.
// The caller owns page progress, validation, budgets and response cleanup.
func Unique[T any, ID comparable](ctx context.Context, name string, next func(context.Context) ([]T, error), identify func(T) (ID, string)) (found T, exists bool, err error) {
	var foundID ID
	for {
		if err := ctx.Err(); err != nil {
			return found, exists, err
		}
		batch, err := next(ctx)
		if err != nil && err != io.EOF {
			return found, exists, err
		}
		for _, child := range batch {
			id, observed := identify(child)
			if observed != name {
				continue
			}
			if exists {
				if id == foundID {
					return found, exists, core.Fail(core.InvalidUpstreamResponse, errors.New("native child identity repeated"))
				}
				return found, exists, core.Fail(core.PathAmbiguous, nil)
			}
			found, exists, foundID = child, true, id
		}
		if err == io.EOF {
			return found, exists, ctx.Err()
		}
	}
}

// Resolve walks a validated tree path using the driver's exact child lookup.
func Resolve[T any](ctx context.Context, path string, root T, child func(context.Context, T, string) (T, error)) (T, error) {
	if path == "/" {
		return root, nil
	}
	for name := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		next, err := child(ctx, root, name)
		if err != nil {
			var zero T
			return zero, err
		}
		root = next
	}
	return root, nil
}

// Find returns an exact child only after Unique completes the native listing.
func Find[T any, ID comparable](ctx context.Context, name string, next func(context.Context) ([]T, error), identify func(T) (ID, string)) (T, error) {
	child, exists, err := Unique(ctx, name, next, identify)
	var zero T
	if err != nil {
		return zero, err
	}
	if !exists {
		return zero, core.Fail(core.NotFound, nil)
	}
	return child, nil
}

// PageScope releases one native request's cancellation links.
type PageScope struct {
	stop   func() bool
	cancel context.CancelFunc
}

// PageContext makes one native request cancellable by its caller or iterator.
func PageContext(ctx, life context.Context) (context.Context, PageScope) {
	call, cancel := context.WithCancel(ctx)
	return call, PageScope{stop: context.AfterFunc(life, cancel), cancel: cancel}
}

func (s PageScope) End() {
	s.stop()
	s.cancel()
}

// ReadPage scopes one native page request to the caller and iterator lifetime.
// The iterator serializes calls and owns its native continuation and cleanup.
func ReadPage[T any](ctx, life context.Context, n int, next func(context.Context) ([]T, error)) ([]T, error) {
	if life.Err() != nil {
		return nil, io.ErrClosedPipe
	}
	if n < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	call, scope := PageContext(ctx, life)
	defer scope.End()
	items, err := next(call)
	if cause := call.Err(); cause != nil {
		if err == io.EOF {
			err = nil
		}
		return nil, errors.Join(cause, err)
	}
	return items, err
}

// MapPages owns a listing whose native pages can be mapped to metadata without
// further I/O. The listing still controls its continuation and page size.
func MapPages[T any](ctx context.Context, next func(context.Context) ([]T, error), project func(T) (core.Metadata, bool)) core.Iterator {
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &pageIterator[T]{life: life, cancel: cancel, next: next, project: project}
}

type pageIterator[T any] struct {
	mu      sync.Mutex
	life    context.Context
	cancel  context.CancelFunc
	next    func(context.Context) ([]T, error)
	project func(T) (core.Metadata, bool)
}

func (i *pageIterator[T]) Next(ctx context.Context, n int) ([]core.Metadata, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	items, err := ReadPage(ctx, i.life, n, i.next)
	if err != nil && err != io.EOF {
		return nil, err
	}
	result := make([]core.Metadata, 0, len(items))
	for _, item := range items {
		if entry, keep := i.project(item); keep {
			result = append(result, entry)
		}
	}
	return result, err
}

func (i *pageIterator[T]) Close() error {
	i.cancel()
	i.mu.Lock()
	i.next, i.project = nil, nil
	i.mu.Unlock()
	return nil
}

// PageTokens tracks native progress within one listing. An empty token ends it
// and releases its history. A repeated token leaves progress unchanged.
type PageTokens struct {
	Current string
	Done    bool
	seen    map[string]struct{}
}

func (p *PageTokens) Advance(next string) bool {
	if next == "" {
		*p = PageTokens{Done: true}
		return true
	}
	if _, seen := p.seen[next]; seen || next == p.Current {
		return false
	}
	if p.Current != "" {
		if p.seen == nil {
			p.seen = make(map[string]struct{})
		}
		p.seen[p.Current] = struct{}{}
	}
	p.Current, p.Done = next, false
	return true
}

// TokenPage publishes a native marker page after checking that it advances.
// A terminal page keeps its entries and releases the token history.
func TokenPage[T any](p *PageTokens, next string, items []T, repeated string) ([]T, error) {
	if !p.Advance(next) {
		return nil, core.Fail(core.InvalidUpstreamResponse, errors.New(repeated))
	}
	if p.Done {
		return items, io.EOF
	}
	return items, nil
}

// Items transfers an already-read list to an iterator. Next returns slices of
// that list, and Close releases the remaining entries.
func Items(items []core.Metadata) core.Iterator {
	return &itemsIterator{items: items}
}

type itemsIterator struct {
	mu     sync.Mutex
	items  []core.Metadata
	closed bool
}

func (i *itemsIterator) Next(ctx context.Context, n int) ([]core.Metadata, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return nil, io.ErrClosedPipe
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	n = min(n, len(i.items))
	items := i.items[:n:n]
	if n == len(i.items) {
		i.items = nil
		return items, io.EOF
	}
	i.items = i.items[n:]
	return items, nil
}

func (i *itemsIterator) Close() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.closed, i.items = true, nil
	return nil
}
