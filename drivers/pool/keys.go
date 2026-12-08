package pool

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"unicode/utf8"

	core "github.com/nostalume/mountweave"
	bolt "go.etcd.io/bbolt"
)

func (*Driver) SupportsNamespace(n core.Namespace) bool { return n == core.KeyNamespace }

func (*Driver) PublicationCapabilities(n core.Namespace) core.PublicationCapabilities {
	keys := n == core.KeyNamespace
	return core.PublicationCapabilities{Known: true, Create: keys, Replace: keys, ObserveTarget: keys, KeyConstraint: keys}
}

func objectKey(address core.NativeAddress) (string, error) {
	if address.Namespace() != core.KeyNamespace {
		return "", core.Fail(core.UnsupportedOperation, nil)
	}
	key := address.Value()
	if key == "" || len(key) > bolt.MaxKeySize || !utf8.ValidString(key) {
		return "", core.Fail(core.InvalidRequest, nil)
	}
	return key, nil
}

type treeConstraint struct {
	root                string
	enabled, collection bool
}

func constrainKey(key string, option *core.KeyConstraint) (treeConstraint, error) {
	if option == nil {
		return treeConstraint{}, nil
	}
	root := option.Root
	file, marker := strings.CutSuffix(strings.TrimPrefix(key, root), "/")
	if file == "" || (root != "" && (!strings.HasSuffix(root, "/") || !strings.HasPrefix(key, root))) ||
		core.ValidatePath("/"+file) != nil {
		return treeConstraint{}, core.Fail(core.InvalidPath, nil)
	}
	return treeConstraint{root: root, enabled: true, collection: marker}, nil
}

// check runs again under the lock that serializes catalog publication.
// Prefix conflicts are index seeks, independent of the number of descendants.
func (v treeConstraint) check(tx *bolt.Tx, key string) error {
	if !v.enabled {
		return nil
	}
	entries := tx.Bucket(entriesKey)
	hasPrefix := func(prefix string) bool {
		raw := []byte(prefix)
		first, _ := entries.Cursor().Seek(raw)
		return bytes.HasPrefix(first, raw)
	}
	marker := func(prefix string) (bool, error) {
		raw := entries.Get([]byte(prefix))
		if raw == nil {
			return false, nil
		}
		f, err := fileGeneration(tx, raw)
		if err == nil && f.Length != 0 {
			err = core.Fail(core.PathAmbiguous, nil)
		}
		return true, err
	}
	file := strings.TrimSuffix(key, "/")
	for sub := file; ; {
		i := strings.LastIndexByte(sub, '/')
		if i < len(v.root) {
			break
		}
		parent, prefix := sub[:i], sub[:i+1]
		if entries.Get([]byte(parent)) != nil {
			if hasPrefix(prefix) {
				return core.Fail(core.PathAmbiguous, nil)
			}
			return core.Fail(core.NotDirectory, nil)
		}
		present, err := marker(prefix)
		if err != nil {
			return err
		}
		if !present && sub == file {
			return core.Fail(core.NotDirectory, nil)
		}
		sub = parent
	}
	prefix := file + "/"
	regular := entries.Get([]byte(file)) != nil
	if hasPrefix(prefix) {
		if regular {
			return core.Fail(core.PathAmbiguous, nil)
		}
		if _, err := marker(prefix); err != nil {
			return err
		}
		if !v.collection {
			return core.Fail(core.NotFile, nil)
		}
		return core.Fail(core.AlreadyExists, nil)
	}
	if v.collection && regular {
		return core.Fail(core.AlreadyExists, nil)
	}
	return nil
}

func fileAt(tx *bolt.Tx, key string) (fileRecord, error) {
	return fileGeneration(tx, tx.Bucket(entriesKey).Get([]byte(key)))
}

func fileGeneration(tx *bolt.Tx, raw []byte) (f fileRecord, err error) {
	if raw == nil {
		return f, core.Fail(core.NotFound, nil)
	}
	if err = decode(tx.Bucket(filesKey).Get(raw), &f); err == nil && f.ID != string(raw) {
		err = core.Fail(core.InvalidUpstreamResponse, errors.New("object generation mismatch"))
	}
	return f, err
}

func markUnreferenced(tx *bolt.Tx, generation string) error {
	if err := tx.Bucket(refsKey).Delete([]byte(generation)); err != nil {
		return err
	}
	return tx.Bucket(garbageKey).Put([]byte(generation), []byte{1})
}

func (d *Driver) Stat(ctx context.Context, address core.NativeAddress, selections ...core.ReadSelection) (meta core.Metadata, err error) {
	key, err := objectKey(address)
	if err != nil {
		return meta, err
	}
	if len(selections) > 1 {
		return meta, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return meta, err
	}
	defer o.finish()
	err = d.db.View(func(tx *bolt.Tx) error {
		f, err := fileAt(tx, key)
		if err != nil {
			return err
		}
		meta = metadata(key, f)
		if len(selections) != 0 {
			if err := selections[0].Check(meta.Evidence); err != nil {
				return err
			}
		}
		return o.ctx.Err()
	})
	return
}

func (d *Driver) RemoveWithDisposition(ctx context.Context, address core.NativeAddress, options core.RemoveOptions) (core.Change, error) {
	if options.Disposition != core.RemovePermanent {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.UnsupportedOperation, nil)
	}
	options.Disposition = ""
	return d.Remove(ctx, address, options)
}

func (d *Driver) Remove(ctx context.Context, address core.NativeAddress, policies ...core.RemoveOptions) (core.Change, error) {
	key, err := objectKey(address)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	var policy core.RemoveOptions
	if len(policies) > 1 {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.InvalidRequest, nil)
	}
	if len(policies) == 1 {
		policy = policies[0]
	}
	if policy.Disposition != "" || (policy.Target != "" && policy.Target != core.RemoveNonDirectory) {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.UnsupportedOperation, nil)
	}
	if err := policy.When.ForDomain("pool-generation"); err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	view, err := constrainKey(key, policy.KeyConstraint)
	if err != nil || view.collection {
		if err == nil {
			err = core.Fail(core.NotFile, nil)
		}
		return core.Change{Effect: core.Unchanged}, err
	}
	o, err := d.begin(ctx)
	if err != nil {
		return core.Change{Effect: core.Unchanged}, err
	}
	defer o.finish()
	before := core.TargetUnknown
	change, err := d.publish(o.ctx, key, nil, func(tx *bolt.Tx) error {
		if err := view.check(tx, key); err != nil {
			return err
		}
		f, err := fileAt(tx, key)
		if core.CodeOf(err) == core.NotFound {
			before = core.TargetMissing
			if conditionErr := policy.When.Check(core.Evidence{}, false); conditionErr != nil {
				return conditionErr
			}
		}
		if err != nil {
			return err
		}
		before = core.TargetPresent
		return policy.When.Check(metadata(key, f).Evidence, true)
	})
	change.Before = before
	return change, err
}

type keyIterator struct {
	mu                       sync.Mutex
	d                        *Driver
	prefix, after, delimiter string
	closed, ended            bool
}

func (d *Driver) Enumerate(ctx context.Context, q core.NativeQuery) (core.Iterator, error) {
	prefix, after, delimiter := q.Address().Value(), q.StartAfter(), q.Delimiter()
	if q.Address().Namespace() != core.KeyNamespace {
		return nil, core.Fail(core.UnsupportedOperation, nil)
	}
	if !utf8.ValidString(prefix) || !utf8.ValidString(after) || !utf8.ValidString(delimiter) {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	o, err := d.begin(ctx)
	if err != nil {
		return nil, err
	}
	o.finish()
	return &keyIterator{d: d, prefix: prefix, after: after, delimiter: delimiter}, nil
}

func (i *keyIterator) Next(ctx context.Context, limit int) ([]core.Metadata, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return nil, io.ErrClosedPipe
	}
	if i.ended {
		return nil, io.EOF
	}
	if limit < 1 {
		return nil, core.Fail(core.InvalidRequest, nil)
	}
	o, err := i.d.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer o.finish()
	var items []core.Metadata
	err = i.d.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(entriesKey).Cursor()
		k, v := c.Seek([]byte(max(i.prefix, i.after)))
		for k != nil && strings.HasPrefix(string(k), i.prefix) && len(items) < limit {
			if err := o.ctx.Err(); err != nil {
				return err
			}
			key := string(k)
			if n := strings.Index(key[len(i.prefix):], i.delimiter); i.delimiter != "" && n >= 0 {
				group := key[:len(i.prefix)+n+len(i.delimiter)]
				if group > i.after {
					meta := core.Metadata{Name: group, Kind: core.PrefixGroup, GroupMarker: core.GroupMarkerClear}
					if key == group {
						marker, err := fileGeneration(tx, v)
						if err != nil {
							return err
						}
						if marker.Length != 0 {
							meta.GroupMarker = core.GroupMarkerNonempty
						}
						meta.ModifiedAt = metadata(key, marker).ModifiedAt
					}
					items = append(items, meta)
				}
				// Skip the entire group. A valid UTF-8 delimiter cannot end in 0xff.
				next := []byte(group)
				next[len(next)-1]++
				k, v = c.Seek(next)
				continue
			}
			if key > i.after {
				f, err := fileGeneration(tx, v)
				if err != nil {
					return err
				}
				items = append(items, metadata(key, f))
			}
			k, v = c.Next()
		}
		i.ended = k == nil || !strings.HasPrefix(string(k), i.prefix)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(items) != 0 {
		i.after = items[len(items)-1].Name
	}
	if i.ended {
		err = io.EOF
	}
	return items, err
}

func (i *keyIterator) Close() error {
	i.mu.Lock()
	i.closed = true
	i.mu.Unlock()
	return nil
}

var _ core.NamespaceSupport = (*Driver)(nil)
var _ core.Remover = (*Driver)(nil)
var _ core.DispositionRemover = (*Driver)(nil)
