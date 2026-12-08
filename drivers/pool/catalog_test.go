package pool

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/local"
	bolt "go.etcd.io/bbolt"
)

type catalogFailure struct {
	*memberFixture
	block bool
}

type keyMemberFixture struct{ core.Driver }

func (m keyMemberFixture) SupportsNamespace(ns core.Namespace) bool { return ns == core.KeyNamespace }

func fixtureKeyPath(key core.NativeAddress) core.NativeAddress {
	if key.Namespace() != core.KeyNamespace || strings.Contains(key.Value(), "/") {
		panic("expected private key relative to member root")
	}
	return core.NativePath("/" + key.Value())
}

func (m keyMemberFixture) Open(ctx context.Context, key core.NativeAddress, opts core.OpenOptions) (core.Opened, error) {
	return m.Driver.Open(ctx, fixtureKeyPath(key), opts)
}

func (m keyMemberFixture) Create(ctx context.Context, key core.NativeAddress, in io.Reader, size *int64) (core.Change, error) {
	return m.Driver.(core.FileCreator).Create(ctx, fixtureKeyPath(key), in, size)
}

func (m keyMemberFixture) RemoveWithDisposition(ctx context.Context, key core.NativeAddress, opts core.RemoveOptions) (core.Change, error) {
	return m.Driver.(core.DispositionRemover).RemoveWithDisposition(ctx, fixtureKeyPath(key), opts)
}

func (f *catalogFailure) Create(ctx context.Context, address core.NativeAddress, body io.Reader, length *int64) (core.Change, error) {
	if f.block && catalogFixturePath(address.Value()) {
		return core.Change{Effect: core.Unchanged}, core.Fail(core.UpstreamTimeout, nil)
	}
	return f.memberFixture.Create(ctx, address, body, length)
}

func TestCatalogPartialCommitAndReplay(t *testing.T) {
	ctx := context.Background()
	opts, members, roots := rig(t, 3)
	key := core.NativeKey("sample")
	replacement := strings.Repeat("0123456789abcdef", 9) + "end"
	secondary := &catalogFailure{memberFixture: members[2]}
	opts.Members[2].Driver, opts.Members[2].Namespace = keyMemberFixture{secondary}, core.KeyNamespace
	d, err := New(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	// Seed the old layout with a fully padded stripe and no stored width.
	legacy := fileRecord{ID: "legacy", Length: 3, Stripes: 1, ModifiedAt: time.Now().UTC()}
	if err := d.update(func(tx *bolt.Tx) error {
		b, err := tx.Bucket(uploadsKey).CreateBucket([]byte(legacy.ID))
		if err != nil {
			return err
		}
		return b.Put(headerKey, encode(uploadRecord{}))
	}); err != nil {
		t.Fatal(err)
	}
	shards := d.buffers(opts.ShardBytes)
	copy(shards[0], "old")
	if err := d.codec.Encode(shards); err != nil {
		t.Fatal(err)
	}
	if err := d.writeStripe(ctx, legacy.ID, 0, 3, shards, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.publish(ctx, key.Value(), &legacy, func(*bolt.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	secondary.block = true
	change, err := d.Publish(ctx, key, strings.NewReader(replacement), nil, core.PublicationOptions{})
	if change.Effect != core.Unknown || !errors.Is(err, ErrUncertain) {
		t.Fatal(change, err)
	}
	if _, err := d.Create(ctx, core.NativeKey("other"), strings.NewReader("blocked"), nil); !errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	bodyIs := func(t *testing.T, d *Driver, want string) time.Time {
		t.Helper()
		opened, err := d.Open(ctx, key, core.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(opened.Body)
		if err := errors.Join(err, opened.Body.Close()); err != nil || string(data) != want || opened.Metadata.ModifiedAt == nil {
			t.Fatal(string(data), err)
		}
		return *opened.Metadata.ModifiedAt
	}
	bodyIs(t, d, "old")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	reopen := func(t *testing.T, path string, offline int) *Driver {
		t.Helper()
		next := opts
		next.MetadataPath = path
		next.Members = append([]Member(nil), opts.Members...)
		for i, root := range roots {
			next.Members[i].Driver = nil
			if i != offline {
				native, err := local.New(root)
				if err != nil {
					t.Fatal(err)
				}
				next.Members[i].Driver = native
				if i == 2 {
					next.Members[i].Driver = keyMemberFixture{native}
				}
			}
		}
		opened, err := OpenExisting(context.Background(), next)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opened.Close() })
		return opened
	}
	// The primary prepare alone cannot replace the last acknowledged generation.
	cold := reopen(t, filepath.Join(t.TempDir(), "restored.db"), 2)
	bodyIs(t, cold, "old")
	if err := cold.Close(); err != nil {
		t.Fatal(err)
	}
	warm := reopen(t, opts.MetadataPath, -1)
	stamp := bodyIs(t, warm, replacement)
	collectAll(t, warm)
	if err := warm.Close(); err != nil {
		t.Fatal(err)
	}
	for i, role := range []string{"data-only tree domain", "primary tree catalog domain", "secondary key catalog domain"} {
		t.Run(role+" offline", func(t *testing.T) {
			cold := reopen(t, filepath.Join(t.TempDir(), "restored.db"), i)
			if coldStamp := bodyIs(t, cold, replacement); !coldStamp.Equal(stamp) {
				t.Fatal("catalog changed publication time during recovery", coldStamp, stamp)
			}
			start, end := int64(143), int64(146)
			opened, err := cold.Open(ctx, key, core.OpenOptions{Range: &core.Range{Start: start, End: end}})
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(opened.Body)
			if err = errors.Join(err, opened.Body.Close()); err != nil || string(data) != replacement[start:end+1] {
				t.Fatal(data, err)
			}
			if change, err := cold.Create(ctx, core.NativeKey("other"), strings.NewReader("blocked"), nil); change.Effect != core.Unchanged || !errors.Is(err, ErrUncertain) {
				t.Fatal("cold index admitted a write", change, err)
			}
		})
	}
	for i := range opts.Members {
		opts.Members[i].Driver = nil
	}
	opts.Members[2].Namespace = core.TreeNamespace
	if _, err := OpenExisting(ctx, opts); core.CodeOf(err) != core.InvalidRequest {
		t.Fatal("changing an existing member namespace", err)
	}
}

func TestLegacyIndexUpgradeRequiresCatalog(t *testing.T) {
	opts, _, roots := rig(t, 3)
	d, err := New(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	legacy := d.layout
	legacy.Version = fullWidthFormat
	err = d.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(configKey).Put(headerKey, encode(legacy)) })
	if err = errors.Join(err, d.Close()); err != nil {
		t.Fatal(err)
	}
	wrong := opts
	wrong.CatalogID = "different"
	if got, err := OpenExisting(t.Context(), wrong); core.CodeOf(err) != core.InvalidRequest {
		if got != nil {
			_ = got.Close()
		}
		t.Fatal("wrong catalog accepted", err)
	}
	db, err := bolt.Open(opts.MetadataPath, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var stored layout
	err = db.View(func(tx *bolt.Tx) error { return decode(tx.Bucket(configKey).Get(headerKey), &stored) })
	if err = errors.Join(err, db.Close()); err != nil || stored.Version != fullWidthFormat {
		t.Fatal("rejected open changed the index format", stored.Version, err)
	}
	for i, root := range roots {
		native, err := local.New(root)
		if err != nil {
			t.Fatal(err)
		}
		opts.Members[i].Driver = native
	}
	reopened, err := OpenExisting(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if err = reopened.Close(); err != nil || reopened.layout.Version != poolFormat {
		t.Fatal("accepted open did not upgrade the index", reopened.layout.Version, err)
	}
}
