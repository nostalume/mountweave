package upload

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	core "github.com/nostalume/mountweave"
)

func TestStageJournalRecovery(t *testing.T) {
	dir, err := os.MkdirTemp(t.TempDir(), "journal-")
	if err != nil {
		t.Fatal(err)
	}
	held := make(map[string]bool)
	lock := func(ctx context.Context, name string, wait bool) (func() error, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if held[name] {
			if wait {
				t.Fatal("unexpected attempt to block on the same lock")
			}
			return nil, nil
		}
		held[name] = true
		return func() error {
			delete(held, name)
			return nil
		}, nil
	}
	journal, err := OpenStageJournal(dir, lock)
	if err != nil {
		t.Fatal(err)
	}
	size := int64(42)
	record := StageRecord{
		Scope: "account/drive", Name: "mweave-test", Parent: "staging",
		TargetParent: "destination", TargetName: "sample.txt", Size: &size, Phase: StagePreparing,
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := journal.Begin(ctx, record); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled attempt: %v", err)
	}
	attempt, err := journal.Begin(t.Context(), record)
	if err != nil {
		t.Fatal(err)
	}
	defer attempt.Close()
	record.ObjectID, record.Phase = "object-id", StageReady
	if err := attempt.Save(record); err != nil {
		t.Fatal(err)
	}
	noReconcile := func(context.Context, StageRecord) (bool, error) {
		t.Fatal("attempt was not eligible for reconciliation")
		return false, nil
	}
	if pending, err := journal.Recover(t.Context(), 0, 2, noReconcile); err != nil || pending != 0 {
		t.Fatalf("active attempt: pending=%d, error=%v", pending, err)
	}

	record.Phase = StagePublishing
	if err := attempt.Save(record); err != nil {
		t.Fatal(err)
	}
	record.Phase = StageReady
	if core.CodeOf(attempt.Save(record)) != core.InvalidRequest {
		t.Fatal("an in-flight publication regressed to a reclaimable phase")
	}
	if err := attempt.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = OpenStageJournal(dir, lock)
	if err != nil {
		t.Fatal(err)
	}
	if pending, err := journal.Recover(t.Context(), time.Hour, 2, noReconcile); err != nil || pending != 0 {
		t.Fatalf("young attempt: pending=%d, error=%v", pending, err)
	}
	settled := false
	reconcile := func(_ context.Context, r StageRecord) (bool, error) {
		if r.Phase != StagePublishing || r.ObjectID != record.ObjectID ||
			r.Scope != record.Scope || r.TargetParent != record.TargetParent ||
			r.Size == nil || *r.Size != size {
			t.Fatalf("lost durable publication facts: %+v", r)
		}
		return settled, nil
	}
	if pending, err := journal.Recover(t.Context(), 0, 2, reconcile); err != nil || pending != 1 {
		t.Fatalf("unresolved publication: pending=%d, error=%v", pending, err)
	}
	settled = true
	if pending, err := journal.Recover(t.Context(), 0, 2, reconcile); err != nil || pending != 0 {
		t.Fatalf("settled publication: pending=%d, error=%v", pending, err)
	}
	if pending, err := journal.Recover(t.Context(), 0, 2, noReconcile); err != nil || pending != 0 {
		t.Fatalf("completed attempt still registered: pending=%d, error=%v", pending, err)
	}

	record.Name, record.ObjectID, record.Phase = "mweave-interrupted", "", StagePreparing
	attempt, err = journal.Begin(t.Context(), record)
	if err != nil {
		t.Fatal(err)
	}
	if err := attempt.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, stagePrefix+record.Name+stageSuffix), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString("{\"phase\":\"publ")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	if pending, err := journal.Recover(t.Context(), 0, 2, noReconcile); err == nil || pending != 1 {
		t.Fatalf("interrupted write-ahead record: pending=%d, error=%v", pending, err)
	}

	dir, err = os.MkdirTemp(t.TempDir(), "journal-")
	if err != nil {
		t.Fatal(err)
	}
	journal, err = OpenStageJournal(dir, lock)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"first", "second"} {
		record.Name = name
		attempt, err := journal.Begin(t.Context(), record)
		if err != nil {
			t.Fatal(err)
		}
		if err := attempt.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var first string
	if _, err := journal.Recover(t.Context(), 0, 1, func(_ context.Context, r StageRecord) (bool, error) {
		first = r.Name
		return false, nil
	}); err != nil || first == "" {
		t.Fatalf("first bounded scan did not find an attempt: %v", err)
	}
	journal, err = OpenStageJournal(dir, lock)
	if err != nil {
		t.Fatal(err)
	}
	var second string
	if _, err := journal.Recover(t.Context(), 0, 1, func(_ context.Context, r StageRecord) (bool, error) {
		second = r.Name
		return false, nil
	}); err != nil || second == "" || second == first {
		t.Fatalf("bounded scan did not advance past the retained head: %q, %q, %v", first, second, err)
	}
}
