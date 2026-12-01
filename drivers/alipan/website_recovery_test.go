package alipan

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/drivers/internal/upload"
)

func TestWebsiteStagingRecovery(t *testing.T) {
	ctx := t.Context()
	dir, err := os.MkdirTemp(t.TempDir(), "journal-")
	if err != nil {
		t.Fatal(err)
	}
	const scope = "owner\x00drive"
	size := int64(0)
	var mu sync.Mutex
	held := make(map[string]bool)
	lock := func(ctx context.Context, name string, _ bool) (func() error, error) {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if held[name] {
			return nil, nil
		}
		held[name] = true
		return func() error {
			mu.Lock()
			defer mu.Unlock()
			delete(held, name)
			return nil
		}, nil
	}
	opts := WebsiteWriteOptions{
		StagingRootID: "stage", PartSize: 4, MaxBufferedBytes: 4,
		Recovery: &WebsiteRecoveryOptions{Directory: dir, Lock: lock},
	}
	files := make(map[string]nativeFile)
	var cancelMove context.CancelFunc
	var trashed []string
	site := Website{
		Call: func(callCtx context.Context, _ string, raw json.RawMessage) (json.RawMessage, error) {
			var request struct {
				Operation string
				Data      map[string]any
			}
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			in := request.Data
			var value any
			switch request.Operation {
			case "page":
				value = map[string]any{"items": []any{}}
			case "file":
				id := in["file_id"].(string)
				if id == "stage" {
					value = nativeFile{ID: "stage", Drive: "drive", Parent: "root", Name: "private", Type: "folder"}
				} else if f, ok := files[id]; ok {
					value = f
				} else {
					return json.RawMessage(`{"status":404}`), nil
				}
			case "create":
				name := in["name"].(string)
				files["interrupted"] = nativeFile{ID: "interrupted", Drive: "drive", Parent: "stage", Name: name, Type: "file", Size: &size}
				value = map[string]any{"file_id": "interrupted", "drive_id": "drive", "parent_file_id": "stage", "name": name, "available": true}
			case "move":
				journalFiles, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				var publishing bool
				for _, entry := range journalFiles {
					content, err := os.ReadFile(filepath.Join(dir, entry.Name()))
					if err != nil {
						t.Fatal(err)
					}
					publishing = publishing || bytes.Contains(content, []byte(`"publishing"`))
				}
				if !publishing {
					t.Fatal("MOVE was sent before the publishing record reached disk")
				}
				cancelMove()
				return nil, callCtx.Err()
			case "trash":
				id := in["file_id"].(string)
				trashed = append(trashed, id)
				delete(files, id)
				value = map[string]string{"file_id": id, "drive_id": "drive"}
			default:
				t.Fatalf("unexpected request %q", request.Operation)
			}
			return json.Marshal(map[string]any{"value": value})
		},
		Release: func() error { return nil },
	}
	account := WebsiteAccount{ID: "owner", ResourceDrive: "drive", website: site}
	open := func() *websiteWriter {
		t.Helper()
		d, err := account.OpenWritable(ctx, "root", opts, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return d.(*websiteWriter)
	}
	w := open()
	moveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelMove = cancel
	policy := core.PublicationOptions{When: core.IfAbsent()}
	change, err := w.Publish(moveCtx, core.NativePath("/published"), strings.NewReader(""), &size, policy)
	if change.Effect != core.Unknown || !errors.Is(err, context.Canceled) || len(trashed) != 0 {
		t.Fatalf("canceled MOVE = %+v, %v, trash = %v", change, err, trashed)
	}

	seed := func(id, parent string, phase upload.StagePhase) *upload.StageAttempt {
		t.Helper()
		name := "mweave-" + id
		files[id] = nativeFile{ID: id, Drive: "drive", Parent: parent, Name: name, Type: "file", Size: &size}
		record := upload.StageRecord{
			Scope: scope, Name: name, Parent: "stage", TargetParent: "root", TargetName: "destination",
			Size: &size, Phase: upload.StagePreparing,
		}
		attempt, err := w.journal.Begin(ctx, record)
		if err != nil {
			t.Fatal(err)
		}
		record.ObjectID, record.Phase = id, phase
		if err := attempt.Save(record); err != nil {
			t.Fatal(err)
		}
		return attempt
	}
	for _, record := range []struct {
		id, parent string
		phase      upload.StagePhase
	}{
		{"abandoned", "stage", upload.StageReady},
		{"partial", "stage", upload.StagePreparing},
		{"moved-by-user", "root", upload.StageReady},
	} {
		if err := seed(record.id, record.parent, record.phase).Close(); err != nil {
			t.Fatal(err)
		}
	}
	active := seed("active", "stage", upload.StageReady)
	defer active.Close()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	defer w.Close()

	recover := func() map[string]bool {
		t.Helper()
		visited := make(map[string]bool)
		_, err := w.journal.Recover(ctx, 0, 16, func(ctx context.Context, record upload.StageRecord) (bool, error) {
			visited[record.ObjectID] = true
			return w.reconcileStage(ctx, record)
		})
		if err != nil {
			t.Fatal(err)
		}
		return visited
	}
	if visited := recover(); !visited["interrupted"] || visited["active"] ||
		len(trashed) != 1 || trashed[0] != "abandoned" || len(files) != 4 {
		t.Fatalf("recovery touched unowned or unresolved state: visited=%v, trash=%v, files=%d", visited, trashed, len(files))
	}
	f := files["interrupted"]
	f.Parent, f.Name = "root", "published"
	files[f.ID] = f
	if visited := recover(); !visited["interrupted"] || len(trashed) != 1 {
		t.Fatalf("late publication was not reconciled: visited=%v, trash=%v", visited, trashed)
	}
	if visited := recover(); visited["interrupted"] || files[f.ID].Name != "published" {
		t.Fatalf("confirmed publication was not retained: visited=%v, file=%+v", visited, files[f.ID])
	}
}
