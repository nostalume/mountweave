package alipan_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	core "github.com/nostalume/mountweave"
	driver "github.com/nostalume/mountweave/drivers/alipan"
	"github.com/nostalume/mountweave/drivers/alipan/credential"
	"github.com/nostalume/mountweave/drivers/local"
)

type idEntry struct {
	id, parent, name, kind string
	size                   int64
	parts                  map[int][]byte
	data                   []byte
}

func (e *idEntry) metadata() map[string]any {
	return map[string]any{"drive_id": "drive", "file_id": e.id, "parent_file_id": e.parent, "name": e.name, "type": e.kind, "size": e.size}
}

type idProtocol struct {
	mu           sync.Mutex
	entries      map[string]*idEntry
	next         int
	calls        map[string]int
	lostComplete bool
	rejectPart   bool
	failPart     bool
	rejectedBody io.Reader
	afterCreate  func()
	asyncDelete  bool
	deleteID     string
	deletePolls  int
	cancelQuery  func()
	raceRelocate bool
}

func newIDProtocol() *idProtocol {
	return &idProtocol{entries: make(map[string]*idEntry), calls: make(map[string]int)}
}
func (s *idProtocol) roundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == "upload.example.test" {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			return nil, errors.New("bearer/cookie leaked to native upload")
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		if len(parts) != 2 {
			return nil, errors.New("invalid upload identity")
		}
		s.mu.Lock()
		if s.failPart {
			s.failPart = false
			s.mu.Unlock()
			return nil, errors.New("upload connection failed")
		}
		if s.rejectPart {
			s.rejectPart, s.rejectedBody = false, r.Body
			s.mu.Unlock()
			return response(r, 403, ""), nil
		}
		s.mu.Unlock()
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.calls["part"]++
		e := s.entries[parts[0]]
		n, _ := strconv.Atoi(parts[1])
		e.parts[n] = data
		return response(r, 200, ""), nil
	}
	if r.URL.Host == "download.example.test" {
		s.mu.Lock()
		data := bytes.Clone(s.entries[strings.TrimPrefix(r.URL.Path, "/")].data)
		s.mu.Unlock()
		if r.Header.Get("Authorization") != "" {
			return nil, errors.New("bearer leaked to download")
		}
		if r.Header.Get("Range") != "" {
			var start, end int
			fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			out := response(r, 206, string(data[start:end+1]))
			out.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			return out, nil
		}
		return response(r, 200, string(data)), nil
	}
	if r.URL.Host != "openapi.alipan.com" || r.Header.Get("Authorization") != "Bearer provider-secret" {
		return nil, errors.New("wrong API authority")
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[r.URL.Path]++
	text := func(key string) string { v, _ := body[key].(string); return v }
	var drop func(string)
	drop = func(id string) {
		for child, entry := range s.entries {
			if entry.parent == id {
				drop(child)
			}
		}
		delete(s.entries, id)
	}
	switch r.URL.Path {
	case "/adrive/v1.0/openFile/list":
		items := []any{}
		for _, e := range s.entries {
			if e.parent == text("parent_file_id") {
				items = append(items, e.metadata())
			}
		}
		return jsonResponse(r, map[string]any{"items": items}), nil
	case "/adrive/v1.0/openFile/create":
		if text("check_name_mode") != "refuse" {
			return nil, errors.New("new-file exclusion lost")
		}
		for _, e := range s.entries {
			if e.parent == text("parent_file_id") && e.name == text("name") {
				return jsonResponse(r, map[string]any{"exist": true, "drive_id": "drive", "file_id": e.id, "parent_file_id": e.parent, "file_name": e.name}), nil
			}
		}
		s.next++
		id := fmt.Sprint("id", s.next)
		n, _ := body["size"].(float64)
		e := &idEntry{id: id, parent: text("parent_file_id"), name: text("name"), kind: text("type"), size: int64(n), parts: make(map[int][]byte)}
		s.entries[id] = e
		if s.afterCreate != nil {
			s.afterCreate()
			s.afterCreate = nil
		}
		var urls []map[string]any
		if raw, ok := body["part_info_list"].([]any); ok {
			for _, p := range raw {
				number := int(p.(map[string]any)["part_number"].(float64))
				urls = append(urls, map[string]any{"part_number": number, "upload_url": fmt.Sprintf("https://upload.example.test/%s/%d?private=signature", id, number)})
			}
		}
		return jsonResponse(r, map[string]any{"drive_id": "drive", "file_id": id, "parent_file_id": e.parent, "file_name": e.name, "upload_id": "u-" + id, "part_info_list": urls}), nil
	case "/adrive/v1.0/openFile/complete":
		e := s.entries[text("file_id")]
		if text("upload_id") != "u-"+e.id {
			return nil, errors.New("wrong upload")
		}
		for i := 1; i <= len(e.parts); i++ {
			e.data = append(e.data, e.parts[i]...)
		}
		if int64(len(e.data)) != e.size {
			return nil, errors.New("native size mismatch")
		}
		if s.lostComplete {
			return nil, errors.New("completion acknowledgement lost")
		}
		return jsonResponse(r, e.metadata()), nil
	case "/adrive/v1.0/openFile/getDownloadUrl":
		return jsonResponse(r, map[string]any{"url": "https://download.example.test/" + text("file_id"), "method": "GET"}), nil
	case "/adrive/v1.0/openFile/update", "/adrive/v1.0/openFile/move":
		e := s.entries[text("file_id")]
		if text("check_name_mode") != "refuse" {
			return nil, errors.New("relocation lost exclusion")
		}
		parent, name := e.parent, text("name")
		moving := strings.HasSuffix(r.URL.Path, "/move")
		if moving {
			parent, name = text("to_parent_file_id"), e.name
		}
		if s.raceRelocate {
			s.raceRelocate = false
			s.next++
			id := fmt.Sprintf("peer-%d", s.next)
			s.entries[id] = &idEntry{id: id, parent: parent, name: name, kind: "file", size: 4, data: []byte("peer")}
		}
		for _, peer := range s.entries {
			if peer.id != e.id && peer.parent == parent && peer.name == name {
				if moving {
					return jsonResponse(r, map[string]any{"drive_id": "drive", "file_id": e.id, "exist": true}), nil
				}
				return response(r, 409, `{ "code": "conflict" }`), nil
			}
		}
		e.parent, e.name = parent, name
		if moving {
			return jsonResponse(r, map[string]any{"drive_id": "drive", "file_id": e.id, "exist": false}), nil
		}
		return jsonResponse(r, e.metadata()), nil
	case "/adrive/v1.0/openFile/delete", "/adrive/v1.0/openFile/recyclebin/trash":
		e := s.entries[text("file_id")]
		if e == nil || text("drive_id") != "drive" || (strings.HasSuffix(r.URL.Path, "/trash") && e.kind != "file") {
			return nil, errors.New("wrong deletion target")
		}
		if s.asyncDelete {
			s.deleteID, s.deletePolls = e.id, 0
			return jsonResponse(r, map[string]any{"drive_id": "drive", "file_id": e.id, "async_task_id": "delete-task"}), nil
		}
		drop(e.id)
		return jsonResponse(r, map[string]any{"drive_id": "drive", "file_id": e.id}), nil
	case "/adrive/v1.0/openFile/async_task/get":
		if text("async_task_id") != "delete-task" {
			return nil, errors.New("wrong deletion task")
		}
		s.deletePolls++
		state := "Running"
		if s.deletePolls > 1 {
			drop(s.deleteID)
			state = "Succeed"
		}
		if s.cancelQuery != nil {
			s.cancelQuery()
			s.cancelQuery = nil
		}
		return jsonResponse(r, map[string]any{"async_task_id": "delete-task", "state": state}), nil
	}
	return nil, fmt.Errorf("unexpected API %s", r.URL.Path)
}

type moveOnRead struct {
	io.Reader
	once   sync.Once
	move   func()
	closed bool
}

func (r *moveOnRead) Read(p []byte) (int, error) { r.once.Do(r.move); return r.Reader.Read(p) }
func (r *moveOnRead) Close() error               { r.closed = true; return nil }

type brokenEOF struct {
	io.Reader
	fault error
}

func (r brokenEOF) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		return n, r.fault
	}
	return n, err
}
func readIDFile(t *testing.T, c *core.Core, p string, wanted *core.Range) []byte {
	t.Helper()
	o, err := c.Open(context.Background(), "writer", core.Path(p), core.OpenOptions{Range: wanted})
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(o.Body)
	err = errors.Join(err, o.Body.Close())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestIDMutationAndBoundedUploadWorkflow(t *testing.T) {
	ctx := context.Background()
	localRoot := t.TempDir()
	server := newIDProtocol()
	_, c := prepared(t, server.roundTrip, func(o *driver.Options) {
		o.PartSize = 3
		o.MaxBufferedBytes = 6
		o.PartConcurrency = 2
		o.DeletionPollInterval = time.Microsecond
	})
	if _, err := c.Mkdir(ctx, "writer", core.Path("/cloud/dir")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mkdir(ctx, "writer", core.Path("/cloud/dir")); core.CodeOf(err) != core.AlreadyExists {
		t.Fatal(err)
	}
	input := &moveOnRead{Reader: strings.NewReader("abcdefg"), move: func() {
		if _, err := c.Move(ctx, "writer", core.Path("/cloud/dir"), core.Path("/cloud/renamed")); err != nil {
			t.Error(err)
		}
	}}
	n := int64(7)
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/dir/file"), input, &n); err != nil || change.Effect != core.Applied || input.closed {
		t.Fatal(change, err)
	}
	if got := readIDFile(t, c, "/cloud/renamed/file", &core.Range{Start: 2, End: 5}); string(got) != "cdef" {
		t.Fatal(string(got))
	}
	untouched := strings.NewReader("abcdefg")
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/file"), untouched, &n, core.WriteOptions{Policy: core.Publish()}); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged || untouched.Len() != 7 {
		t.Fatal(change, err)
	}
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/unknown"), untouched, nil); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged || untouched.Len() != 7 {
		t.Fatal(change, err)
	}
	native, err := local.New(localRoot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Install("/local", native); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Copy(ctx, "writer", core.Path("/cloud/renamed/file"), core.Path("/local/copied")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Copy(ctx, "writer", core.Path("/local/copied"), core.Path("/cloud/renamed/copied")); err != nil {
		t.Fatal(err)
	}
	rows, err := c.CopyTree(ctx, "writer", core.Path("/cloud/renamed"), core.Path("/local/tree"), core.TreeCopyOptions{MaxEntries: 10, MaxPlanBytes: 1024})
	if err != nil || len(rows.Items) != 3 {
		t.Fatal(rows, err)
	}
	if _, err := c.Move(ctx, "writer", core.Path("/cloud/renamed/file"), core.Path("/cloud/renamed/new-name")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mkdir(ctx, "writer", core.Path("/cloud/other")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Move(ctx, "writer", core.Path("/cloud/renamed/new-name"), core.Path("/cloud/other/new-name")); err != nil {
		t.Fatal(err)
	}
	if result, err := c.Move(ctx, "writer", core.Path("/cloud/other/new-name"), core.Path("/cloud/renamed/another-name")); core.CodeOf(err) != core.UnsupportedOperation || result.Source.Effect != core.Unchanged {
		t.Fatal(result, err)
	}
	for _, target := range []string{"/cloud/other/raced", "/cloud/renamed/new-name"} {
		server.raceRelocate = true
		result, err := c.Move(ctx, "writer", core.Path("/cloud/other/new-name"), core.Path(target))
		if err == nil || result.Source.Effect != core.Unchanged || result.Target.Effect != core.Unchanged || server.raceRelocate || string(readIDFile(t, c, target, nil)) != "peer" {
			t.Fatal("commit conflict replaced a peer", result, err)
		}
	}
	if _, err := c.Copy(ctx, "writer", core.Path("/local/copied"), core.Path("/cloud/renamed/another-name")); err != nil {
		t.Fatal(err)
	}
	mutations := server.calls["/adrive/v1.0/openFile/delete"] + server.calls["/adrive/v1.0/openFile/update"] + server.calls["/adrive/v1.0/openFile/move"]
	for _, source := range []string{"/cloud/other/new-name", "/cloud/other"} {
		result, err := c.Move(ctx, "writer", core.Path(source), core.Path("/cloud/renamed/another-name"), core.MoveOptions{Existing: core.Replace})
		if core.CodeOf(err) != core.UnsupportedOperation || result.Source.Effect != core.Unchanged || result.Target.Effect != core.Unchanged || result.Removed != nil ||
			server.calls["/adrive/v1.0/openFile/delete"]+server.calls["/adrive/v1.0/openFile/update"]+server.calls["/adrive/v1.0/openFile/move"] != mutations {
			t.Fatal("unsupported replacement reached mutation", result, err)
		}
	}
	if string(readIDFile(t, c, "/cloud/other/new-name", nil)) != "abcdefg" || string(readIDFile(t, c, "/cloud/renamed/another-name", nil)) != "abcdefg" {
		t.Fatal("unsupported replacement changed source or target")
	}
	if change, err := c.Remove(ctx, "writer", core.Path("/cloud/other")); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged {
		t.Fatal(change, err)
	}
	fileToTrash := core.Path("/cloud/other/new-name")
	if change, err := c.Remove(ctx, "writer", fileToTrash, core.RemoveOptions{Target: core.RemoveNonDirectory, Disposition: core.RemovePermanent}); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged {
		t.Fatal(change, err)
	}
	trash := core.RemoveOptions{Target: core.RemoveNonDirectory, Disposition: core.RemoveTrash}
	if change, err := c.Remove(ctx, "writer", core.Path("/cloud/other"), trash); core.CodeOf(err) != core.UnsupportedOperation || change.Effect != core.Unchanged {
		t.Fatal(change, err)
	}
	server.asyncDelete = true
	if change, err := c.Remove(ctx, "writer", fileToTrash, trash); err != nil || change.Effect != core.Applied || server.deletePolls != 2 ||
		server.calls["/adrive/v1.0/openFile/recyclebin/trash"] != 1 || server.calls["/adrive/v1.0/openFile/delete"] != 0 {
		t.Fatal(change, err, server.deletePolls, server.calls)
	}
	server.asyncDelete = false
	fault := errors.New("failed input EOF")
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/partial"), brokenEOF{strings.NewReader("abcdefg"), fault}, &n); !errors.Is(err, fault) || change.Effect != core.Incomplete {
		t.Fatal(change, err)
	}
	if _, err := c.Stat(ctx, "writer", core.Path("/cloud/renamed/partial")); err != nil {
		t.Fatal("incomplete native object was hidden", err)
	}
	if _, err := c.Remove(ctx, "writer", core.Path("/cloud/renamed/partial")); err != nil {
		t.Fatal(err)
	}
	server.rejectPart = true
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/rejected"), strings.NewReader("abcdefg"), &n); err == nil || change.Effect != core.Incomplete {
		t.Fatal(change, err)
	}
	if n, _ := server.rejectedBody.Read(make([]byte, 1)); n != 0 {
		t.Fatal("late upload read retained a released payload buffer")
	}
	if _, err := c.Remove(ctx, "writer", core.Path("/cloud/renamed/rejected")); err != nil {
		t.Fatal(err)
	}
	server.failPart = true
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/connection-lost"), strings.NewReader("abcdefg"), &n); core.CodeOf(err) != core.UpstreamFailure || strings.Contains(err.Error(), "private=signature") || change.Effect != core.Incomplete {
		t.Fatal("private upload transport failure was not isolated", change, err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	server.afterCreate = cancel
	if change, err := c.Write(cancelCtx, "writer", core.Path("/cloud/renamed/cancelled"), strings.NewReader("abcdefg"), &n); !errors.Is(err, context.Canceled) || change.Effect != core.Incomplete {
		t.Fatal("creation acknowledgement is not upload completion", change, err)
	}
	if _, err := c.Remove(ctx, "writer", core.Path("/cloud/renamed/cancelled")); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	server.lostComplete = true
	before := server.calls["/adrive/v1.0/openFile/complete"]
	deletes := server.calls["/adrive/v1.0/openFile/delete"]
	server.mu.Unlock()
	if change, err := c.Write(ctx, "writer", core.Path("/cloud/renamed/lost"), strings.NewReader("abcdefg"), &n); err == nil || change.Effect != core.Unknown {
		t.Fatal(change, err)
	}
	server.mu.Lock()
	if server.calls["/adrive/v1.0/openFile/complete"] != before+1 || server.calls["/adrive/v1.0/openFile/delete"] != deletes {
		t.Error("uncertain completion replayed or path-compensated")
	}
	server.mu.Unlock()
	if got := readIDFile(t, c, "/cloud/renamed/lost", nil); string(got) != "abcdefg" {
		t.Fatal(string(got))
	}
	policy := core.DirectoryRemoveOptions{Scope: core.Subtree}
	limits := core.TreeOptions{MaxEntries: 10, MaxPlanBytes: 1024}
	if _, err := c.RemoveTree(ctx, "writer", core.Path("/cloud/renamed"), limits); core.CodeOf(err) != core.UnsupportedOperation {
		t.Fatal(err)
	}
	server.asyncDelete = true
	beforeDelete := server.calls["/adrive/v1.0/openFile/delete"]
	if rows, err := c.RemoveTree(ctx, "writer", core.Path("/cloud/renamed"), limits, policy); err != nil || len(rows.Items) != 1 || rows.Items[0].Change.Effect != core.Applied || server.deletePolls != 2 || server.calls["/adrive/v1.0/openFile/delete"] != beforeDelete+1 {
		t.Fatal(rows, err, server.deletePolls)
	}
	if _, err := c.Stat(ctx, "writer", core.Path("/cloud/renamed")); core.CodeOf(err) != core.NotFound {
		t.Fatal(err)
	}
	if _, err := c.Mkdir(ctx, "writer", core.Path("/cloud/cancel-tree")); err != nil {
		t.Fatal(err)
	}
	pollCtx, stop := context.WithCancel(ctx)
	defer stop()
	server.cancelQuery = stop
	if rows, err := c.RemoveTree(pollCtx, "writer", core.Path("/cloud/cancel-tree"), limits, policy); !errors.Is(err, context.Canceled) || len(rows.Items) != 1 || rows.Items[0].Change.Effect != core.Unknown {
		t.Fatal(rows, err)
	}
	if _, err := c.Stat(ctx, "writer", core.Path("/cloud/cancel-tree")); err != nil {
		t.Fatal("acceptance was mistaken for completion", err)
	}
	for _, tc := range []struct {
		name string
		want core.Effect
	}{{"confirmed", core.Applied}, {"wrong-id", core.Unknown}} {
		t.Run(tc.name+"-with-close-error", func(t *testing.T) {
			server := newIDProtocol()
			closeFault := errors.New("completion response close failed")
			_, storage := prepared(t, func(r *http.Request) (*http.Response, error) {
				reply, err := server.roundTrip(r)
				if err == nil && strings.HasSuffix(r.URL.Path, "/complete") {
					if tc.want == core.Unknown {
						metadata := file("wrong-id", "receipt")
						metadata["size"] = 3
						reply = jsonResponse(r, metadata)
					}
					reply.Body = &trackedBody{Reader: reply.Body, closeErr: closeFault, failOnce: true}
				}
				return reply, err
			}, func(o *driver.Options) { o.PartSize, o.MaxBufferedBytes = 3, 3 })
			size := int64(3)
			change, err := storage.Write(ctx, "writer", core.Path("/cloud/receipt"), strings.NewReader("abc"), &size)
			if change.Effect != tc.want || !errors.Is(err, closeFault) || (tc.want == core.Unknown && core.CodeOf(err) != core.InvalidUpstreamResponse) {
				t.Fatal("completion receipt or cleanup was lost", change, err)
			}
			if change, err := storage.Mkdir(ctx, "writer", core.Path("/cloud/blocked")); change.Effect != core.Unchanged || !errors.Is(err, closeFault) || server.calls["/adrive/v1.0/openFile/create"] != 1 {
				t.Fatal("pending cleanup did not fence new mutations", change, err)
			}
			if err := storage.Close(ctx); err != nil {
				t.Fatal("retirement did not retry the response close", err)
			}
		})
	}
}

func TestMutationAuthRejectionRefreshesWithoutReplay(t *testing.T) {
	ctx := context.Background()
	refreshes, creates := 0, 0
	source, err := credential.New(credential.Record{Token: credential.Token{Access: "old", Refresh: "refresh", ExpiresAt: time.Now().Add(time.Hour)}}, func(context.Context, string) (credential.Token, error) {
		refreshes++
		return credential.Token{Access: "new", Refresh: "next", ExpiresAt: time.Now().Add(time.Hour)}, nil
	}, func(context.Context, credential.Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	d, err := driver.New(driver.Options{DriveID: "drive", RootID: "root", Credentials: source, Client: &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/list") {
			return jsonResponse(r, map[string]any{"items": []any{}}), nil
		}
		creates++
		if r.Header.Get("Authorization") == "Bearer old" {
			return response(r, 401, `{"code":"AccessTokenExpired"}`), nil
		}
		return jsonResponse(r, map[string]any{"drive_id": "drive", "parent_file_id": "root", "file_id": "new-folder", "file_name": "dir"}), nil
	})}})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if change, err := d.Mkdir(ctx, core.NativePath("/dir")); core.CodeOf(err) != core.UpstreamAccessDenied || change.Effect != core.Unchanged || creates != 1 || refreshes != 1 {
		t.Fatal(change, err, creates, refreshes)
	}
	if change, err := d.Mkdir(ctx, core.NativePath("/dir")); err != nil || change.Effect != core.Applied || creates != 2 || refreshes != 1 {
		t.Fatal(change, err, creates, refreshes)
	}
}

func TestWebsiteFileChanges(t *testing.T) {
	ctx := context.Background()
	entries := map[string]*idEntry{
		"scope":  {id: "scope", parent: "root", name: "scope", kind: "folder"},
		"folder": {id: "folder", parent: "scope", name: "folder", kind: "folder"},
		"file":   {id: "file", parent: "scope", name: "old", kind: "file", size: 4},
		"peer":   {id: "peer", parent: "folder", name: "peer", kind: "file"},
	}
	var moves, trashes, absentReads, stagingCreates int
	web := driver.Website{
		Release: func() error { return nil },
		Call: func(_ context.Context, _ string, raw json.RawMessage) (json.RawMessage, error) {
			var request struct {
				Operation string         `json:"operation"`
				Data      map[string]any `json:"data"`
			}
			if err := json.Unmarshal(raw, &request); err != nil {
				t.Fatal(err)
			}
			in := request.Data
			var value any
			switch request.Operation {
			case "account":
				value = map[string]string{"user_id": "owner", "resource_drive_id": "drive"}
			case "file":
				entry := entries[in["file_id"].(string)]
				if entry == nil {
					absentReads++
					return json.RawMessage(`{"status":404}`), nil
				}
				value = entry.metadata()
			case "page":
				page := []any{}
				if in["parent_file_id"] == "root" && in["marker"] == "" && entries["staging"] != nil {
					value = map[string]any{"items": []any{entries["staging"].metadata()}, "next_marker": "visible"}
					break
				}
				for _, e := range entries {
					if e.parent == in["parent_file_id"] && e.id != "staging" {
						page = append(page, e.metadata())
					}
				}
				value = map[string]any{"items": page}
			case "create":
				if in["type"] == "folder" {
					if in["drive_id"] != "drive" || in["parent_file_id"] != "root" || in["check_name_mode"] != "refuse" {
						t.Fatalf("invalid staging folder request: %v", in)
					}
					stagingCreates++
					e := &idEntry{id: "staging", parent: "root", name: in["name"].(string), kind: "folder"}
					entries[e.id] = e
					value = e.metadata()
					break
				}
				e := &idEntry{id: "new-id", parent: "staging", name: in["name"].(string), kind: "file"}
				entries[e.id] = e
				out := e.metadata()
				out["file_name"], out["available"] = e.name, true
				value = out
			case "move":
				moves++
				id := in["file_id"].(string)
				e, parent, name := entries[id], in["to_parent_file_id"].(string), in["new_name"].(string)
				if e == nil || in["drive_id"] != "drive" || in["to_drive_id"] != "drive" || in["type"] != "file" ||
					in["file_name"] != e.name || in["check_name_mode"] != "refuse" {
					t.Fatalf("invalid move request: %v", in)
				}
				for _, other := range entries {
					if other.parent == parent && other.name == name {
						return json.RawMessage(`{"value":{"exist":true}}`), nil
					}
				}
				if name == "unknown" {
					return json.RawMessage(`{"value":{"drive_id":"drive","file_id":"peer"}}`), nil
				}
				e.parent, e.name = parent, name
				if name == "moved" {
					return nil, io.ErrUnexpectedEOF
				}
				out := e.metadata()
				out["file_name"] = e.name
				value = out
			case "trash":
				trashes++
				if in["drive_id"] != "drive" || in["file_id"] != "file" {
					t.Fatalf("invalid trash request: %v", in)
				}
				delete(entries, "file")
				value = map[string]string{"async_task_id": "recycle"}
			default:
				t.Fatalf("unexpected website operation: %s", request.Operation)
			}
			return json.Marshal(map[string]any{"value": value})
		},
	}
	account, err := web.Account(ctx)
	if err != nil {
		t.Fatal(err)
	}
	staging, err := account.PrepareStaging(ctx, "")
	if err != nil || staging != "staging" {
		t.Fatalf("prepare staging: %q %v", staging, err)
	}
	if reused, err := account.PrepareStaging(ctx, staging); err != nil || reused != staging || stagingCreates != 1 {
		t.Fatalf("reuse staging: %q %v (%d creations)", reused, err, stagingCreates)
	}
	entries["private"] = &idEntry{id: "private", parent: staging, name: "private", kind: "folder"}
	if _, err := account.OpenBound(ctx, "owner", "drive", "private", nil, nil, nil, staging); core.CodeOf(err) != core.NotFound {
		t.Fatalf("direct binding inside staging: %v", err)
	}
	d, err := account.OpenWritable(ctx, "root", driver.WebsiteWriteOptions{StagingRootID: staging, PartSize: 3, MaxBufferedBytes: 3}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := testCore(t)
	m, err := c.Install("/drive", d)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.PublicationCapabilities(ctx, "writer", core.Path("/drive")); err != nil ||
		got != (core.PublicationCapabilities{Known: true, Create: true, RequiresLength: true, ObserveTarget: true}) {
		t.Fatalf("whole-drive publication: %+v %v", got, err)
	}
	stagePath := "/" + entries[staging].name
	for _, root := range []string{"/drive", "/read"} {
		if root == "/read" {
			read, err := account.OpenBound(ctx, "owner", "drive", "root", nil, nil, nil, staging)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Install(root, read); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.Stat(ctx, "writer", core.Path(root+stagePath+"/private")); core.CodeOf(err) != core.NotFound {
			t.Fatalf("staging exposed through %q: %v", root, err)
		}
	}
	if change, err := c.Remove(ctx, "writer", core.Path("/drive"+stagePath)); change.Effect != core.Unchanged || core.CodeOf(err) != core.NotFound {
		t.Fatalf("staging removal: %+v %v", change, err)
	}
	// A hidden first page must not terminate traversal, including a renamed
	// stage whose display name happens to match an ordinary entry.
	entries[staging].name = "scope"
	page, err := c.List(ctx, "writer", core.ListRequest{Query: core.Children(core.Path("/drive")), Limit: 10, CursorTTL: time.Minute})
	if err == nil && len(page.Items) == 0 && page.NextCursor != nil {
		page, err = c.List(ctx, "writer", core.ListRequest{Query: core.Children(core.Path("/drive")), Cursor: *page.NextCursor})
	}
	if err != nil || len(page.Items) != 1 || page.Items[0].Name != "scope" || page.NextCursor != nil {
		t.Fatalf("visible drive entries: %+v %v", page, err)
	}
	if err := c.BindAlias(ctx, "/cloud", m, "/scope"); err != nil {
		t.Fatal(err)
	}
	checkMove := func(from, to string, effect core.Effect, code core.Code) {
		t.Helper()
		result, err := c.Move(ctx, "writer", core.Path("/cloud/"+from), core.Path("/cloud/"+to))
		if result.Source.Effect != effect || result.Target.Effect != effect || core.CodeOf(err) != code {
			t.Fatalf("move %s to %s: %+v, %v", from, to, result, err)
		}
	}
	checkMove("old", "renamed", core.Applied, core.CodeOf(nil))
	checkMove("renamed", "folder/peer", core.Unchanged, core.AlreadyExists)
	checkMove("renamed", "folder/moved", core.Applied, core.CodeOf(nil))
	checkMove("folder/moved", "unknown", core.Unknown, core.InvalidUpstreamResponse)
	checkMove("folder", "another-folder", core.Unchanged, core.UnsupportedOperation)
	typed := core.RemoveOptions{Target: core.RemoveNonDirectory}
	if got, err := c.Remove(ctx, "writer", core.Path("/cloud/folder"), typed); got.Effect != core.Unchanged || core.CodeOf(err) != core.UnsupportedOperation {
		t.Fatalf("wrong type: %+v, %v", got, err)
	}
	typed.Disposition = core.RemoveTrash
	if got, err := c.Remove(ctx, "writer", core.Path("/cloud/folder/moved"), typed); got.Effect != core.Applied || err != nil {
		t.Fatalf("recycle: %+v, %v", got, err)
	}
	var empty int64
	if got, err := c.Write(ctx, "writer", core.Path("/cloud/created"), strings.NewReader(""), &empty); got.Effect != core.Applied || err != nil {
		t.Fatalf("create: %+v, %v", got, err)
	}
	if created := entries["new-id"]; moves != 5 || trashes != 1 || absentReads != 1 || entries["file"] != nil ||
		entries["peer"].name != "peer" || created.parent != "scope" || created.name != "created" {
		t.Fatalf("unexpected final state: %d moves, %d trash, %d missing-ID checks, created=%+v", moves, trashes, absentReads, created)
	}
}
