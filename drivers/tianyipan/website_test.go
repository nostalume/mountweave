package tianyipan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"testing"
	"time"

	core "github.com/nostalume/mountweave"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWebsiteReopensBoundFolderAndReadsPageTwoOriginal(t *testing.T) {
	const fileID = "9007199254740993"
	account := strings.Repeat("a", 64)
	size, count := int64(8), 61
	items := make([]item, 60)
	for i := range items {
		items[i] = item{ID: fmt.Sprint(i + 100), Name: fmt.Sprintf("folder-%d", i), Folder: true}
	}
	var pages []int
	var releases, hops int
	var renames, recycles int
	fileName := "sample.zip"
	receiptID := "9007199254740992"
	session := NewBrowserSession(func(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
		var request websiteRequest
		if err := json.Unmarshal(args, &request); err != nil {
			t.Fatal(err)
		}
		switch request.Operation {
		case "account":
			return json.Marshal(websiteResponse{Account: account})
		case "list":
			if request.Account != account || request.ID != rootID {
				t.Fatalf("unbound list request: %+v", request)
			}
			pages = append(pages, request.Page)
			found := items
			if request.Page == 2 {
				found = []item{{ID: fileID, Name: fileName, Size: &size}}
			}
			return json.Marshal(websiteResponse{Account: account, Folder: rootID, Page: request.Page, Count: &count, Items: found})
		case "grant":
			if request.ID != fileID || request.Account != account {
				t.Fatalf("unbound grant request: %+v", request)
			}
			return json.Marshal(websiteResponse{Account: account, FileID: request.ID, URL: "https://edge.example/first?sig=fake"})
		case "rename":
			if request.Account != account || request.ID != fileID || request.UntilMS <= 0 {
				t.Fatalf("unbound rename request: %+v", request)
			}
			renames++
			if request.Name == "occupied.zip" {
				return json.Marshal(websiteResponse{Error: "FileAlreadyExists"})
			}
			if request.Name == "renamed.zip" {
				fileName = request.Name
			}
			return json.Marshal(websiteResponse{Account: account, FileID: request.ID, Name: request.Name})
		case "recycle":
			if request.Account != account || request.ID != fileID || request.Name != fileName || request.UntilMS <= 0 {
				t.Fatalf("unbound recycle request: %+v", request)
			}
			recycles++
			return json.Marshal(websiteResponse{Account: account, TaskID: "task-1"})
		case "recycle-status":
			if request.Account != account || request.ID != "task-1" {
				t.Fatalf("unbound task query: %+v", request)
			}
			return json.Marshal(websiteResponse{Account: account, TaskJSON: `{"taskId":"task-1","taskStatus":4,"subTaskCount":1,"successedCount":1,"failedCount":0,"skipCount":0,"successedFileIdList":[` + receiptID + `]}`})
		default:
			t.Fatalf("unexpected operation %q", request.Operation)
			return nil, nil
		}
	})
	selected, err := session.Account(t.Context())
	if err != nil || selected != account {
		t.Fatal("account check failed", err)
	}
	jar, _ := cookiejar.New(nil)
	for _, host := range []string{"edge.example", "objects.example"} {
		target, _ := url.Parse("https://" + host)
		jar.SetCookies(target, []*http.Cookie{{Name: "private", Value: "account", Path: "/"}})
	}
	client := &http.Client{Jar: jar, Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
		hops++
		if req.Method != "GET" || req.Header.Get("Cookie") != "" || req.Header.Get("Authorization") != "" ||
			req.Header.Get("Referer") != "" || req.Header.Get("Accept-Encoding") != "identity" {
			t.Fatalf("invalid signed transfer headers")
		}
		if hops == 1 && req.URL.Host == "edge.example" {
			return &http.Response{StatusCode: 302, Body: http.NoBody,
				Header: http.Header{"Location": {"https://objects.example/original?sig=redirect"}}}, nil
		}
		if hops != 2 || req.URL.Host != "objects.example" {
			t.Fatal("unexpected transfer destination")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("test ZIP")),
			ContentLength: -1, Header: http.Header{"Content-Disposition": {`attachment; filename="sample.zip"`}}}, nil
	})}
	d, err := OpenWebsite(t.Context(), WebsiteOptions{Session: session, Account: selected, RootID: rootID,
		ContentClient: client, Release: func() error { releases++; return nil }})
	if err != nil || d.RootID() != rootID {
		t.Fatal("reopen failed", err)
	}
	read, err := d.Open(t.Context(), core.NativePath("/sample.zip"), core.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(read.Body)
	if err != nil || string(body) != "test ZIP" {
		t.Fatalf("original received %q, %v", body, err)
	}
	if !strings.Contains(fmt.Sprint(pages), "1 2") || hops != 2 {
		t.Fatalf("expected page two and the native redirect, got pages %v and %d hops", pages, hops)
	}
	file := core.NativePath("/sample.zip")
	if change, err := d.Relocate(t.Context(), file, core.NativePath("/other/sample.zip")); change.Effect != core.Unchanged || core.CodeOf(err) != core.UnsupportedOperation || renames != 0 {
		t.Fatalf("a cross-directory move reached rename: %+v %v", change, err)
	}
	if change, err := d.Relocate(t.Context(), file, core.NativePath("/occupied.zip")); change.Effect != core.Unchanged || core.CodeOf(err) != core.AlreadyExists {
		t.Fatalf("native conflict did not preserve both entries: %+v %v", change, err)
	}
	if change, err := d.Relocate(t.Context(), file, core.NativePath("/missing.zip")); change.Effect != core.Unknown || core.CodeOf(err) != core.InvalidUpstreamResponse {
		t.Fatalf("rename without path confirmation was accepted: %+v %v", change, err)
	}
	renamed := core.NativePath("/renamed.zip")
	if change, err := d.Relocate(t.Context(), file, renamed); change.Effect != core.Applied || err != nil || renames != 3 {
		t.Fatalf("exclusive rename was not confirmed: %+v %v", change, err)
	}
	file = renamed
	if change, err := d.Remove(t.Context(), file, core.RemoveOptions{Target: core.RemoveEmptyDirectory}); change.Effect != core.Unchanged || core.CodeOf(err) != core.UnsupportedOperation || recycles != 0 {
		t.Fatalf("directory policy reached recycle: %+v %v", change, err)
	}
	options := core.RemoveOptions{Target: core.RemoveNonDirectory}
	if change, err := d.Remove(t.Context(), file, options); change.Effect != core.Unknown || core.CodeOf(err) != core.InvalidUpstreamResponse {
		t.Fatalf("adjacent 64-bit file ID was accepted: %+v %v", change, err)
	}
	receiptID = fileID
	options.Disposition = core.RemoveTrash
	if change, err := d.RemoveWithDisposition(t.Context(), file, options); change.Effect != core.Applied || err != nil || recycles != 2 {
		t.Fatalf("single-file recycle did not confirm the task: %+v %v", change, err)
	}
	if err := errors.Join(read.Body.Close(), d.Close(), d.Close()); err != nil || releases != 1 {
		t.Fatalf("unexpected release %d: %v", releases, err)
	}
}

func TestWebsiteRecycleListing(t *testing.T) {
	account := strings.Repeat("a", 64)
	count := trashPageSize + 1
	folders := make([]item, trashPageSize)
	for i := range folders {
		folders[i] = item{ID: fmt.Sprint(i + 100), Name: "sample", Folder: true}
	}
	pages, repeated := 0, false
	session := NewBrowserSession(func(_ context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
		var request websiteRequest
		if err := json.Unmarshal(args, &request); err != nil {
			t.Fatal(err)
		}
		pages++
		if request.Operation != "recycle-list" || request.Account != account || request.ID != rootID || request.Page != pages {
			t.Fatalf("incorrect recycle page request: %+v", request)
		}
		reply := websiteResponse{Account: account, Folder: rootID, Page: pages, Count: &count, Items: folders}
		if pages == 2 {
			reply.Items = []item{{ID: "9007199254740993", Name: "sample"}}
			if repeated {
				reply.Items = folders[:1]
			}
		}
		return json.Marshal(reply)
	})
	d := &Website{session: session, account: account, root: item{ID: "100", Folder: true}}
	root := core.NativePath("/")
	if _, err := d.EnumerateTrash(t.Context(), root); core.CodeOf(err) != core.UnsupportedOperation || pages != 0 {
		t.Fatalf("a folder mount reached account-wide recycle listing: %v", err)
	}
	d.root.ID = rootID
	list, err := d.EnumerateTrash(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer list.Close()
	first, err := list.Next(t.Context(), 1)
	if err != nil || len(first) != trashPageSize || first[0].Kind != core.Directory {
		t.Fatalf("first recycle page: %d items, %v", len(first), err)
	}
	last, err := list.Next(t.Context(), 1)
	if err != io.EOF || len(last) != 1 || last[0].Name != first[0].Name ||
		last[0].Kind != core.File || last[0].Recycle != nil || last[0].Size != nil {
		t.Fatalf("final recycle page: %+v, %v", last, err)
	}
	if _, err := list.Next(t.Context(), 1); err != io.EOF || pages != 2 {
		t.Fatalf("listing continued after its terminal page: %v", err)
	}
	pages, repeated = 0, true
	list, err = d.EnumerateTrash(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer list.Close()
	if _, err := list.Next(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := list.Next(t.Context(), 1); core.CodeOf(err) != core.InvalidUpstreamResponse {
		t.Fatalf("repeated native identity across pages was accepted: %v", err)
	}
}

func TestWebsiteRecycleContinuationCancellation(t *testing.T) {
	ctx, timeout := context.WithTimeout(t.Context(), 3*time.Second)
	defer timeout()
	account := strings.Repeat("a", 64)
	count := trashPageSize + 1
	folders := make([]item, trashPageSize)
	for i := range folders {
		folders[i] = item{ID: fmt.Sprint(i + 100), Name: "folder", Folder: true}
	}
	entered := make(chan int, 1)
	session := NewBrowserSession(func(call context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
		var request websiteRequest
		if err := json.Unmarshal(args, &request); err != nil {
			return nil, err
		}
		reply := websiteResponse{Account: account, Folder: rootID, Page: request.Page, Count: &count, Items: folders}
		if request.Page != 1 {
			entered <- request.Page
			<-call.Done()
			// A browser call can finish with a receipt as cancellation arrives.
			reply.Items = []item{{ID: "999", Name: "late"}}
		}
		return json.Marshal(reply)
	})
	d := &Website{session: session, account: account, root: item{ID: rootID, Folder: true}}
	openCtx, cancelOpen := context.WithCancel(ctx)
	list, err := d.EnumerateTrash(openCtx, core.NativePath("/"))
	cancelOpen()
	if err != nil {
		t.Fatal(err)
	}
	defer list.Close()
	if items, err := list.Next(ctx, 1); err != nil || len(items) != trashPageSize {
		t.Fatalf("iterator did not outlive its open request: %d items, %v", len(items), err)
	}
	call, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	for _, attempt := range []struct {
		call context.Context
		stop func()
	}{
		{call, cancelCall},
		{ctx, func() {
			if err := list.Close(); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		result := make(chan error, 1)
		go func() {
			items, err := list.Next(attempt.call, 1)
			if len(items) != 0 {
				err = fmt.Errorf("returned %d cancelled items: %v", len(items), err)
			}
			result <- err
		}()
		select {
		case page := <-entered:
			if page != 2 {
				t.Fatalf("cancelled continuation advanced to page %d", page)
			}
		case <-ctx.Done():
			t.Fatal("continuation did not start")
		}
		attempt.stop()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled continuation returned %v", err)
			}
		case <-ctx.Done():
			t.Fatal("continuation did not observe cancellation")
		}
	}
	if _, err := list.Next(t.Context(), 1); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("closed recycle iterator returned %v", err)
	}
}

func TestWebsiteRejectsAccountChangeAndLoginExpiry(t *testing.T) {
	account := strings.Repeat("a", 64)
	options := WebsiteOptions{Account: account, Release: func() error {
		t.Fatal("failed open attempted to release the caller's browser")
		return nil
	}}
	for _, tc := range []struct {
		reply websiteResponse
		cause error
	}{
		{websiteResponse{Account: strings.Repeat("b", 64)}, ErrWebsiteBindingMismatch},
		{websiteResponse{Error: "InvalidSessionKey"}, ErrWebsiteSignIn},
	} {
		options.Session = NewBrowserSession(func(context.Context, string, json.RawMessage) (json.RawMessage, error) {
			return json.Marshal(tc.reply)
		})
		if _, err := OpenWebsite(t.Context(), options); !errors.Is(err, tc.cause) {
			t.Fatalf("open failure %v, want %v", err, tc.cause)
		}
	}
}
