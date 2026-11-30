package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	core "github.com/nostalume/mountweave"
	"github.com/nostalume/mountweave/protocols"
	"github.com/nostalume/mountweave/protocols/httpapi"
	"github.com/nostalume/mountweave/protocols/webdav"
)

var fixtureCloseError = errors.New("fixture close failure")

type bodyDriver struct {
	data      string
	shortRead bool
	failClose bool
}

func (d bodyDriver) Stat(context.Context, core.NativeAddress, ...core.ReadSelection) (core.Metadata, error) {
	size := int64(len(d.data))
	return core.Metadata{Name: "object", Kind: core.File, Size: &size}, nil
}

func (bodyDriver) Enumerate(context.Context, core.NativeQuery) (core.Iterator, error) {
	return nil, core.Fail(core.UnsupportedOperation, nil)
}
func (bodyDriver) Close() error                          { return nil }
func (bodyDriver) SupportsNamespace(core.Namespace) bool { return true }

func (d bodyDriver) Open(ctx context.Context, target core.NativeAddress, options core.OpenOptions) (core.Opened, error) {
	meta, _ := d.Stat(ctx, target)
	length := *meta.Size
	data := d.data
	opened := core.Opened{Metadata: meta, Length: &length}
	if options.Range != nil {
		span, err := options.Range.Resolve(length)
		if err != nil {
			return opened, err
		}
		opened.Range = &span
		length = span.End - span.Start + 1
		data = data[span.Start : span.End+1]
	}
	if d.shortRead {
		data = data[:len(data)-1]
	}
	opened.Body = &fixtureBody{Reader: strings.NewReader(data), failClose: d.failClose}
	return opened, nil
}

type fixtureBody struct {
	io.Reader
	failClose bool
}

func (b *fixtureBody) Close() error {
	if b.failClose {
		b.failClose = false
		return fixtureCloseError
	}
	return nil
}

func TestContentBodyContract(t *testing.T) {
	for _, tt := range []struct {
		name, data                      string
		rangeRead, shortRead, failClose bool
	}{
		{name: "range", data: "payload", rangeRead: true},
		{name: "close failure before flush", data: "payload", rangeRead: true, failClose: true},
		{name: "close failure after flush", data: strings.Repeat("x", 65536), failClose: true},
		{name: "short read after flush", data: strings.Repeat("x", 65536), shortRead: true},
	} {
		for _, protocol := range []string{"s3", "webdav", "httpapi"} {
			t.Run(tt.name+"/"+protocol, func(t *testing.T) {
				c, err := core.New(core.Options{Authorize: func(context.Context, core.Principal, core.Action, core.Address) error { return nil }})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
					defer cancel()
					_ = c.Close(ctx)
				})
				if _, err := c.Install("/files", bodyDriver{tt.data, tt.shortRead, tt.failClose}); err != nil {
					t.Fatal(err)
				}
				observed := make(chan error, 1)
				var handler http.Handler
				var path string
				switch protocol {
				case "s3":
					handler, err = New(c, Options{Region: "us-east-1", Buckets: map[string]Bucket{"test": {Space: "/files"}},
						LookupIdentity: func(context.Context, string) (Identity, error) { return Identity{"reader", "fixture", ""}, nil },
						CursorTTL:      time.Minute, MaxPutBytes: 1, OnFailure: func(f protocols.Failure) { observed <- f.Err }})
					path = "/test/object"
				case "webdav":
					handler, err = webdav.New(c, webdav.Options{Prefix: "/dav", Root: core.Path("/files"), CursorTTL: time.Minute,
						Authenticate: func(http.ResponseWriter, *http.Request) (core.Principal, bool) { return "reader", true },
						Limits:       webdav.Limits{XMLBytes: 1024, ListEntries: 1, ListNameBytes: 1024},
						Tree:         core.TreeOptions{MaxEntries: 1, MaxPlanBytes: 1024}})
					path = "/dav/object"
				case "httpapi":
					handler, err = httpapi.New(c, httpapi.Options{CursorTTL: time.Minute,
						Authenticate:  func(context.Context, string) (core.Principal, error) { return "reader", nil },
						OnStreamError: func(_ string, err error) { observed <- err }})
					path = "/api/v1/fs/content?path=%2Ffiles%2Fobject"
				}
				if err != nil {
					t.Fatal(err)
				}
				finished := make(chan struct{})
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(finished)
					handler.ServeHTTP(w, r)
				}))
				defer server.Close()
				r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				if tt.rangeRead {
					r.Header.Set("Range", "bytes=1-4")
				}
				if protocol == "s3" {
					r.Header.Set("X-Amz-Content-Sha256", emptyPayload)
					if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{AccessKeyID: "reader", SecretAccessKey: "fixture"},
						r, emptyPayload, "s3", "us-east-1", time.Now()); err != nil {
						t.Fatal(err)
					}
				} else if protocol == "httpapi" {
					r.Header.Set("Authorization", "Bearer fixture")
				}
				var status int
				var header, body string
				resp, responseErr := server.Client().Do(r)
				if responseErr == nil {
					status, header = resp.StatusCode, resp.Header.Get("Content-Range")
					data, err := io.ReadAll(resp.Body)
					responseErr = errors.Join(err, resp.Body.Close())
					body = string(data)
				}
				<-finished
				t.Logf("status=%d Content-Range=%q bytes=%d error=%v", status, header, len(body), responseErr)
				if tt.failClose && tt.rangeRead {
					if resp != nil || !errors.Is(responseErr, io.EOF) {
						t.Fatalf("buffered close failure should abort before headers, got status=%d err=%v", status, responseErr)
					}
				} else {
					wantBody, wantStatus, wantRange := tt.data, http.StatusOK, ""
					if tt.rangeRead {
						wantBody, wantStatus, wantRange = tt.data[1:5], http.StatusPartialContent, "bytes 1-4/7"
					}
					if tt.shortRead {
						wantBody = wantBody[:len(wantBody)-1]
						if !errors.Is(responseErr, io.ErrUnexpectedEOF) {
							t.Fatalf("short read error = %v", responseErr)
						}
					} else if responseErr != nil {
						t.Fatal(responseErr)
					}
					if status != wantStatus || header != wantRange || body != wantBody {
						t.Fatalf("unexpected wire response: status %d, range %q, bytes %d", status, header, len(body))
					}
				}
				if tt.failClose || tt.shortRead {
					if protocol != "webdav" {
						want := fixtureCloseError
						if tt.shortRead {
							want = io.ErrUnexpectedEOF
						}
						select {
						case got := <-observed:
							if !errors.Is(got, want) {
								t.Fatalf("observed %v, want %v", got, want)
							}
						default:
							t.Fatal("stream failure was not observed")
						}
					}
				} else if len(observed) != 0 {
					t.Fatal("success reported stream failure")
				}
			})
		}
	}
}
