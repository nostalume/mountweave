package browser

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/fetch"
	browserio "github.com/chromedp/cdproto/io"
	"github.com/chromedp/cdproto/network"
	"github.com/chromedp/chromedp"
	core "github.com/nostalume/mountweave"
)

// ResponseHeaders projects CDP response headers into HTTP headers.
func ResponseHeaders(entries []*fetch.HeaderEntry) http.Header {
	headers := make(http.Header, len(entries))
	for _, entry := range entries {
		headers.Add(entry.Name, entry.Value)
	}
	return headers
}

// RangeHeaders copies request headers and replaces any Range field.
func RangeHeaders(headers network.Headers, value string) []*fetch.HeaderEntry {
	entries := make([]*fetch.HeaderEntry, 0, len(headers)+1)
	for name, current := range headers {
		if !strings.EqualFold(name, "Range") {
			entries = append(entries, &fetch.HeaderEntry{Name: name, Value: fmt.Sprint(current)})
		}
	}
	return append(entries, &fetch.HeaderEntry{Name: "Range", Value: value})
}

// NewBody reads a browser-owned stream and delegates closing it to close.
// A negative remaining size represents an unknown length.
func NewBody(ctx context.Context, handle browserio.StreamHandle, close func() error, failure error, remaining int64, checkEOF bool) io.ReadCloser {
	return &browserDownloadBody{ctx: ctx, handle: handle, close: close, failure: failure, remaining: remaining, checkEOF: checkEOF}
}

type browserDownloadBody struct {
	ctx       context.Context
	handle    browserio.StreamHandle
	close     func() error
	failure   error
	remaining int64
	checkEOF  bool
	eof       bool
}

func (r *browserDownloadBody) Read(p []byte) (int, error) {
	if r.eof {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, eof, err := r.next(p)
	if err != nil {
		return 0, err
	}
	size := int64(n)
	if r.remaining >= 0 {
		if size > r.remaining {
			return 0, core.Fail(core.InvalidUpstreamResponse, nil)
		}
		r.remaining -= size
	}
	r.eof = eof
	if r.checkEOF && r.remaining == 0 && !r.eof {
		var end [1]byte
		trailing, eof, err := r.next(end[:])
		if err != nil {
			return n, err
		}
		if !eof || trailing != 0 {
			return n, core.Fail(core.InvalidUpstreamResponse, nil)
		}
		r.eof = true
	}
	if r.eof {
		if r.remaining > 0 {
			return n, io.ErrUnexpectedEOF
		}
		return n, io.EOF
	}
	return n, nil
}

type browserChunk struct {
	Data          string `json:"data"`
	Base64Encoded bool   `json:"base64Encoded"`
	EOF           bool   `json:"eof"`
}

var readBrowserChunk = cdp.Command[browserio.ReadParams, browserChunk]{Method: browserio.CommandRead}

func (r *browserDownloadBody) next(p []byte) (int, bool, error) {
	chunk, err := chromedp.Call(r.ctx, readBrowserChunk, browserio.ReadParams{
		Handle: r.handle, Size: int64(min(len(p), 64<<10)),
	})
	if err != nil {
		if cause := r.ctx.Err(); cause != nil {
			return 0, false, cause
		}
		return 0, false, core.Fail(core.UpstreamFailure, r.failure)
	}
	n, err := chunk.decode(p)
	return n, chunk.EOF, err
}

// Chromium's normal Base64 replies decode into p. AppendDecode also handles
// wrapped data, for which its encoded-size estimate may require scratch space.
func (chunk browserChunk) decode(p []byte) (int, error) {
	if !chunk.Base64Encoded {
		if len(chunk.Data) > len(p) {
			return 0, core.Fail(core.InvalidUpstreamResponse, nil)
		}
		return copy(p, chunk.Data), nil
	}
	data, err := base64.StdEncoding.AppendDecode(p[:0:len(p)], []byte(chunk.Data))
	if err != nil {
		return 0, core.Fail(core.UpstreamFailure, err)
	}
	if len(data) > len(p) {
		return 0, core.Fail(core.InvalidUpstreamResponse, nil)
	}
	if cap(data) > len(p) {
		copy(p, data)
	}
	return len(data), nil
}

func (r *browserDownloadBody) Close() error { return r.close() }

// TransferFailure reports caller cancellation before browser setup failure.
func TransferFailure(caller, setup context.Context, message string) error {
	if err := caller.Err(); err != nil {
		return err
	}
	if errors.Is(setup.Err(), context.DeadlineExceeded) {
		return core.Fail(core.UpstreamTimeout, errors.New(message))
	}
	return core.Fail(core.UpstreamFailure, errors.New(message))
}
