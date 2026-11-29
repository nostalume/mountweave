package browser

import (
	"testing"

	core "github.com/nostalume/mountweave"
)

func TestBrowserChunkDecode(t *testing.T) {
	for _, test := range []struct {
		name, wire, want string
		base64           bool
		code             core.Code
	}{
		{name: "text", wire: "abc", want: "abc"},
		{name: "padded", wire: "YWI=", want: "ab", base64: true},
		{name: "wrapped", wire: "Y\nW\n\rJj\n", want: "abc", base64: true},
		{name: "oversize", wire: "YWJj", want: "ab", base64: true, code: core.InvalidUpstreamResponse},
		{name: "malformed", wire: "YW?=", want: "ab", base64: true, code: core.UpstreamFailure},
	} {
		t.Run(test.name, func(t *testing.T) {
			storage := make([]byte, len(test.want)+1)
			storage[len(test.want)] = '!'
			dst := storage[:len(test.want)]
			n, err := (browserChunk{Data: test.wire, Base64Encoded: test.base64}).decode(dst)
			if test.code != "" {
				if n != 0 || core.CodeOf(err) != test.code {
					t.Fatalf("decoded %d bytes, error %v", n, err)
				}
			} else if err != nil || n != len(test.want) || string(dst) != test.want {
				t.Fatalf("decoded %q (%d bytes), error %v", dst, n, err)
			}
			if storage[len(test.want)] != '!' {
				t.Fatal("decode wrote beyond the caller's buffer")
			}
		})
	}
}
