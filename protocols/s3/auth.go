package s3

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	core "github.com/nostalume/mountweave"
)

// Identity binds an access key's current credentials to a Core principal.
type Identity struct {
	Principal       core.Principal
	SecretAccessKey string
	SessionToken    string
}

const (
	signingAlgorithm = "AWS4-HMAC-SHA256"
	emptyPayload     = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	unsignedPayload  = "UNSIGNED-PAYLOAD"
	trailerPayload   = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
)

func (h *Handler) authenticate(r *http.Request, target *url.URL, query url.Values, now time.Time) (core.Principal, string, error) {
	denied := fault(http.StatusForbidden, "SignatureDoesNotMatch")
	auth, ok := strings.CutPrefix(r.Header.Get("Authorization"), signingAlgorithm+" ")
	parts := strings.Split(auth, ",")
	if !ok || len(parts) != 3 || len(r.Header.Values("Authorization")) != 1 {
		return "", "", denied
	}
	credential, c := strings.CutPrefix(strings.TrimSpace(parts[0]), "Credential=")
	headers, hs := strings.CutPrefix(strings.TrimSpace(parts[1]), "SignedHeaders=")
	signature, s := strings.CutPrefix(strings.TrimSpace(parts[2]), "Signature=")
	if !c || !hs || !s || len(signature) != sha256.Size*2 {
		return "", "", denied
	}
	actual, err := hex.DecodeString(signature)
	if err != nil {
		return "", "", denied
	}
	scope := strings.Split(credential, "/")
	date := r.Header.Get("X-Amz-Date")
	t, err := time.Parse("20060102T150405Z", date)
	if len(scope) != 5 || scope[0] == "" || err != nil ||
		scope[1] != t.Format("20060102") || scope[2] != h.options.Region || scope[3] != "s3" || scope[4] != "aws4_request" ||
		now.Sub(t) > 15*time.Minute || t.Sub(now) > 15*time.Minute || len(r.Header.Values("X-Amz-Date")) != 1 {
		return "", "", denied
	}
	payload := r.Header.Get("X-Amz-Content-Sha256")
	if len(r.Header.Values("X-Amz-Content-Sha256")) != 1 || payload == "" {
		return "", "", denied
	}
	names := strings.Split(headers, ";")
	// Headers that change an operation or body interpretation must be signed.
	if !slices.Contains(names, "host") || !slices.Contains(names, "x-amz-date") {
		return "", "", denied
	}
	for key := range r.Header {
		name := strings.ToLower(key)
		if protectedHeader(name) && !slices.Contains(names, name) {
			return "", "", denied
		}
	}
	canonical, ok := canonicalRequest(r, target, query, names, headers, payload)
	if !ok {
		return "", "", denied
	}
	identity, err := h.options.LookupIdentity(r.Context(), scope[0])
	if err != nil {
		return "", "", fault(http.StatusForbidden, "AccessDenied", err)
	}
	if identity.Principal == "" || identity.SecretAccessKey == "" ||
		!hmac.Equal([]byte(identity.SessionToken), []byte(r.Header.Get("X-Amz-Security-Token"))) ||
		len(r.Header.Values("X-Amz-Security-Token")) > 1 {
		return "", "", denied
	}
	key := []byte("AWS4" + identity.SecretAccessKey)
	for _, step := range scope[1:] {
		key = sign(key, step)
	}
	digest := sha256.Sum256([]byte(canonical))
	toSign := strings.Join([]string{signingAlgorithm, date, strings.Join(scope[1:], "/"), hex.EncodeToString(digest[:])}, "\n")
	if !hmac.Equal(actual, sign(key, toSign)) {
		return "", "", denied
	}
	return identity.Principal, payload, nil
}

func canonicalRequest(r *http.Request, target *url.URL, query url.Values, names []string, signed, payload string) (string, bool) {
	var headers strings.Builder
	prev := ""
	for _, name := range names {
		if name <= prev || name != strings.ToLower(name) {
			return "", false
		}
		prev = name
		values := r.Header.Values(name)
		switch name {
		case "host":
			values = []string{r.Host}
		case "content-length":
			if r.ContentLength < 0 || len(r.TransferEncoding) != 0 || len(values) != 1 {
				return "", false
			}
			length, err := strconv.ParseUint(values[0], 10, 63)
			if err != nil || int64(length) != r.ContentLength {
				return "", false
			}
		case "authorization", "transfer-encoding":
			return "", false
		}
		if len(values) == 0 {
			return "", false
		}
		headers.WriteString(name)
		headers.WriteByte(':')
		for i, value := range values {
			if i != 0 {
				headers.WriteByte(',')
			}
			headers.WriteString(strings.Join(strings.FieldsFunc(value, func(r rune) bool { return r == ' ' || r == '\t' }), " "))
		}
		headers.WriteByte('\n')
	}
	ordered := query
	cloned := false
	for name, values := range query {
		if len(values) < 2 || slices.IsSorted(values) {
			continue
		}
		if !cloned {
			ordered = maps.Clone(query)
			cloned = true
		}
		ordered[name] = slices.Clone(values)
		slices.Sort(ordered[name])
	}
	encoded := strings.ReplaceAll(ordered.Encode(), "+", "%20")
	return strings.Join([]string{r.Method, target.EscapedPath(), encoded, headers.String(), signed, payload}, "\n"), true
}

func sign(key []byte, value string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(value))
	return mac.Sum(nil)
}

func protectedHeader(name string) bool {
	switch name {
	case "x-amz-content-sha256", "x-amz-user-agent":
		return false // The payload hash has a dedicated field in the canonical request.
	case "content-encoding", "range", "content-md5", "content-type":
		return true
	}
	return strings.HasPrefix(name, "x-amz-") || strings.HasPrefix(name, "if-")
}

func isDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// IdentityLookup resolves current credentials for an access key on each request.
type IdentityLookup func(context.Context, string) (Identity, error)
