package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
)

// fingerprint hashes method, path, and body so the same key cannot be reused
// for a different request.
func fingerprint(r *http.Request, body []byte) string {
	h := sha256.New()
	_, _ = io.WriteString(h, r.Method)
	_, _ = io.WriteString(h, "\n")
	_, _ = io.WriteString(h, r.URL.Path)
	_, _ = io.WriteString(h, "\n")
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}
