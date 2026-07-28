package idempotency

import (
	"bytes"
	"io"
	"net/http"
)

// Middleware returns HTTP middleware that makes mutating handlers safe to retry.
// Requests without an idempotency key pass through unchanged.
func Middleware(store *Store, cfg Config) func(http.Handler) http.Handler {
	cfg = cfg.withDefaults()

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(cfg.HeaderName)
			if key == "" {
				next.ServeHTTP(w, r)
				return
			}
			if len(key) > maxKeyLength {
				http.Error(w, "invalid idempotency key", http.StatusBadRequest)
				return
			}

			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "failed to read request body", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))

			fp := fingerprint(r, body)
			e, leader, err := store.begin(key, fp)
			if err != nil {
				http.Error(w, "idempotency key reused with different request", http.StatusConflict)
				return
			}

			if !leader {
				store.wait(e)
				writeCached(w, store.snapshot(e))
				return
			}

			rec := &responseRecorder{ResponseWriter: w, statusCode: http.StatusOK}
			next.ServeHTTP(rec, r)

			resp := cachedResponse{
				StatusCode: rec.statusCode,
				Header:     rec.Header(),
				Body:       rec.body.Bytes(),
			}
			replayable := rec.statusCode < http.StatusInternalServerError
			store.finish(e, resp, replayable)
		})
	}
}

type responseRecorder struct {
	http.ResponseWriter
	statusCode  int
	body        bytes.Buffer
	wroteHeader bool
}

func (r *responseRecorder) WriteHeader(statusCode int) {
	if r.wroteHeader {
		return
	}
	r.statusCode = statusCode
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(statusCode)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	r.body.Write(b)
	return r.ResponseWriter.Write(b)
}

func writeCached(w http.ResponseWriter, resp cachedResponse) {
	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Idempotent-Replayed", "true")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}
