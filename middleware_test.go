package idempotency_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vectorshift/idempotency"
)

func newTestServer(handler http.HandlerFunc) *httptest.Server {
	store := idempotency.NewStore(idempotency.Config{
		TTL:        time.Minute,
		MaxEntries: 100,
	})
	mw := idempotency.Middleware(store, idempotency.Config{})
	return httptest.NewServer(mw(handler))
}

func request(t *testing.T, method, url, body, key string) *http.Response {
	t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, bodyReader)
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestNoKey_PassesThrough(t *testing.T) {
	var calls int32
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	})
	defer srv.Close()

	for i := 0; i < 3; i++ {
		resp := request(t, http.MethodPost, srv.URL, "{}", "")
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("expected 201, got %d", resp.StatusCode)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("expected 3 handler calls, got %d", got)
	}
}

func TestSameKey_ReturnsSameResponse(t *testing.T) {
	var calls int32
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"n":%d}`, n)
	})
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL, `{"a":1}`, "key-1")
	body1 := readBody(t, resp1)
	resp2 := request(t, http.MethodPost, srv.URL, `{"a":1}`, "key-1")
	body2 := readBody(t, resp2)

	if body1 != body2 {
		t.Fatalf("bodies differ: %q vs %q", body1, body2)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 handler call, got %d", got)
	}
	if resp2.Header.Get("X-Idempotent-Replayed") != "true" {
		t.Fatal("expected replay header on second response")
	}
}

func TestConcurrentSameKey_HandlerRunsOnce(t *testing.T) {
	var calls int32
	start := make(chan struct{})
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		<-start
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("done"))
	})
	defer srv.Close()

	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			resp := request(t, http.MethodPost, srv.URL, "{}", "concurrent-key")
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status %d", resp.StatusCode)
			}
			if readBody(t, resp) != "done" {
				t.Error("unexpected body")
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 handler call, got %d", got)
	}
}

func TestSameKeyDifferentBody_Conflict(t *testing.T) {
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL, `{"a":1}`, "key-x")
	if resp1.StatusCode != http.StatusCreated {
		t.Fatalf("first status %d", resp1.StatusCode)
	}
	resp2 := request(t, http.MethodPost, srv.URL, `{"a":2}`, "key-x")
	if resp2.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409, got %d", resp2.StatusCode)
	}
}

func TestSameKeyDifferentPath_Conflict(t *testing.T) {
	store := idempotency.NewStore(idempotency.Config{TTL: time.Minute, MaxEntries: 100})
	mux := http.NewServeMux()
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/b", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := httptest.NewServer(idempotency.Middleware(store, idempotency.Config{})(mux))
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL+"/a", "{}", "path-key")
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("first status %d", resp1.StatusCode)
	}
	resp2 := request(t, http.MethodPost, srv.URL+"/b", "{}", "path-key")
	if resp2.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409, got %d", resp2.StatusCode)
	}
}

func Test5xx_NotCached_RetryReexecutes(t *testing.T) {
	var calls int32
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("fail"))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	})
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL, "{}", "retry-key")
	if resp1.StatusCode != http.StatusInternalServerError {
		t.Fatalf("first status %d", resp1.StatusCode)
	}
	time.Sleep(150 * time.Millisecond) // past NonReplayableRetention
	resp2 := request(t, http.MethodPost, srv.URL, "{}", "retry-key")
	if resp2.StatusCode != http.StatusCreated {
		t.Fatalf("second status %d", resp2.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected 2 handler calls, got %d", got)
	}
}

func Test4xx_CachedAndReplayed(t *testing.T) {
	var calls int32
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad"))
	})
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL, "{}", "bad-key")
	resp2 := request(t, http.MethodPost, srv.URL, "{}", "bad-key")
	if resp1.StatusCode != http.StatusBadRequest || resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("statuses %d %d", resp1.StatusCode, resp2.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 handler call, got %d", got)
	}
}

func TestExpiredEntry_Reexecutes(t *testing.T) {
	store := idempotency.NewStore(idempotency.Config{TTL: 20 * time.Millisecond, MaxEntries: 100})
	var calls int32
	handler := idempotency.Middleware(store, idempotency.Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		_, _ = fmt.Fprintf(w, "%d", n)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp1 := request(t, http.MethodPost, srv.URL, "{}", "ttl-key")
	if readBody(t, resp1) != "1" {
		t.Fatal("first body")
	}
	time.Sleep(30 * time.Millisecond)
	resp2 := request(t, http.MethodPost, srv.URL, "{}", "ttl-key")
	if readBody(t, resp2) != "2" {
		t.Fatal("expected re-execution after TTL")
	}
}

func TestMaxEntries_EvictsOldest(t *testing.T) {
	store := idempotency.NewStore(idempotency.Config{TTL: time.Minute, MaxEntries: 2})
	var calls int32
	handler := idempotency.Middleware(store, idempotency.Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	srv := httptest.NewServer(handler)
	defer srv.Close()

	for _, key := range []string{"k1", "k2", "k3"} {
		resp := request(t, http.MethodPost, srv.URL, "{}", key)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d for %s", resp.StatusCode, key)
		}
	}
	// k1 should have been evicted when k3 arrived.
	resp := request(t, http.MethodPost, srv.URL, "{}", "k1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 4 {
		t.Fatalf("expected 4 handler calls, got %d", got)
	}
}

func TestConcurrent5xx_WaitersGetSameResponse(t *testing.T) {
	var calls int32
	start := make(chan struct{})
	srv := newTestServer(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		<-start
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	})
	defer srv.Close()

	const n = 10
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			resp := request(t, http.MethodPost, srv.URL, "{}", "5xx-key")
			if resp.StatusCode != http.StatusInternalServerError {
				t.Errorf("status %d", resp.StatusCode)
			}
			if readBody(t, resp) != "boom" {
				t.Error("unexpected body")
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("expected 1 handler call, got %d", got)
	}
}
