package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/vectorshift/idempotency"
)

func main() {
	var executions int32

	store := idempotency.NewStore(idempotency.Config{
		TTL:        time.Hour,
		MaxEntries: 1_000,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/payments", func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&executions, 1)
		time.Sleep(200 * time.Millisecond) // simulate work
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"execution":%d,"status":"created"}`, n)
	})

	handler := idempotency.Middleware(store, idempotency.Config{})(mux)

	log.Println("listening on :8080")
	log.Println("try:")
	log.Println(`  curl -s -X POST localhost:8080/payments -H 'Idempotency-Key: demo-1' -d '{"amount":100}'`)
	log.Println(`  curl -s -X POST localhost:8080/payments -H 'Idempotency-Key: demo-1' -d '{"amount":100}'`)
	log.Fatal(http.ListenAndServe(":8080", handler))
}

// ponytail: example is intentionally tiny; no graceful shutdown.
