package idempotency

import (
	"container/list"
	"errors"
	"net/http"
	"sync"
	"time"
)

var (
	// ErrMismatchedRequest is returned when the same idempotency key is reused
	// with a different method, path, or body.
	ErrMismatchedRequest = errors.New("idempotency key reused with different request")
)

const (
	defaultHeaderName              = "Idempotency-Key"
	defaultTTL                     = 24 * time.Hour
	defaultMaxEntries              = 10_000
	defaultNonReplayableRetention  = 100 * time.Millisecond
	maxKeyLength                   = 255
)

// Config controls middleware and store behavior.
type Config struct {
	// HeaderName is the request header carrying the idempotency key.
	// Defaults to "Idempotency-Key".
	HeaderName string
	// TTL is how long completed, replayable responses are kept.
	// Defaults to 24h.
	TTL time.Duration
	// MaxEntries bounds in-memory storage. Oldest entries are evicted first.
	// Defaults to 10_000.
	MaxEntries int
	// NonReplayableRetention keeps failed (5xx) responses briefly so concurrent
	// retries get the same answer. After this window, a new request re-executes.
	// Defaults to 100ms.
	NonReplayableRetention time.Duration
}

func (c Config) withDefaults() Config {
	if c.HeaderName == "" {
		c.HeaderName = defaultHeaderName
	}
	if c.TTL <= 0 {
		c.TTL = defaultTTL
	}
	if c.MaxEntries <= 0 {
		c.MaxEntries = defaultMaxEntries
	}
	if c.NonReplayableRetention <= 0 {
		c.NonReplayableRetention = defaultNonReplayableRetention
	}
	return c
}

type entryStatus int

const (
	statusProcessing entryStatus = iota
	statusCompleted
)

type cachedResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

type entry struct {
	key         string
	fingerprint string
	status      entryStatus
	replayable  bool
	response    cachedResponse
	done        chan struct{}
	expiresAt   time.Time
	completedAt time.Time
	lru         *list.Element
}

// Store is a bounded, in-memory idempotency record store.
type Store struct {
	mu      sync.Mutex
	entries map[string]*entry
	order   *list.List
	cfg     Config
}

// NewStore creates a store with the given configuration.
func NewStore(cfg Config) *Store {
	return &Store{
		entries: make(map[string]*entry),
		order:   list.New(),
		cfg:     cfg.withDefaults(),
	}
}

// begin reserves a key for processing or returns an existing entry.
// The caller must call finish on the returned entry when it is the leader.
func (s *Store) begin(key, fp string) (e *entry, leader bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.evictExpiredLocked()
	s.evictOverflowLocked()

	if existing, ok := s.entries[key]; ok {
		if existing.fingerprint != fp {
			return nil, false, ErrMismatchedRequest
		}
		switch existing.status {
		case statusProcessing:
			return existing, false, nil
		case statusCompleted:
			if existing.replayable {
				return existing, false, nil
			}
			if time.Since(existing.completedAt) < s.cfg.NonReplayableRetention {
				return existing, false, nil
			}
			s.removeLocked(key)
		}
	}

	e = &entry{
		key:         key,
		fingerprint: fp,
		status:      statusProcessing,
		done:        make(chan struct{}),
	}
	s.insertLocked(e)
	return e, true, nil
}

// wait blocks until the entry finishes processing.
func (s *Store) wait(e *entry) {
	<-e.done
}

// snapshot returns a copy of a completed response.
func (s *Store) snapshot(e *entry) cachedResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneResponse(e.response)
}

func (s *Store) finish(e *entry, resp cachedResponse, replayable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e.status = statusCompleted
	e.replayable = replayable
	e.response = cloneResponse(resp)
	e.completedAt = time.Now()
	if replayable {
		e.expiresAt = e.completedAt.Add(s.cfg.TTL)
		s.touchLocked(e)
	}
	close(e.done)
}

func (s *Store) insertLocked(e *entry) {
	e.lru = s.order.PushFront(e.key)
	s.entries[e.key] = e
}

func (s *Store) touchLocked(e *entry) {
	if e.lru == nil {
		return
	}
	s.order.MoveToFront(e.lru)
}

func (s *Store) removeLocked(key string) {
	e, ok := s.entries[key]
	if !ok {
		return
	}
	delete(s.entries, key)
	if e.lru != nil {
		s.order.Remove(e.lru)
	}
}

func (s *Store) evictExpiredLocked() {
	now := time.Now()
	for key, e := range s.entries {
		if e.status != statusCompleted {
			continue
		}
		if e.replayable && now.After(e.expiresAt) {
			s.removeLocked(key)
			continue
		}
		if !e.replayable && now.Sub(e.completedAt) > s.cfg.NonReplayableRetention {
			s.removeLocked(key)
		}
	}
}

func (s *Store) evictOverflowLocked() {
	for len(s.entries) >= s.cfg.MaxEntries {
		var victim string
		for e := s.order.Back(); e != nil; e = e.Prev() {
			key := e.Value.(string)
			entry := s.entries[key]
			if entry.status == statusCompleted && (entry.replayable || time.Since(entry.completedAt) > s.cfg.NonReplayableRetention) {
				victim = key
				break
			}
		}
		if victim == "" {
			return // only in-flight entries remain; allow temporary overflow
		}
		s.removeLocked(victim)
	}
}

func cloneResponse(resp cachedResponse) cachedResponse {
	hdr := make(http.Header, len(resp.Header))
	for k, vals := range resp.Header {
		valsCopy := make([]string, len(vals))
		copy(valsCopy, vals)
		hdr[k] = valsCopy
	}
	body := make([]byte, len(resp.Body))
	copy(body, resp.Body)
	return cachedResponse{
		StatusCode: resp.StatusCode,
		Header:     hdr,
		Body:       body,
	}
}
