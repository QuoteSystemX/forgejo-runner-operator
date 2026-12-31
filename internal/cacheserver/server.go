/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package cacheserver serves the actions/cache protocol to the runners of all
// scale sets and keeps the entries in S3.
//
// A job talks to the cache proxy of its runner. The proxy signs each request
// with the repository, the run and, for pull requests, the ref the job belongs
// to, so a job can't ask for another repository's entries.
package cacheserver

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

const (
	apiBase = "/_apis/artifactcache"

	// TenantParam tells the server which secret a request is signed with. It is
	// part of the server URL runners get; their proxy keeps it on each request.
	TenantParam = "tenant"

	// A runner signs once, when the job starts.
	maxSignatureAge = 24 * time.Hour
	maxClockSkew    = 5 * time.Minute

	maxKeys   = 10
	maxKeyLen = 512

	sweepInterval = time.Hour
)

// Options configure a Server.
type Options struct {
	S3 S3Options
	// Key is what the tenants' secrets are derived from.
	Key []byte
	// MaxAge is how long an entry is kept after it was last restored.
	MaxAge time.Duration
	// MaxRepoSize is how much a repository may keep, in bytes.
	MaxRepoSize int64
	Log         logr.Logger
}

// Server is the cache server. It keeps no entries in memory, so several
// replicas can serve one bucket.
type Server struct {
	opts    Options
	store   *store
	metrics *metrics
	now     func() time.Time
}

// New returns a Server. It does not talk to S3 yet.
func New(o Options) (*Server, error) {
	if len(o.Key) == 0 {
		return nil, errors.New("the cache key is empty")
	}
	if o.MaxAge <= 0 || o.MaxRepoSize <= 0 {
		return nil, errors.New("the maximum age and size must be above zero")
	}
	s, err := newStore(o.S3)
	if err != nil {
		return nil, err
	}
	return &Server{opts: o, store: s, metrics: newMetrics(), now: time.Now}, nil
}

// Sweep removes expired entries every hour until ctx ends.
func (s *Server) Sweep(ctx context.Context) {
	t := time.NewTicker(sweepInterval)
	defer t.Stop()
	for {
		if err := s.sweep(ctx); err != nil && ctx.Err() == nil {
			s.opts.Log.Error(err, "removing old cache entries")
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) sweep(ctx context.Context) error {
	res, err := s.store.sweep(ctx, s.opts.MaxAge, s.opts.MaxRepoSize, s.now())
	if res == nil {
		return err
	}
	if res.removed > 0 {
		s.opts.Log.Info("removed old cache entries", "count", res.removed)
	}
	s.metrics.removed.Add(float64(res.removed))
	s.metrics.entries.Set(float64(res.kept))
	s.metrics.size.Set(float64(res.size))
	return err
}

// Handler serves the protocol, /healthz and /readyz.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.store.ready(r.Context()); err != nil {
			s.metrics.ready.Set(0)
			s.opts.Log.Error(err, "S3 is not usable")
			http.Error(w, "S3 is not usable, see the log", http.StatusServiceUnavailable)
			return
		}
		s.metrics.ready.Set(1)
	})
	mux.Handle("GET "+apiBase+"/cache", s.signed("find", s.find))
	mux.Handle("POST "+apiBase+"/caches", s.signed("reserve", s.reserve))
	mux.Handle("PATCH "+apiBase+"/caches/{id}", s.signed("upload", s.upload))
	mux.Handle("POST "+apiBase+"/caches/{id}", s.signed("commit", s.commit))
	mux.Handle("GET "+apiBase+"/artifacts/{entry}", s.signed("download", s.download))
	mux.Handle("POST "+apiBase+"/clean", s.signed("clean", func(w http.ResponseWriter, _ *http.Request, _ *caller) error {
		return reply(w, http.StatusOK, struct{}{})
	}))
	return mux
}

// caller is whom a request is signed for.
type caller struct {
	tenant    string
	repo      string
	isolation string
}

// httpError is an error the client is told about.
type httpError struct {
	code int
	msg  string
}

func (e *httpError) Error() string { return e.msg }

// errCutOff says that S3 failed after the answer to the client had begun.
var errCutOff = errors.New("the entry was cut off")

func (s *Server) signed(operation string, h func(http.ResponseWriter, *http.Request, *caller) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := resultOK
		defer func() { s.metrics.requests.WithLabelValues(operation, result).Inc() }()
		c, err := s.authenticate(r)
		if err == nil {
			err = h(w, r, c)
		}
		if r.Context().Err() != nil {
			result = resultCanceled
			return
		}
		if err == nil {
			return
		}
		result = resultRefused
		var known *httpError
		switch {
		case errors.As(err, &known):
		case errors.Is(err, errNotFound):
			known = &httpError{http.StatusNotFound, "no such cache entry"}
		case errors.Is(err, errIncomplete):
			known = &httpError{http.StatusBadRequest, err.Error()}
		default:
			result = resultFailed
			known = &httpError{http.StatusInternalServerError, "the cache storage failed"}
			s.opts.Log.Error(err, "request failed", "method", r.Method, "path", r.URL.Path)
			if errors.Is(err, errCutOff) {
				return
			}
		}
		_ = reply(w, known.code, map[string]string{"message": known.msg})
	})
}

func (s *Server) authenticate(r *http.Request) (*caller, error) {
	denied := &httpError{http.StatusForbidden, "the request is not signed by a known runner"}
	h := r.Header
	// The proxy puts its own parameters first.
	c := &caller{
		tenant:    r.URL.Query().Get(TenantParam),
		repo:      h.Get("Forgejo-Cache-Repo"),
		isolation: h.Get("Forgejo-Cache-WriteIsolationKey"),
	}
	if c.tenant == "" || strings.ContainsAny(c.tenant, "/=") || c.repo == "" {
		return nil, denied
	}
	timestamp := h.Get("Forgejo-Cache-Timestamp")
	mac := hmac.New(sha256.New, []byte(TenantSecret(s.opts.Key, c.tenant)))
	_, _ = fmt.Fprintf(mac, "%s>%s>%s>%s", c.repo, h.Get("Forgejo-Cache-RunNumber"), timestamp, c.isolation)
	if !hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(h.Get("Forgejo-Cache-MAC"))) {
		return nil, denied
	}
	at, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return nil, denied
	}
	if age := s.now().Sub(time.Unix(at, 0)); age > maxSignatureAge || age < -maxClockSkew {
		return nil, &httpError{http.StatusForbidden, "the signature of the request has expired"}
	}
	return c, nil
}

func reply(w http.ResponseWriter, code int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// The client is gone if this fails.
	_ = json.NewEncoder(w).Encode(v)
	return nil
}

// checkKey returns a cache key as it is stored: keys are case-insensitive.
func checkKey(key string) (string, error) {
	if key == "" || len(key) > maxKeyLen {
		return "", &httpError{http.StatusBadRequest, fmt.Sprintf("a cache key must have 1 to %d characters", maxKeyLen)}
	}
	return strings.ToLower(key), nil
}

func (s *Server) find(w http.ResponseWriter, r *http.Request, c *caller) error {
	keys := strings.Split(r.URL.Query().Get("keys"), ",")
	if len(keys) > maxKeys {
		return &httpError{http.StatusBadRequest, fmt.Sprintf("more than %d cache keys", maxKeys)}
	}
	for i := range keys {
		key, err := checkKey(keys[i])
		if err != nil {
			return err
		}
		keys[i] = key
	}
	for _, scope := range c.readScopes() {
		dir := c.versionDir(scope, r.URL.Query().Get("version"))
		for _, key := range keys {
			e, err := s.store.find(r.Context(), dir, key)
			if err != nil {
				return err
			}
			if e == nil {
				continue
			}
			if err := s.store.put(r.Context(), usedName(e.name), nil); err != nil {
				s.opts.Log.Error(err, "recording the use of a cache entry", "entry", e.name)
			}
			group, _, _ := parseEntry(e.name)
			found := keyFromPath(strings.TrimPrefix(group, dir))
			if found == keys[0] {
				s.metrics.lookups.WithLabelValues(lookupHit).Inc()
			} else {
				s.metrics.lookups.WithLabelValues(lookupPartial).Inc()
			}
			return reply(w, http.StatusOK, map[string]string{
				"result":   "hit",
				"cacheKey": found,
				// The proxy only passes on paths it knows, for a run it knows.
				"archiveLocation": fmt.Sprintf("%s/%s%s/artifacts/%s", r.Header.Get("Forgejo-Cache-Host"),
					r.Header.Get("Forgejo-Cache-RunId"), apiBase, base64.RawURLEncoding.EncodeToString([]byte(e.name))),
			})
		}
	}
	s.metrics.lookups.WithLabelValues(lookupMiss).Inc()
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) reserve(w http.ResponseWriter, r *http.Request, c *caller) error {
	var req struct {
		Key     string `json:"key"`
		Version string `json:"version"`
		Size    int64  `json:"cacheSize"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		return &httpError{http.StatusBadRequest, "the body is not a cache reservation"}
	}
	key, err := checkKey(req.Key)
	if err != nil {
		return err
	}
	if req.Size > s.opts.MaxRepoSize {
		return s.tooBig()
	}
	// JavaScript reads the number exactly up to 2^53.
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return err
	}
	id := binary.BigEndian.Uint64(b[:]) >> 11
	name := newEntryName(c.versionDir(c.scope(), req.Version), key, id, s.now())
	if len(name) > maxObjectName {
		return &httpError{http.StatusBadRequest, "the cache key is too long for S3"}
	}
	if err := s.store.begin(r.Context(), id, name); err != nil {
		return err
	}
	return reply(w, http.StatusOK, map[string]uint64{"cacheId": id})
}

func (s *Server) tooBig() error {
	return &httpError{http.StatusBadRequest,
		fmt.Sprintf("the cache entry is larger than the %d bytes a repository may keep", s.opts.MaxRepoSize)}
}

// pending returns the upload a request is about, if the caller began it.
func (s *Server) pending(r *http.Request, c *caller) (string, *upload, error) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		return "", nil, errNotFound
	}
	name := uploadName(id)
	u, err := s.store.upload(r.Context(), name)
	if err != nil {
		return "", nil, err
	}
	if !strings.HasPrefix(u.Entry, c.repoDir()+c.scope()+"/") {
		return "", nil, errNotFound
	}
	return name, u, nil
}

func (s *Server) upload(w http.ResponseWriter, r *http.Request, c *caller) error {
	start, end, ok := parseRange(r.Header.Get("Content-Range"))
	if !ok {
		return &httpError{http.StatusBadRequest, "bad Content-Range"}
	}
	if end >= s.opts.MaxRepoSize || start/minPart >= maxParts {
		return s.tooBig()
	}
	if start%minPart != 0 && start < minPart {
		return &httpError{http.StatusBadRequest, "chunks must have at least 5 MiB"}
	}
	_, u, err := s.pending(r, c)
	if err != nil {
		return err
	}
	size := end - start + 1
	body := &clientBody{r: r.Body, left: size}
	err = s.store.writeChunk(r.Context(), u, start, size, body)
	if err != nil && body.short.Load() {
		return &httpError{http.StatusBadRequest, "the body is shorter than its Content-Range"}
	}
	if err != nil {
		return err
	}
	return reply(w, http.StatusOK, struct{}{})
}

// clientBody reads the next left bytes of a request's body. It tells a client
// that sent less from S3 that did not take all: only the first is the client's
// fault.
type clientBody struct {
	r     io.Reader
	left  int64
	short atomic.Bool // S3's client may still read after it has returned
}

func (b *clientBody) Read(p []byte) (int, error) {
	if b.left == 0 {
		return 0, io.EOF
	}
	n, err := b.r.Read(p[:min(int64(len(p)), b.left)])
	b.left -= int64(n)
	if err != nil && b.left > 0 {
		b.short.Store(true)
	}
	return n, err
}

// parseRange reads "bytes 0-1023/*".
func parseRange(s string) (start, end int64, ok bool) {
	s, isBytes := strings.CutPrefix(s, "bytes ")
	s, _, _ = strings.Cut(s, "/")
	a, b, found := strings.Cut(s, "-")
	start, err1 := strconv.ParseInt(a, 10, 64)
	end, err2 := strconv.ParseInt(b, 10, 64)
	return start, end, isBytes && found && err1 == nil && err2 == nil && start >= 0 && end >= start
}

func (s *Server) commit(w http.ResponseWriter, r *http.Request, c *caller) error {
	var req struct {
		Size int64 `json:"size"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		return &httpError{http.StatusBadRequest, "the body does not say the size"}
	}
	name, u, err := s.pending(r, c)
	if err != nil {
		return err
	}
	if err := s.store.complete(r.Context(), u, req.Size); err != nil {
		if errors.Is(err, errIncomplete) {
			err = errors.Join(err, s.store.drop(r.Context(), name, u))
		}
		return err
	}
	s.metrics.saved.Add(float64(req.Size))
	if err := s.store.remove(r.Context(), name); err != nil {
		// The entry is there; the sweep removes the record.
		s.opts.Log.Error(err, "removing the record of a finished upload")
	}
	return reply(w, http.StatusOK, struct{}{})
}

func (s *Server) download(w http.ResponseWriter, r *http.Request, c *caller) error {
	b, err := base64.RawURLEncoding.DecodeString(r.PathValue("entry"))
	if err != nil {
		return errNotFound
	}
	name := string(b)
	allowed := false
	for _, scope := range c.readScopes() {
		allowed = allowed || strings.HasPrefix(name, c.repoDir()+scope+"/")
	}
	if _, _, ok := parseEntry(name); !allowed || !ok || strings.Contains(name, "/../") {
		return errNotFound
	}
	o, info, err := s.store.open(r.Context(), name)
	if err != nil {
		return err
	}
	defer func() { _ = o.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	// ServeContent reads several ranges in a goroutine that can outlive it.
	// A server may ignore the header.
	if strings.Contains(r.Header.Get("Range"), ",") {
		r.Header.Del("Range")
	}
	body := &storedBody{ReadSeeker: o}
	http.ServeContent(w, r, "", info.LastModified, body)
	s.metrics.restored.Add(float64(body.read))
	if body.err != nil {
		return fmt.Errorf("%w: %w", errCutOff, body.err)
	}
	return nil
}

// storedBody reads an entry for ServeContent, which does not tell what became
// of it.
type storedBody struct {
	io.ReadSeeker
	read int64
	err  error
}

func (b *storedBody) Read(p []byte) (int, error) {
	n, err := b.ReadSeeker.Read(p)
	b.read += int64(n)
	if err != nil && err != io.EOF {
		b.err = err
	}
	return n, err
}
