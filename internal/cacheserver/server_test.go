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

package cacheserver

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
)

const testKey = "the key"

type fixture struct {
	t     *testing.T
	s3    *fakeS3
	srv   *Server
	http  http.Handler
	clock atomic.Int64 // milliseconds
}

func newFixture(t *testing.T) *fixture {
	t.Setenv("AWS_ACCESS_KEY_ID", "id")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	f := &fixture{t: t}
	f.clock.Store(1_800_000_000_000)
	now := func() time.Time { return time.UnixMilli(f.clock.Load()) }
	s3, endpoint := newFakeS3(t, now)
	srv, err := New(Options{
		S3:          S3Options{Endpoint: endpoint, Region: "us-east-1", Bucket: fakeBucket, Prefix: "/cache/"},
		Key:         []byte(testKey),
		MaxAge:      7 * 24 * time.Hour,
		MaxRepoSize: 100 << 20,
		Log:         testr.New(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.now = now
	f.s3, f.srv, f.http = s3, srv, srv.Handler()
	return f
}

func (f *fixture) advance(d time.Duration) { f.clock.Add(d.Milliseconds()) }

func (f *fixture) sweep() {
	f.t.Helper()
	if err := f.srv.sweep(f.t.Context()); err != nil {
		f.t.Fatal(err)
	}
}

// job is a job whose runner's proxy signs its requests.
type job struct {
	*fixture
	tenant, repo, isolation string
	signedAt                time.Time
}

func (f *fixture) job(repo, isolation string) *job {
	return &job{fixture: f, tenant: "ci-1", repo: repo, isolation: isolation, signedAt: f.srv.now()}
}

func (j *job) do(method, path string, body io.Reader, header ...string) *httptest.ResponseRecorder {
	j.t.Helper()
	u, err := url.Parse("http://cache" + apiBase + path)
	if err != nil {
		j.t.Fatal(err)
	}
	// As the proxy does: the server URL's query comes first.
	u.RawQuery = TenantParam + "=" + j.tenant + "&" + u.RawQuery
	r := httptest.NewRequestWithContext(j.t.Context(), method, u.String(), body)
	at := strconv.FormatInt(j.signedAt.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(TenantSecret([]byte(testKey), j.tenant)))
	_, _ = io.WriteString(mac, strings.Join([]string{j.repo, "7", at, j.isolation}, ">"))
	for k, v := range map[string]string{
		"Repo": j.repo, "RunNumber": "7", "Timestamp": at, "WriteIsolationKey": j.isolation,
		"MAC": hex.EncodeToString(mac.Sum(nil)), "RunId": "run-1", "Host": "http://proxy:1",
	} {
		r.Header.Set("Forgejo-Cache-"+k, v)
	}
	for i := 0; i < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	j.http.ServeHTTP(w, r)
	return w
}

func (j *job) reserve(key string) string {
	j.t.Helper()
	w := j.do("POST", "/caches", strings.NewReader(fmt.Sprintf(`{"key":%q,"version":"v1"}`, key)))
	var res struct {
		CacheID json.Number `json:"cacheId"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || w.Code != 200 {
		j.t.Fatalf("reserve: %d %s", w.Code, w.Body)
	}
	return res.CacheID.String()
}

func (j *job) chunk(id string, offset int, data []byte) int {
	j.t.Helper()
	return j.do("PATCH", "/caches/"+id, bytes.NewReader(data),
		"Content-Range", fmt.Sprintf("bytes %d-%d/*", offset, offset+len(data)-1)).Code
}

func (j *job) commit(id string, size int) *httptest.ResponseRecorder {
	j.t.Helper()
	return j.do("POST", "/caches/"+id, strings.NewReader(fmt.Sprintf(`{"size":%d}`, size)))
}

func (j *job) save(key, data string) {
	j.t.Helper()
	id := j.reserve(key)
	if code := j.chunk(id, 0, []byte(data)); code != 200 {
		j.t.Fatalf("chunk: %d", code)
	}
	if w := j.commit(id, len(data)); w.Code != 200 {
		j.t.Fatalf("commit: %d %s", w.Code, w.Body)
	}
	j.advance(time.Second) // entries saved at different times
}

// find returns the key and the path of the entry a job gets.
func (j *job) find(keys string) (string, string) {
	j.t.Helper()
	w := j.do("GET", "/cache?version=v1&keys="+url.QueryEscape(keys), nil)
	if w.Code == http.StatusNoContent {
		return "", ""
	}
	var res struct{ Result, ArchiveLocation, CacheKey string }
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || w.Code != 200 || res.Result != "hit" {
		j.t.Fatalf("find: %d %s", w.Code, w.Body)
	}
	path, ok := strings.CutPrefix(res.ArchiveLocation, "http://proxy:1/run-1"+apiBase)
	if !ok {
		j.t.Fatalf("the proxy would not pass on %s", res.ArchiveLocation)
	}
	return res.CacheKey, path
}

func (j *job) restore(keys string) string {
	j.t.Helper()
	key, path := j.find(keys)
	if key == "" {
		return ""
	}
	w := j.do("GET", path, nil)
	if w.Code != 200 {
		j.t.Fatalf("download: %d %s", w.Code, w.Body)
	}
	return w.Body.String()
}

func (f *fixture) check(what, got, want string) {
	f.t.Helper()
	if got != want {
		f.t.Errorf("%s: got %q, want %q", what, got, want)
	}
}

func TestRestore(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	j.save("Linux-go-1", "one")
	j.save("linux-go-2", "two")
	j.save("linux-go-2-extra", "extra")
	j.save("linux-go-1", "one again")

	f.check("exact key, any case, newest", j.restore("LINUX-go-1"), "one again")
	f.check("exact before a newer prefix match", j.restore("linux-go-2"), "two")
	f.check("newest entry with the prefix", j.restore("linux-go-9,linux-go-"), "one again")
	f.check("first key wins", j.restore("linux-go-2-e,linux-go-1"), "extra")
	f.check("miss", j.restore("windows"), "")
	key, _ := j.find("linux-go-2-")
	f.check("the key found", key, "linux-go-2-extra")
	if w := j.do("GET", "/cache?version=v2&keys=linux-go-1", nil); w.Code != http.StatusNoContent {
		t.Errorf("another version (other paths or compression) must miss, got %d", w.Code)
	}

	_, path := j.find("linux-go-1")
	w := j.do("GET", path, nil, "Range", "bytes=4-8")
	if w.Code != http.StatusPartialContent || w.Body.String() != "again" {
		t.Errorf("range: %d %q", w.Code, w.Body)
	}
	for _, name := range f.s3.names("") {
		if !strings.HasPrefix(name, "cache/") {
			t.Errorf("%s is outside the prefix", name)
		}
	}
}

func TestKeysOfAllKinds(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	for _, key := range []string{
		"a/b c+d=e%2f", "../../x", "ключ-1", "@1-2", "k", strings.Repeat("long/", 80), strings.Repeat("x", 200), "=41",
	} {
		j.save(key, "data of "+key)
		got, _ := j.find(key)
		f.check("key", got, key)
		f.check("data", j.restore(key), "data of "+key)
	}
	f.check("prefix across a cut", j.restore(strings.Repeat("long/", 70)), "data of "+strings.Repeat("long/", 80))
	for _, name := range f.s3.names("") {
		for part := range strings.SplitSeq(name, "/") {
			if len(part) > 255 || part == ".." {
				t.Errorf("MinIO refuses the name %s", name)
			}
		}
	}
	for _, key := range []string{"", strings.Repeat("x", 513), strings.Repeat("/", 512)} {
		w := j.do("POST", "/caches", strings.NewReader(fmt.Sprintf(`{"key":%q,"version":"v"}`, key)))
		if w.Code != http.StatusBadRequest {
			t.Errorf("key of %d bytes: %d", len(key), w.Code)
		}
	}
}

func TestIsolation(t *testing.T) {
	f := newFixture(t)
	main, pr1, pr2 := f.job("acme/app", ""), f.job("acme/app", "refs/pull/1/head"), f.job("acme/app", "refs/pull/2/head")
	main.save("k", "main")
	f.check("a pull request reads the default branch's entry", pr1.restore("k"), "main")
	pr1.save("k", "pr1")
	f.check("then its own", pr1.restore("k"), "pr1")
	f.check("nobody else does", main.restore("k"), "main")
	f.check("no other pull request either", pr2.restore("k"), "main")

	otherRepo, otherTenant := f.job("acme/app2", ""), f.job("acme/app", "")
	otherTenant.tenant = "ci-2"
	_, secretPath := pr1.find("k")
	id := pr1.reserve("k2")
	for name, j := range map[string]*job{"repository": otherRepo, "tenant": otherTenant, "pull request": pr2, "branch": main} {
		if name == "repository" || name == "tenant" {
			f.check("entry of another "+name, j.restore("k"), "")
		}
		if w := j.do("GET", secretPath, nil); w.Code != http.StatusNotFound {
			t.Errorf("another %s downloads the entry: %d", name, w.Code)
		}
		if code := j.chunk(id, 0, []byte("x")); code != http.StatusNotFound {
			t.Errorf("another %s writes the upload: %d", name, code)
		}
		if w := j.commit(id, 1); w.Code != http.StatusNotFound {
			t.Errorf("another %s commits the upload: %d", name, w.Code)
		}
	}
	record := f.s3.names("cache/uploads/")[0]
	for _, name := range []string{record, "entries/ci-1/acme=2Fapp/shared/../../x/@1-2", "", "entries/ci-1/acme=2Fapp/shared/"} {
		if w := main.do("GET", "/artifacts/x"+base64.RawURLEncoding.EncodeToString([]byte(name)), nil); w.Code != http.StatusNotFound {
			t.Errorf("%q: %d", name, w.Code)
		}
		if name == "" {
			continue
		}
		if w := main.do("GET", "/artifacts/"+base64.RawURLEncoding.EncodeToString([]byte(name)), nil); w.Code != http.StatusNotFound {
			t.Errorf("%q: %d", name, w.Code)
		}
	}
}

func TestSignature(t *testing.T) {
	f := newFixture(t)
	for name, tc := range map[string]struct {
		change func(*job)
		header []string
		want   int
	}{
		"good":                 {want: 204},
		"almost a day old":     {change: func(j *job) { j.signedAt = j.signedAt.Add(-23 * time.Hour) }, want: 204},
		"too old":              {change: func(j *job) { j.signedAt = j.signedAt.Add(-25 * time.Hour) }, want: 403},
		"from the future":      {change: func(j *job) { j.signedAt = j.signedAt.Add(time.Hour) }, want: 403},
		"no tenant":            {change: func(j *job) { j.tenant = "" }, want: 403},
		"tenant with a slash":  {change: func(j *job) { j.tenant = "a/b" }, want: 403},
		"no repository":        {change: func(j *job) { j.repo = "" }, want: 403},
		"another repository":   {header: []string{"Forgejo-Cache-Repo", "acme/other"}, want: 403},
		"another run":          {header: []string{"Forgejo-Cache-RunNumber", "8"}, want: 403},
		"another time":         {header: []string{"Forgejo-Cache-Timestamp", "1800000001"}, want: 403},
		"another pull request": {header: []string{"Forgejo-Cache-WriteIsolationKey", "refs/pull/1/head"}, want: 403},
		"no signature":         {header: []string{"Forgejo-Cache-MAC", ""}, want: 403},
	} {
		j := f.job("acme/app", "")
		if tc.change != nil {
			tc.change(j)
		}
		if w := j.do("GET", "/cache?keys=k&version=v&"+TenantParam+"=other", nil, tc.header...); w.Code != tc.want {
			t.Errorf("%s: %d, want %d", name, w.Code, tc.want)
		}
	}
}

func TestUploadInChunks(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	data := bytes.Repeat([]byte("0123456789abcdef"), 6*minPart/16)
	data = append(data, "tail"...)
	const chunk = 6 << 20 // not a multiple of minPart

	id := j.reserve("big")
	for _, i := range []int{3, 0, 2, 5, 1, 4, 2} { // in any order, one again
		end := min((i+1)*chunk, len(data))
		if i*chunk >= end {
			continue
		}
		if code := j.chunk(id, i*chunk, data[i*chunk:end]); code != 200 {
			t.Fatalf("chunk %d: %d", i, code)
		}
	}
	if got := j.restore("big"); got != "" {
		t.Error("an entry is visible before it is complete")
	}
	if w := j.commit(id, len(data)); w.Code != 200 {
		t.Fatalf("commit: %d %s", w.Code, w.Body)
	}
	if got := j.restore("big"); got != string(data) {
		t.Errorf("got %d bytes back, want %d", len(got), len(data))
	}
	if left := f.s3.names("cache/uploads/"); len(left) != 0 {
		t.Errorf("records left: %v", left)
	}
}

func TestBadUploads(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	big := make([]byte, minPart)

	for name, chunks := range map[string][]int{"a hole": {0, 2 * minPart}, "no start": {minPart}, "nothing": nil} {
		id := j.reserve("k")
		for _, offset := range chunks {
			if code := j.chunk(id, offset, big); code != 200 {
				t.Fatalf("%s: chunk %d", name, code)
			}
		}
		if w := j.commit(id, 3*minPart); w.Code != http.StatusBadRequest {
			t.Errorf("%s: commit %d", name, w.Code)
		}
	}
	id := j.reserve("k")
	j.chunk(id, 0, []byte("abc"))
	if w := j.commit(id, 4); w.Code != http.StatusBadRequest {
		t.Errorf("another size: %d", w.Code)
	}
	if len(f.s3.uploads) != 0 || len(f.s3.names("")) != 0 {
		t.Errorf("failed uploads left %d uploads, objects %v", len(f.s3.uploads), f.s3.names(""))
	}

	id = j.reserve("k")
	if code := j.chunk(id, 1024, []byte("abc")); code != http.StatusBadRequest {
		t.Errorf("small chunks: %d", code)
	}
	if code := j.chunk(id, 200<<20, []byte("abc")); code != http.StatusBadRequest {
		t.Errorf("larger than a repository may keep: %d", code)
	}
	if w := j.do("PATCH", "/caches/"+id, strings.NewReader("abc"), "Content-Range", "bytes 0-9/*"); w.Code != http.StatusBadRequest {
		t.Errorf("short body: %d", w.Code)
	}
	for _, r := range []string{"", "bytes 5-1/*", "bytes -1/*", "0-1/*", "bytes a-b/*"} {
		if w := j.do("PATCH", "/caches/"+id, strings.NewReader("abc"), "Content-Range", r); w.Code != http.StatusBadRequest {
			t.Errorf("range %q: %d", r, w.Code)
		}
	}
	for _, bad := range []string{"999", "x"} {
		if code := j.chunk(bad, 0, []byte("abc")); code != http.StatusNotFound {
			t.Errorf("upload %s: %d", bad, code)
		}
	}
	if w := j.do("POST", "/caches", strings.NewReader(`{"key":"k","version":"v","cacheSize":999999999999}`)); w.Code != http.StatusBadRequest {
		t.Errorf("too large: %d", w.Code)
	}
}

func TestSweep(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	j.save("used", "1")
	j.save("unused", "2")
	j.save("replaced", "3")
	j.save("replaced", "4")
	stuck := j.reserve("stuck")

	f.sweep()
	if n := len(f.s3.names("cache/entries/")); n != 4 {
		t.Errorf("%d entries, want 4: one just found may still be downloaded", n)
	}
	f.advance(6 * 24 * time.Hour)
	fresh := f.job("acme/app", "")
	fresh.restore("used")
	f.sweep()
	if n := len(f.s3.names("cache/entries/")); n != 3 {
		t.Errorf("%d entries, want 3 without the replaced one", n)
	}
	if code := fresh.chunk(stuck, 0, []byte("x")); code != http.StatusNotFound || len(f.s3.uploads) != 0 {
		t.Errorf("the unfinished upload is still there: %d", code)
	}
	f.advance(2 * 24 * time.Hour)
	f.sweep()
	fresh = f.job("acme/app", "")
	f.check("used", fresh.restore("used"), "1")
	f.check("unused", fresh.restore("unused"), "")
	f.advance(8 * 24 * time.Hour)
	f.sweep()
	f.advance(2 * time.Hour)
	f.sweep()
	if left := f.s3.names(""); len(left) != 0 {
		t.Errorf("left: %v", left)
	}
}

func TestSweepBySize(t *testing.T) {
	f := newFixture(t)
	f.srv.opts.MaxRepoSize = 10
	main, pr, other := f.job("acme/app", ""), f.job("acme/app", "refs/pull/1/head"), f.job("acme/other", "")
	main.save("old", "aaaa")
	main.save("mid", "bbbb")
	other.save("other", "cccccccc")
	main.save("new", "dddd")
	f.advance(2 * time.Hour)
	main.restore("old")
	pr.save("pr", "eeee")
	f.advance(2 * time.Hour)
	f.sweep()
	f.check("restored last", main.restore("old"), "aaaa")
	f.check("least recently used", main.restore("mid"), "")
	f.check("newer", main.restore("new"), "dddd")
	f.check("a pull request's entry goes first", pr.restore("pr"), "")
	f.check("another repository", other.restore("other"), "cccccccc")
}

func TestStorageFails(t *testing.T) {
	f := newFixture(t)
	get := func(path string) int {
		w := httptest.NewRecorder()
		f.http.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", path, nil))
		return w.Code
	}
	if get("/readyz") != 200 || get("/healthz") != 200 {
		t.Error("not ready")
	}
	j := f.job("acme/app", "")
	id := j.reserve("big")
	f.s3.noParts.Store(true)
	if code := j.chunk(id, 0, make([]byte, minPart)); code != 500 {
		t.Errorf("S3 refuses a part: %d", code)
	}
	f.s3.fail = true
	if get("/readyz") != 503 || get("/healthz") != 200 {
		t.Error("ready without S3, or not alive")
	}
	w := j.do("GET", "/cache?keys=k&version=v", nil)
	if w.Code != 500 || strings.Contains(w.Body.String(), "AccessDenied") {
		t.Errorf("%d %s", w.Code, w.Body)
	}
}

func TestMetrics(t *testing.T) {
	f := newFixture(t)
	j := f.job("acme/app", "")
	j.save("go-1", "12345")
	j.save("go-1", "123456")
	j.restore("go-1")
	j.restore("go-2,go-")
	j.find("node")
	j.commit("77", 1)
	_, path := j.find("go-1")
	if w := j.do("GET", path, nil, "Range", "bytes=2-3"); w.Code != 206 || w.Body.String() != "34" {
		t.Errorf("a range: %d %q", w.Code, w.Body)
	}
	if w := j.do("GET", path, nil, "Range", "bytes=0-1,3-4"); w.Code != 200 || w.Body.String() != "123456" {
		t.Errorf("several ranges: %d %q", w.Code, w.Body)
	}
	f.s3.cutOff.Store(true)
	if w := j.do("GET", path, nil); strings.Contains(w.Body.String(), "message") {
		t.Errorf("an error in the middle of the entry: %q", w.Body)
	}
	f.advance(2 * time.Hour)
	f.sweep()
	f.http.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), "GET", "/readyz", nil))

	w := httptest.NewRecorder()
	f.srv.Metrics().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
	for _, want := range []string{
		`lookups_total{result="hit"} 2`,
		`lookups_total{result="partial"} 1`,
		`lookups_total{result="miss"} 1`,
		`requests_total{operation="commit",result="ok"} 2`,
		`requests_total{operation="commit",result="refused"} 1`,
		`requests_total{operation="download",result="ok"} 4`,
		`requests_total{operation="download",result="failed"} 1`,
		`saved_bytes_total 11`,
		`restored_bytes_total 23`,
		`removed_entries_total 1`,
		`entries 1`,
		`size_bytes 6`,
		`s3_ready 1`,
		`requests_total{operation="find",result="failed"} 0`,
	} {
		if !strings.Contains(w.Body.String(), "\nforgejo_runner_operator_cache_"+want+"\n") {
			t.Errorf("no %s", want)
		}
	}
	if t.Failed() {
		t.Log(w.Body)
	}
}

func TestOptions(t *testing.T) {
	good := Options{Key: []byte("k"), MaxAge: 1, MaxRepoSize: 1, S3: S3Options{Endpoint: "https://s3.example.com", Bucket: "b"}}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Options){
		"no key":          func(o *Options) { o.Key = nil },
		"no bucket":       func(o *Options) { o.S3.Bucket = "" },
		"no scheme":       func(o *Options) { o.S3.Endpoint = "s3.example.com" },
		"endpoint path":   func(o *Options) { o.S3.Endpoint = "https://s3.example.com/x" },
		"no size":         func(o *Options) { o.MaxRepoSize = 0 },
		"prefix too long": func(o *Options) { o.S3.Prefix = strings.Repeat("x", 101) },
	} {
		o := good
		change(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
