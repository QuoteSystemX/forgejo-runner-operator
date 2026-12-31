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
	"bufio"
	"bytes"
	"cmp"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeS3 is as much of S3 as the server uses, in memory. The end-to-end test
// uses a real S3 server.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string]fakeObject
	uploads map[string]map[int][]byte
	now     func() time.Time
	fail    bool
	noParts atomic.Bool // refuses parts before reading them
	cutOff  atomic.Bool // ends objects after half of them
}

type fakeObject struct {
	data     []byte
	modified time.Time
}

const fakeBucket = "ci-cache"

func newFakeS3(t *testing.T, now func() time.Time) (*fakeS3, string) {
	f := &fakeS3{objects: map[string]fakeObject{}, uploads: map[string]map[int][]byte{}, now: now}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv.URL
}

func (f *fakeS3) names(prefix string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for name := range f.objects {
		if strings.HasPrefix(name, prefix) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func etag(b []byte) string { return fmt.Sprintf("%q", strconv.Itoa(len(b))) }

func replyXML(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(v)
}

func s3Error(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", code, code)
}

// s3Body undoes the chunks that signed uploads over plain HTTP are sent in.
func s3Body(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	var out bytes.Buffer
	br := bufio.NewReader(r.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil || n == 0 {
			return out.Bytes(), err
		}
		if _, err := io.CopyN(&out, br, n); err != nil {
			return nil, err
		}
		if _, err := br.Discard(2); err != nil {
			return nil, err
		}
	}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.noParts.Load() && r.URL.Query().Has("partNumber") {
		s3Error(w, http.StatusServiceUnavailable, "SlowDown")
		return
	}
	body, err := s3Body(r)
	if err != nil {
		s3Error(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		s3Error(w, http.StatusForbidden, "AccessDenied")
		return
	}
	bucket, name, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	q := r.URL.Query()
	id := q.Get("uploadId")
	parts, uploading := f.uploads[id]
	switch {
	case bucket != fakeBucket:
		s3Error(w, http.StatusNotFound, "NoSuchBucket")
	case name == "" && r.Method == http.MethodGet:
		f.list(w, q.Get("prefix"), q.Get("continuation-token"))
	case name == "":
	case r.Method == http.MethodPost && q.Has("uploads"):
		id = fmt.Sprintf("%s#%d", name, len(f.uploads))
		f.uploads[id] = map[int][]byte{}
		replyXML(w, struct {
			XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
			UploadID string   `xml:"UploadId"`
		}{UploadID: id})
	case id != "" && !uploading:
		s3Error(w, http.StatusNotFound, "NoSuchUpload")
	case id != "" && r.Method == http.MethodPut:
		n, _ := strconv.Atoi(q.Get("partNumber"))
		parts[n] = body
		w.Header().Set("ETag", etag(body))
	case id != "" && r.Method == http.MethodGet:
		f.listParts(w, parts, q.Get("part-number-marker"))
	case id != "" && r.Method == http.MethodDelete:
		delete(f.uploads, id)
		w.WriteHeader(http.StatusNoContent)
	case id != "":
		var data []byte
		for _, n := range sortedKeys(parts) {
			data = append(data, parts[n]...)
		}
		delete(f.uploads, id)
		f.objects[name] = fakeObject{data, f.now()}
		replyXML(w, struct {
			XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
			Bucket  string
			Key     string
			ETag    string
		}{Bucket: bucket, Key: name, ETag: etag(data)})
	case r.Method == http.MethodPut:
		f.objects[name] = fakeObject{body, f.now()}
		w.Header().Set("ETag", etag(body))
	case r.Method == http.MethodDelete:
		delete(f.objects, name)
		w.WriteHeader(http.StatusNoContent)
	default:
		o, ok := f.objects[name]
		if !ok {
			s3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", etag(o.data))
		if f.cutOff.Load() && r.Method == http.MethodGet {
			w.Header().Set("Content-Length", strconv.Itoa(len(o.data)))
			w.Header().Set("Last-Modified", o.modified.UTC().Format(http.TimeFormat))
			_, _ = w.Write(o.data[:len(o.data)/2])
			return
		}
		http.ServeContent(w, r, "", o.modified, bytes.NewReader(o.data))
	}
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	var out []K
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// Small pages, so that paging is tested too.
const fakePage = 3

func (f *fakeS3) list(w http.ResponseWriter, prefix, after string) {
	type content struct {
		Key          string
		Size         int
		LastModified string
		ETag         string
	}
	var res struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		IsTruncated           bool
		NextContinuationToken string
		Contents              []content
	}
	for _, name := range sortedKeys(f.objects) {
		if !strings.HasPrefix(name, prefix) || name <= after {
			continue
		}
		if len(res.Contents) == fakePage {
			res.IsTruncated, res.NextContinuationToken = true, res.Contents[fakePage-1].Key
			break
		}
		o := f.objects[name]
		res.Contents = append(res.Contents, content{name, len(o.data), o.modified.UTC().Format(time.RFC3339Nano), etag(o.data)})
	}
	replyXML(w, res)
}

func (f *fakeS3) listParts(w http.ResponseWriter, parts map[int][]byte, marker string) {
	type part struct {
		PartNumber int
		ETag       string
		Size       int
	}
	var res struct {
		XMLName              xml.Name `xml:"ListPartsResult"`
		IsTruncated          bool
		NextPartNumberMarker int
		Part                 []part
	}
	after, _ := strconv.Atoi(marker)
	for _, n := range sortedKeys(parts) {
		if n <= after {
			continue
		}
		if len(res.Part) == fakePage {
			res.IsTruncated, res.NextPartNumberMarker = true, res.Part[fakePage-1].PartNumber
			break
		}
		res.Part = append(res.Part, part{n, etag(parts[n]), len(parts[n])})
	}
	replyXML(w, res)
}
