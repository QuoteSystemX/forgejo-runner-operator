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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// minPart is the smallest part S3 takes, except for the last. A chunk's part
// number is its offset in units of it: that keeps parallel chunks in order
// without knowing their size, at the price of refusing smaller chunks. The
// 10000 parts S3 allows make an entry of at most 48 GiB.
const (
	minPart  = 5 << 20
	maxParts = 10000
)

var errNotFound = errors.New("not found")

// S3Options say where entries are kept. Credentials come from the
// AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY variables, or else from the pod's
// cloud identity.
type S3Options struct {
	Endpoint string // URL
	Region   string
	Bucket   string
	Prefix   string
}

type store struct {
	s3     *minio.Core
	bucket string
	prefix string
}

func newStore(o S3Options) (*store, error) {
	u, err := url.Parse(o.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("S3 endpoint: %w", err)
	}
	if u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || strings.Trim(u.Path, "/") != "" {
		return nil, fmt.Errorf("S3 endpoint %q is not an http(s)://host[:port] URL", o.Endpoint)
	}
	if o.Bucket == "" {
		return nil, errors.New("no S3 bucket given")
	}
	c, err := minio.NewCore(u.Host, &minio.Options{
		Creds:  credentials.NewChainCredentials([]credentials.Provider{&credentials.EnvAWS{}, &credentials.IAM{}}),
		Secure: u.Scheme == "https",
		Region: o.Region,
	})
	if err != nil {
		return nil, err
	}
	prefix := strings.Trim(o.Prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	if len(prefix) > 100 {
		return nil, errors.New("the S3 prefix is longer than 100 bytes")
	}
	return &store{s3: c, bucket: o.Bucket, prefix: prefix}, nil
}

func (s *store) ready(ctx context.Context) error {
	ok, err := s.s3.BucketExists(ctx, s.bucket)
	if err == nil && !ok {
		err = fmt.Errorf("bucket %s does not exist", s.bucket)
	}
	return err
}

func notFound(err error) error {
	if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
		return errNotFound
	}
	return err
}

func (s *store) list(ctx context.Context, prefix string, each func(minio.ObjectInfo)) error {
	for o := range s.s3.ListObjectsIter(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix + prefix, Recursive: true}) {
		if o.Err != nil {
			return o.Err
		}
		o.Key = strings.TrimPrefix(o.Key, s.prefix)
		each(o)
	}
	return nil
}

func (s *store) put(ctx context.Context, name string, data []byte) error {
	_, err := s.s3.Client.PutObject(ctx, s.bucket, s.prefix+name, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	return err
}

func (s *store) remove(ctx context.Context, name string) error {
	return s.s3.RemoveObject(ctx, s.bucket, s.prefix+name, minio.RemoveObjectOptions{})
}

// find returns the newest entry in dir whose key is key, or else the newest one
// whose key starts with it.
func (s *store) find(ctx context.Context, dir, key string) (*entry, error) {
	var exact, partial *entry
	group := dir + keyPath(key)
	err := s.list(ctx, group, func(o minio.ObjectInfo) {
		g, created, ok := parseEntry(o.Key)
		if !ok {
			return
		}
		best := &partial
		if g == group {
			best = &exact
		}
		if *best == nil || created.After((*best).created) {
			*best = &entry{name: o.Key, size: o.Size, created: created}
		}
	})
	if exact != nil {
		return exact, err
	}
	return partial, err
}

func (s *store) open(ctx context.Context, name string) (*minio.Object, minio.ObjectInfo, error) {
	o, err := s.s3.Client.GetObject(ctx, s.bucket, s.prefix+name, minio.GetObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, notFound(err)
	}
	info, err := o.Stat()
	if err != nil {
		_ = o.Close()
		return nil, minio.ObjectInfo{}, notFound(err)
	}
	return o, info, nil
}

// upload is an entry being saved. It is kept in S3 as well, so any replica can
// take the next chunk.
type upload struct {
	Entry    string `json:"entry"`
	UploadID string `json:"uploadId"`
}

func uploadName(id uint64) string { return fmt.Sprintf("%s%d", uploadsDir, id) }

func (s *store) begin(ctx context.Context, id uint64, name string) error {
	uploadID, err := s.s3.NewMultipartUpload(ctx, s.bucket, s.prefix+name, minio.PutObjectOptions{
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return err
	}
	b, err := json.Marshal(upload{Entry: name, UploadID: uploadID})
	if err != nil {
		return err
	}
	if err := s.put(ctx, uploadName(id), b); err != nil {
		return errors.Join(err, s.s3.AbortMultipartUpload(context.WithoutCancel(ctx), s.bucket, s.prefix+name, uploadID))
	}
	return nil
}

func (s *store) upload(ctx context.Context, name string) (*upload, error) {
	o, _, err := s.open(ctx, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = o.Close() }()
	var u upload
	if err := json.NewDecoder(o).Decode(&u); err != nil {
		return nil, fmt.Errorf("reading %s: %w", name, err)
	}
	return &u, nil
}

func (s *store) writeChunk(ctx context.Context, u *upload, offset, size int64, r io.Reader) error {
	_, err := s.s3.PutObjectPart(ctx, s.bucket, s.prefix+u.Entry, u.UploadID, int(offset/minPart)+1, r, size,
		minio.PutObjectPartOptions{})
	return notFound(err)
}

// errIncomplete says that the chunks of an upload don't make up the entry.
var errIncomplete = errors.New("incomplete upload")

// complete turns the chunks into the entry. size is what the client says it
// sent.
func (s *store) complete(ctx context.Context, u *upload, size int64) error {
	var parts []minio.CompletePart
	var total int64
	for marker := 0; ; {
		res, err := s.s3.ListObjectParts(ctx, s.bucket, s.prefix+u.Entry, u.UploadID, marker, 1000)
		if err != nil {
			return notFound(err)
		}
		for _, p := range res.ObjectParts {
			if p.PartNumber != int(total/minPart)+1 {
				return fmt.Errorf("%w: a chunk is missing at byte %d, or chunks are smaller than 5 MiB", errIncomplete, total)
			}
			total += p.Size
			parts = append(parts, minio.CompletePart{PartNumber: p.PartNumber, ETag: p.ETag})
		}
		if !res.IsTruncated {
			break
		}
		marker = res.NextPartNumberMarker
	}
	if len(parts) == 0 || total != size {
		return fmt.Errorf("%w: got %d bytes of %d", errIncomplete, total, size)
	}
	_, err := s.s3.CompleteMultipartUpload(ctx, s.bucket, s.prefix+u.Entry, u.UploadID, parts, minio.PutObjectOptions{})
	return notFound(err)
}

// drop gives up an upload: its chunks and its record go.
func (s *store) drop(ctx context.Context, record string, u *upload) error {
	err := s.s3.AbortMultipartUpload(ctx, s.bucket, s.prefix+u.Entry, u.UploadID)
	if err != nil && !errors.Is(notFound(err), errNotFound) {
		return err
	}
	return s.remove(ctx, record)
}

const (
	// uploadMaxAge is how long an unfinished upload is kept.
	uploadMaxAge = 24 * time.Hour
	// deleteGrace keeps an entry that a job may just have been told to restore.
	deleteGrace = time.Hour
)

// sweepResult is what a sweep did and what it left.
type sweepResult struct {
	removed, kept int
	size          int64
}

// sweep removes what is not needed: entries nobody restored for maxAge, entries
// replaced by a newer one with the same key, the least recently used entries
// of repositories above maxRepoSize, and unfinished uploads. Replicas may
// sweep at the same time: removing twice does no harm. The result is nil if the
// bucket could not be read.
func (s *store) sweep(ctx context.Context, maxAge time.Duration, maxRepoSize int64, now time.Time) (*sweepResult, error) {
	used := map[string]time.Time{}
	if err := s.list(ctx, usedDir, func(o minio.ObjectInfo) { used[o.Key] = o.LastModified }); err != nil {
		return nil, err
	}
	repos := map[string][]entry{}
	newest := map[string]time.Time{}
	err := s.list(ctx, entriesDir, func(o minio.ObjectInfo) {
		group, created, ok := parseEntry(o.Key)
		if !ok {
			return
		}
		if created.After(newest[group]) {
			newest[group] = created
		}
		dirs := strings.SplitN(o.Key, "/", 4)
		repo := strings.Join(dirs[:3], "/") + "/"
		repos[repo] = append(repos[repo], entry{name: o.Key, size: o.Size, created: created})
	})
	if err != nil {
		return nil, err
	}

	res := &sweepResult{}
	var errs []error
	kept := map[string]bool{}
	for repo, entries := range repos {
		lastUse := func(e entry) time.Time {
			if t := used[usedName(e.name)]; t.After(e.created) {
				return t
			}
			return e.created
		}
		// Kept first: what the default branch saved, then the most recently used.
		// A pull request must not push out the entries of everybody else.
		slices.SortFunc(entries, func(a, b entry) int {
			pa, pb := strings.HasPrefix(a.name, repo+prScope), strings.HasPrefix(b.name, repo+prScope)
			if pa != pb {
				if pa {
					return 1
				}
				return -1
			}
			return lastUse(b).Compare(lastUse(a))
		})
		var size int64
		for _, e := range entries {
			group, _, _ := parseEntry(e.name)
			unused := now.Sub(lastUse(e))
			replaced := newest[group].After(e.created) && now.Sub(newest[group]) > deleteGrace
			if unused > deleteGrace && (unused > maxAge || replaced || size+e.size > maxRepoSize) {
				err := s.remove(ctx, e.name)
				if err == nil {
					res.removed++
					continue
				}
				errs = append(errs, err)
			}
			size += e.size
			kept[usedName(e.name)] = true
			res.kept++
		}
		res.size += size
	}
	for name, t := range used {
		if !kept[name] && now.Sub(t) > deleteGrace {
			errs = append(errs, s.remove(ctx, name))
		}
	}

	var stale []string
	errs = append(errs, s.list(ctx, uploadsDir, func(o minio.ObjectInfo) {
		if now.Sub(o.LastModified) > uploadMaxAge {
			stale = append(stale, o.Key)
		}
	}))
	for _, name := range stale {
		u, err := s.upload(ctx, name)
		if err == nil {
			err = s.drop(ctx, name, u)
		}
		if !errors.Is(err, errNotFound) {
			errs = append(errs, err)
		}
	}
	return res, errors.Join(errs...)
}
