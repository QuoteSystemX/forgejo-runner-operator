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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// All state is in the names of objects under the prefix:
//
//	entries/<tenant>/<repository>/<scope>/<version>/<key>/@<created>-<id>
//	used/<hash of the entry's name>       written when the entry is restored
//	uploads/<id>                          an entry being saved
//
// S3 lists by prefix, which is what restore-keys ask for, so there is no index
// to keep next to the bucket.
const (
	entriesDir = "entries/"
	usedDir    = "used/"
	uploadsDir = "uploads/"

	sharedScope = "shared"
	prScope     = "pr-"

	// MinIO keeps each part of a name in a directory entry of at most 255 bytes.
	keyPartLen = 200
	// S3 allows 1024 bytes; the rest is for the bucket prefix.
	maxObjectName = 900
)

// TenantOf names who shares entries: the scale sets of a namespace that serve
// the same Forgejo.
func TenantOf(namespace, forgejoURL string) string {
	sum := sha256.Sum256([]byte(strings.TrimSuffix(forgejoURL, "/")))
	return namespace + "-" + hex.EncodeToString(sum[:])[:12]
}

// TenantSecret is the secret the runners of a tenant sign their requests with.
// Knowing it says nothing about other tenants' secrets.
func TenantSecret(key []byte, tenant string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(tenant))
	return hex.EncodeToString(mac.Sum(nil))
}

// escape makes s safe in an object name. The escaped form of a prefix of s is
// a prefix of the escaped form of s.
func escape(s string) string {
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "=%02X", c)
		}
	}
	return b.String()
}

func unescape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '=' && i+2 < len(s) {
			if c, err := strconv.ParseUint(s[i+1:i+3], 16, 8); err == nil {
				b.WriteByte(byte(c))
				i += 2
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// keyPath is a cache key as a part of an object name, cut where MinIO needs it.
// The letter in front keeps parts such as ".." out.
func keyPath(key string) string {
	s := escape(key)
	var b strings.Builder
	for len(s) > keyPartLen {
		b.WriteString("k" + s[:keyPartLen] + "/")
		s = s[keyPartLen:]
	}
	b.WriteString("k" + s)
	return b.String()
}

func keyFromPath(p string) string {
	return unescape(strings.ReplaceAll(strings.TrimPrefix(p, "k"), "/k", ""))
}

// repoDir holds the entries of one repository.
func (c *caller) repoDir() string {
	return entriesDir + c.tenant + "/" + escape(c.repo) + "/"
}

func (c *caller) scope() string {
	if c.isolation == "" {
		return sharedScope
	}
	return prScope + escape(c.isolation)
}

// readScopes are the scopes the caller may restore from, best first.
func (c *caller) readScopes() []string {
	if s := c.scope(); s != sharedScope {
		return []string{s, sharedScope}
	}
	return []string{sharedScope}
}

func (c *caller) versionDir(scope, version string) string {
	// The version is a hash already, but one the client chooses.
	sum := sha256.Sum256([]byte(version))
	return c.repoDir() + scope + "/" + hex.EncodeToString(sum[:])[:32] + "/"
}

func newEntryName(dir, key string, id uint64, now time.Time) string {
	return fmt.Sprintf("%s%s/@%013d-%d", dir, keyPath(key), now.UnixMilli(), id)
}

// entry is a saved cache entry, as its object name tells.
type entry struct {
	name    string
	size    int64
	created time.Time
}

// parseEntry splits name into its directory with the key, and its creation time.
func parseEntry(name string) (group string, created time.Time, ok bool) {
	i := strings.LastIndex(name, "/@")
	if i < 0 {
		return "", time.Time{}, false
	}
	ms, _, _ := strings.Cut(name[i+2:], "-")
	n, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return "", time.Time{}, false
	}
	return name[:i], time.UnixMilli(n), true
}

// usedName is the object whose age tells when an entry was last restored.
func usedName(entry string) string {
	sum := sha256.Sum256([]byte(entry))
	return usedDir + hex.EncodeToString(sum[:])
}
