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

package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/cacheserver"
)

// One cache server (internal/cacheserver) serves actions/cache to the runners
// of all scale sets. Every runner still runs its cache proxy, which jobs talk
// to; the proxy signs each request with the repository it comes from. Job steps
// must not get the secret it signs with: docs/cache.md says when that holds.
const (
	// CacheKeySecretKey is the key of the cache key in its Secret.
	CacheKeySecretKey = "key" // #nosec G101 -- a key name

	// SecretKeyCacheSecret is the secret a runner signs cache requests with,
	// in its credentials Secret.
	SecretKeyCacheSecret = "cache-secret" // #nosec G101 -- a key name

	cacheKeyBytes = 32
)

// errInvalidConfig marks a runner config the operator cannot work with.
// Retrying doesn't help, so the runner fails.
var errInvalidConfig = errors.New("invalid runner config")

func parseRunnerConfig(config string) (map[string]any, error) {
	cfg := map[string]any{}
	if err := yaml.Unmarshal([]byte(config), &cfg); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidConfig, err)
	}
	if cfg == nil {
		cfg = map[string]any{}
	}
	return cfg, nil
}

// runnerCacheRef returns the cache server for runners made from t, or nil when
// there is none or when their config has its own cache settings.
func runnerCacheRef(serverURL string, t *actionsv1alpha1.RunnerTemplate) *actionsv1alpha1.RunnerCacheRef {
	if serverURL == "" {
		return nil
	}
	// A config that isn't YAML fails the runner later.
	if cfg, err := parseRunnerConfig(t.Config); err != nil || cfg["cache"] != nil {
		return nil
	}
	return &actionsv1alpha1.RunnerCacheRef{URL: serverURL}
}

// runnerConfig returns the forgejo-runner config file: the user's, with the
// cache server filled in. Connection settings come from flags, so the file must
// not hold any.
func runnerConfig(er *actionsv1alpha1.EphemeralRunner) (string, error) {
	cfg, err := parseRunnerConfig(er.Spec.Config)
	if err != nil {
		return "", err
	}
	switch {
	case er.Spec.Cache != nil:
		u, err := url.Parse(er.Spec.Cache.URL)
		if err != nil {
			return "", fmt.Errorf("%w: cache URL: %v", errInvalidConfig, err)
		}
		u.RawQuery = url.Values{cacheserver.TenantParam: {cacheTenant(er)}}.Encode()
		cfg["cache"] = map[string]any{
			"enabled":         true,
			"external_server": u.String(),
			"secret_url":      "file:" + cacheSecretPath(er),
		}
	case cfg["cache"] == nil:
		// The runner's default is a cache of its own, which goes with the pod.
		cfg["cache"] = map[string]any{"enabled": false}
	}
	if _, ok := cfg["log"]; !ok {
		cfg["log"] = map[string]any{"level": "info"}
	}
	out, err := yaml.Marshal(cfg)
	return string(out), err
}

// cacheTenant is taken from what the runner is, not from its spec's cache
// settings: those must not give access to another namespace's entries.
func cacheTenant(er *actionsv1alpha1.EphemeralRunner) string {
	return cacheserver.TenantOf(er.Namespace, er.Spec.Forgejo.URL)
}

// EnsureCacheKey returns the key the runners' cache secrets are derived from,
// and creates its Secret when there is none.
func EnsureCacheKey(ctx context.Context, c client.Client, name types.NamespacedName) ([]byte, error) {
	var secret corev1.Secret
	err := c.Get(ctx, name, &secret)
	if apierrors.IsNotFound(err) {
		b := make([]byte, cacheKeyBytes)
		if _, err := rand.Read(b); err != nil {
			return nil, err
		}
		secret = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name.Name, Namespace: name.Namespace},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{CacheKeySecretKey: []byte(hex.EncodeToString(b))},
		}
		err = c.Create(ctx, &secret)
	}
	if err != nil {
		return nil, fmt.Errorf("cache key Secret %s: %w", name, err)
	}
	key := strings.TrimSpace(string(secret.Data[CacheKeySecretKey]))
	if key == "" {
		return nil, fmt.Errorf("cache key Secret %s has no key %q", name, CacheKeySecretKey)
	}
	return []byte(key), nil
}
