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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
)

var testCacheRef = &actionsv1alpha1.RunnerCacheRef{URL: "http://cache.operator.svc:4000"}

func TestRunnerCacheRef(t *testing.T) {
	const server = "http://cache.operator.svc:4000"
	for config, want := range map[string]bool{
		"":                             true,
		"runner:\n  timeout: 3h\n":     true,
		"cache:\n  enabled: false\n":   false,
		"cache:\n  proxy_port: 4001\n": false,
		"runner: [unclosed":            false,
	} {
		ref := runnerCacheRef(server, &actionsv1alpha1.RunnerTemplate{Config: config})
		if (ref != nil) != want {
			t.Errorf("config %q uses the cache server: %v, want %v", config, ref != nil, want)
		}
	}
	if runnerCacheRef("", &actionsv1alpha1.RunnerTemplate{}) != nil {
		t.Error("there is no cache server to use")
	}
}

func TestRunnerConfig(t *testing.T) {
	config := func(user string, ref *actionsv1alpha1.RunnerCacheRef) (map[string]any, error) {
		er := testRunner()
		er.Namespace = "ci"
		er.Spec.Config, er.Spec.Cache = user, ref
		out, err := runnerConfig(er)
		if err != nil {
			return nil, err
		}
		cfg := map[string]any{}
		if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
			t.Fatalf("output is not YAML: %v\n%s", err, out)
		}
		return cfg, nil
	}

	cfg, err := config("runner:\n  timeout: 3h\nlog:\n  level: debug\n", testCacheRef)
	if err != nil {
		t.Fatal(err)
	}
	if cfg["runner"].(map[string]any)["timeout"] != "3h" || cfg["log"].(map[string]any)["level"] != "debug" {
		t.Errorf("user settings lost: %v", cfg)
	}
	cache := cfg["cache"].(map[string]any)
	server, _ := cache["external_server"].(string)
	if cache["enabled"] != true || !strings.HasPrefix(server, "http://cache.operator.svc:4000?tenant=ci-") ||
		cache["secret_url"] != "file:/run/forgejo-runner/cache-secret" {
		t.Errorf("cache section = %v", cache)
	}

	cfg, err = config("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg["cache"].(map[string]any)["enabled"] != false || cfg["log"] == nil {
		t.Errorf("without a cache server the runner must not start its own: %v", cfg)
	}

	cfg, err = config("cache:\n  external_server: http://elsewhere/\n", nil)
	if err != nil {
		t.Fatal(err)
	}
	if own := cfg["cache"].(map[string]any); len(own) != 1 || own["external_server"] != "http://elsewhere/" {
		t.Errorf("the user's cache section changed: %v", own)
	}

	if _, err = config("runner: [unclosed", nil); !errors.Is(err, errInvalidConfig) {
		t.Errorf("err = %v, want errInvalidConfig", err)
	}
}

func TestTemplateHashWithCache(t *testing.T) {
	tmpl := &actionsv1alpha1.RunnerTemplate{Labels: []string{"docker:docker://node:24"}}
	b, _ := json.Marshal(tmpl)
	sum := sha256.Sum256(b)
	if got, want := templateHash(tmpl, nil), hex.EncodeToString(sum[:])[:10]; got != want {
		t.Errorf("hash without cache changed: %s, want %s (it would replace every idle runner on upgrade)", got, want)
	}
	if templateHash(tmpl, nil) == templateHash(tmpl, testCacheRef) {
		t.Error("turning the cache on must change the hash, so idle runners pick it up")
	}
}
