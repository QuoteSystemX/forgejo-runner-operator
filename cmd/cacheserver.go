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

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/duchaineo1/forgejo-runner-operator/internal/cacheserver"
)

// cacheShutdownTimeout lets running transfers finish.
const cacheShutdownTimeout = 25 * time.Second

// runCacheServer is "manager cache-server": the actions/cache server of all
// runners. It runs in its own pod, without access to the Kubernetes API.
func runCacheServer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("cache-server", flag.ExitOnError)
	o := cacheserver.Options{}
	addr := fs.String("bind-address", ":4000", "The address to listen on.")
	metricsAddr := fs.String("metrics-bind-address", ":8080", "The address to serve Prometheus metrics on.")
	keyFile := fs.String("key-file", "", "The file with the key runners' secrets are derived from.")
	fs.StringVar(&o.S3.Endpoint, "s3-endpoint", "", "The URL of the S3 server.")
	fs.StringVar(&o.S3.Region, "s3-region", "", "The region of the bucket.")
	fs.StringVar(&o.S3.Bucket, "s3-bucket", "", "The bucket. It must exist.")
	fs.StringVar(&o.S3.Prefix, "s3-prefix", "", "Where in the bucket entries are kept.")
	fs.DurationVar(&o.MaxAge, "max-age", 7*24*time.Hour, "Remove entries nobody restored for this long.")
	maxRepoSize := resource.MustParse("10Gi")
	fs.Func("max-repository-size", "How much one repository may keep (default 10Gi).", func(s string) (err error) {
		maxRepoSize, err = resource.ParseQuantity(s)
		return err
	})
	logOptions := zap.Options{}
	logOptions.BindFlags(fs)
	_ = fs.Parse(args) // exits on an error
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logOptions)))
	o.MaxRepoSize = maxRepoSize.Value()
	o.Log = ctrl.Log.WithName("cache-server")

	key, err := os.ReadFile(*keyFile)
	if err != nil {
		return fmt.Errorf("reading the key: %w", err)
	}
	o.Key = bytes.TrimSpace(key)
	s, err := cacheserver.New(o)
	if err != nil {
		return err
	}

	// No limit on whole requests: entries are large.
	server := &http.Server{
		Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	metrics := http.NewServeMux()
	metrics.Handle("GET /metrics", s.Metrics())
	// A port of its own, which jobs don't reach.
	metricsServer := &http.Server{Addr: *metricsAddr, Handler: metrics, ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 2)
	go func() { failed <- server.ListenAndServe() }()
	go func() { failed <- metricsServer.ListenAndServe() }()
	go s.Sweep(ctx)
	o.Log.Info("serving", "address", *addr)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(stop); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}
