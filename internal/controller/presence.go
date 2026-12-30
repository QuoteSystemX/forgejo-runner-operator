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
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

const (
	// presenceInterval is how often a scale set's entry reports to Forgejo,
	// which takes a runner for offline after a minute of silence.
	presenceInterval = 20 * time.Second

	// presenceTimeout keeps a hanging report from holding up the scale sets.
	presenceTimeout = 5 * time.Second

	// presenceBackoff is the wait after Forgejo refused a brand-new entry.
	// Forgejo keeps a row for every runner ever registered, so registering
	// again and again would fill its database.
	presenceBackoff = 10 * time.Minute

	// presenceVersion is what Forgejo shows as the entry's runner version.
	presenceVersion = "forgejo-runner-operator"
)

// presenceTracker keeps one registered runner per scale set online in Forgejo.
// It has the set's labels and never asks for a job. Without it, Forgejo marks
// workflows with "No matching online runner with label" whenever the set has
// no runner.
//
// The credentials are kept in memory only. A new operator process registers a
// new entry, and the orphan sweep deletes the old one.
type presenceTracker struct {
	// A mutex, because the reconciles of different scale sets share the map. It
	// is not held during calls to Forgejo: a scale set is reconciled by one
	// worker at a time.
	mu      sync.Mutex
	entries map[types.NamespacedName]*presence
}

type presence struct {
	fc    *forgejo.Client
	url   string
	scope forgejo.Scope
	name  string
	reg   *forgejo.Registration // nil until registered
	// accepted is whether Forgejo has taken a report of reg.
	accepted bool
	// failed is whether the last report got no usable answer.
	failed bool
	next   time.Time
}

// keepOnline registers the scale set's entry if needed and reports it online,
// at most once every presenceInterval. It returns the entry's runner ID, or 0.
// Failures are only logged: runners start without the entry too.
func (t *presenceTracker) keepOnline(
	ctx context.Context, fc *forgejo.Client, rss *actionsv1alpha1.RunnerScaleSet, names []string, now time.Time,
) int64 {
	log := logf.FromContext(ctx)
	p := t.entry(types.NamespacedName{Namespace: rss.Namespace, Name: rss.Name})
	url, scope := rss.Spec.Forgejo.URL, forgejoScope(rss.Spec.Forgejo.Scope)
	// Forgejo has no field for how many jobs a runner can take, and no call to
	// rename one: a new maximum means a new entry.
	name := fmt.Sprintf("%s (max %d)", rss.Name, rss.Spec.MaxRunners)
	if p.url != url || p.scope != scope || p.name != name {
		if p.reg != nil {
			if err := p.fc.DeleteRunner(ctx, p.scope, p.reg.ID); err != nil {
				log.Info("the scale set's previous online entry is still in Forgejo", "runnerId", p.reg.ID, "cause", err.Error())
			}
		}
		*p = presence{url: url, scope: scope, name: name}
	}
	p.fc = fc

	if !now.Before(p.next) {
		if err := p.report(ctx, rss, names, now); err != nil {
			log.Info("the scale set's labels may show as offline in Forgejo, will retry", "cause", err.Error())
		}
	}
	if p.reg == nil {
		return 0
	}
	return p.reg.ID
}

func (p *presence) report(
	ctx context.Context, rss *actionsv1alpha1.RunnerScaleSet, names []string, now time.Time,
) error {
	p.next = now.Add(presenceInterval)
	if p.reg == nil {
		reg, err := p.fc.RegisterRunner(ctx, p.scope, p.name, runnerDescription(rss.Namespace, rss.Name), false)
		if err != nil {
			return err
		}
		p.reg, p.accepted = reg, false
	}
	declareCtx, cancel := context.WithTimeout(ctx, presenceTimeout)
	defer cancel()
	err := p.fc.DeclareRunner(declareCtx, p.reg, presenceVersion, names)
	switch {
	case err == nil:
		p.accepted, p.failed = true, false
	case forgejo.IsUnauthorized(err):
		// Someone deleted the entry in Forgejo, or it never got through. The next
		// report registers a new one, so make sure that this one is gone.
		if !p.accepted {
			p.next = now.Add(presenceBackoff)
		}
		if delErr := p.fc.DeleteRunner(ctx, p.scope, p.reg.ID); delErr != nil {
			return delErr
		}
		p.reg = nil
	default:
		if !p.failed {
			p.next = now // the next poll tries again, once
		}
		p.failed = true
	}
	return err
}

// forget deletes the entry of a deleted scale set from Forgejo. On an error it
// is kept, to be tried again.
func (t *presenceTracker) forget(ctx context.Context, key types.NamespacedName) error {
	t.mu.Lock()
	p := t.entries[key]
	t.mu.Unlock()
	if p == nil {
		return nil
	}
	if p.reg != nil {
		if err := p.fc.DeleteRunner(ctx, p.scope, p.reg.ID); err != nil {
			return err
		}
	}
	t.mu.Lock()
	delete(t.entries, key)
	t.mu.Unlock()
	return nil
}

func (t *presenceTracker) entry(key types.NamespacedName) *presence {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = map[types.NamespacedName]*presence{}
	}
	if t.entries[key] == nil {
		t.entries[key] = &presence{}
	}
	return t.entries[key]
}
