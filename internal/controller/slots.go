package controller

import (
	"cmp"
	"context"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
)

// slotLedger knows how many runners each scale set of a slot sharing group has
// and wants. Sets poll at the same time, and the cluster's objects show late what
// another one has just started, so they have to agree here.
//
// The zero value is ready to use.
type slotLedger struct {
	// Lending reads and changes the entries of several sets at once, which
	// neither atomics nor a concurrent map can do.
	mu   sync.Mutex
	sets map[types.NamespacedName]slotUse
}

// slotUse is what one scale set had at its last poll.
type slotUse struct {
	runners int // that it has or may start
	want    int // that it would have if there were no limit
}

// slotGrant returns what planScale asks for the limit of rss, nil if it shares
// no slots.
func (r *RunnerScaleSetReconciler) slotGrant(
	ctx context.Context, rss *actionsv1alpha1.RunnerScaleSet,
) (func(runners, want int) int, error) {
	if rss.Spec.SlotSharing == nil {
		// What it had would be out of date once it shares again.
		r.slots.forget(client.ObjectKeyFromObject(rss))
		return nil, nil
	}
	var all actionsv1alpha1.RunnerScaleSetList
	if err := r.List(ctx, &all, client.InNamespace(rss.Namespace)); err != nil {
		return nil, fmt.Errorf("listing the scale sets that share slots: %w", err)
	}
	group := []actionsv1alpha1.RunnerScaleSet{*rss}
	for _, other := range all.Items {
		if s := other.Spec.SlotSharing; other.Name != rss.Name && other.DeletionTimestamp.IsZero() &&
			s != nil && s.Group == rss.Spec.SlotSharing.Group {
			group = append(group, other)
		}
	}
	return func(runners, want int) int { return r.slots.grant(group, runners, want) }, nil
}

func runnerSize(rss *actionsv1alpha1.RunnerScaleSet) int {
	return int(cmp.Or(rss.Spec.SlotSharing.RunnerSize, 1))
}

// grant returns how many runners the first set of group, which has runners and
// wants want, may have. Up to its maxRunners it only waits for what others have
// borrowed. Beyond that it gets what no other set wants for itself, so the limit
// can also be lower than what it has.
func (l *slotLedger) grant(group []actionsv1alpha1.RunnerScaleSet, runners, want int) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	self := &group[0]
	room, reserved := int(self.Spec.MaxRunners)*runnerSize(self), 0
	for i := range group[1:] {
		other := &group[1+i]
		maxRunners, size := int(other.Spec.MaxRunners), runnerSize(other)
		use, known := l.sets[client.ObjectKeyFromObject(other)]
		if !known {
			// Not polled since the operator started: it may have them all.
			use.runners = max(maxRunners, int(other.Status.CurrentRunners))
		}
		room += (maxRunners - use.runners) * size
		reserved += max(min(use.want, maxRunners)-use.runners, 0) * size
	}

	own := min(want, int(self.Spec.MaxRunners))
	limit := max(min(own, room/runnerSize(self)), min(runners, int(self.Spec.MaxRunners)))
	if want > own {
		limit = max(limit, min(want, (room-reserved)/runnerSize(self)))
	}
	if l.sets == nil {
		l.sets = map[types.NamespacedName]slotUse{}
	}
	l.sets[client.ObjectKeyFromObject(self)] = slotUse{runners: max(limit, runners), want: want}
	return limit
}

// settle records how many runners a set has that could not be polled.
func (l *slotLedger) settle(key types.NamespacedName, runners int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if use, ok := l.sets[key]; ok {
		use.runners = runners
		l.sets[key] = use
	}
}

func (l *slotLedger) forget(key types.NamespacedName) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.sets, key)
}
