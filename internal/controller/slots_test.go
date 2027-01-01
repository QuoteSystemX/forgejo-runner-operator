package controller

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	actionsv1alpha1 "github.com/duchaineo1/forgejo-runner-operator/api/v1alpha1"
	"github.com/duchaineo1/forgejo-runner-operator/internal/forgejo"
)

func sharingSet(name string, maxRunners, size int32) actionsv1alpha1.RunnerScaleSet {
	return actionsv1alpha1.RunnerScaleSet{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: actionsv1alpha1.RunnerScaleSetSpec{
			MaxRunners: maxRunners, SlotSharing: &actionsv1alpha1.SlotSharing{Group: "node", RunnerSize: size},
		},
	}
}

func TestGrant(t *testing.T) {
	small, big := sharingSet("small", 2, 1), sharingSet("big", 1, 4)
	busy := sharingSet("big", 1, 4)
	busy.Status.CurrentRunners = 2
	for name, tc := range map[string]struct {
		self, other   actionsv1alpha1.RunnerScaleSet
		otherUse      *slotUse
		runners, want int
		limit         int
	}{
		"borrows all that is free":            {small, big, &slotUse{}, 2, 9, 6},
		"takes only what it wants":            {small, big, &slotUse{}, 2, 3, 3},
		"gets nothing while the other works":  {small, big, &slotUse{runners: 1, want: 1}, 2, 9, 2},
		"gets nothing the other wants":        {small, big, &slotUse{want: 1}, 2, 9, 2},
		"has to give back":                    {small, big, &slotUse{want: 1}, 6, 9, 2},
		"waits for the other's first poll":    {small, big, nil, 0, 9, 2},
		"the other runs as the status says":   {small, busy, nil, 0, 9, 0},
		"a big runner needs four small slots": {big, small, &slotUse{}, 1, 2, 1},
		"its own slot is lent":                {big, small, &slotUse{runners: 3, want: 9}, 0, 1, 0},
		"its own slot is back":                {big, small, &slotUse{runners: 2, want: 9}, 0, 1, 1},
		"keeps what it has of its own":        {small, big, &slotUse{runners: 2, want: 2}, 2, 2, 2},
	} {
		var l slotLedger
		if tc.otherUse != nil {
			l.sets = map[types.NamespacedName]slotUse{client.ObjectKeyFromObject(&tc.other): *tc.otherUse}
		}
		got := l.grant([]actionsv1alpha1.RunnerScaleSet{tc.self, tc.other}, tc.runners, tc.want)
		if got != tc.limit {
			t.Errorf("%s: limit = %d, want %d", name, got, tc.limit)
		}
	}
}

// Both sets poll at once: the second one counts what the first one may start.
func TestGrantCountsRunnersBeforeTheyExist(t *testing.T) {
	small, big := sharingSet("small", 2, 1), sharingSet("big", 1, 4)
	var l slotLedger
	l.grant([]actionsv1alpha1.RunnerScaleSet{big, small}, 0, 0)
	if got := l.grant([]actionsv1alpha1.RunnerScaleSet{small, big}, 0, 9); got != 6 {
		t.Fatalf("limit of small = %d, want all 6", got)
	}
	if got := l.grant([]actionsv1alpha1.RunnerScaleSet{big, small}, 0, 1); got != 0 {
		t.Errorf("limit of big = %d, want 0: small may start 6 runners", got)
	}
}

// Sets poll in any order, jobs come and go: the group never takes more room
// than all its sets have, and a set always gets its own share back.
func TestSlotSharingKeepsTheTotal(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	sets := []actionsv1alpha1.RunnerScaleSet{sharingSet("a", 3, 1), sharingSet("b", 2, 3), sharingSet("c", 1, 5)}
	const room = 3*1 + 2*3 + 1*5
	runners, jobs := make([]int, len(sets)), make([]int, len(sets))
	var l slotLedger
	borrowed := 0
	poll := func(i int) {
		group := slices.Concat(sets[i:i+1], sets[:i], sets[i+1:])
		limit := l.grant(group, runners[i], runners[i]+jobs[i])
		started := min(max(limit-runners[i], 0), jobs[i])
		runners[i] += started
		jobs[i] -= started
		borrowed += max(runners[i]-int(sets[i].Spec.MaxRunners), 0)
	}
	used := func() (n int) {
		for i := range sets {
			n += runners[i] * runnerSize(&sets[i])
		}
		return n
	}
	for range 20000 {
		i := rnd.IntN(len(sets))
		switch rnd.IntN(4) {
		case 0:
			jobs[i] += rnd.IntN(4)
		case 1:
			runners[i] -= rnd.IntN(runners[i] + 1)
		default:
			poll(i)
		}
		if used() > room {
			t.Fatalf("runners %v take %d, more than %d", runners, used(), room)
		}
	}
	if borrowed == 0 {
		t.Error("nobody ever borrowed a slot")
	}

	// Everybody wants more than there is, and jobs end one by one.
	for i := range jobs {
		jobs[i] = 1000
	}
	for range 200 {
		i := rnd.IntN(len(sets))
		if runners[i] > int(sets[i].Spec.MaxRunners) {
			runners[i]--
		}
		poll(i)
	}
	if !slices.Equal(runners, []int{3, 2, 1}) {
		t.Errorf("runners = %v, want everybody at their own maxRunners", runners)
	}
}

func TestPlanScaleGivesBorrowedSlotsBack(t *testing.T) {
	held := onlineFor(1, "held", time.Minute)
	runners := []*actionsv1alpha1.EphemeralRunner{
		held,
		onlineIdle("idle", "h", actionsv1alpha1.EphemeralRunnerRegistered),
		runnerFor("busy", "busy", "h", actionsv1alpha1.EphemeralRunnerRunning, time.Minute),
	}
	jobs := []forgejo.Job{waitingJob(1, "held")}
	for limit, want := range map[int]struct{ release, retire int }{3: {0, 0}, 2: {1, 0}, 1: {1, 1}, 0: {1, 1}} {
		grant := func(runners, wanted int) int {
			if runners != 3 || wanted != 3 {
				t.Errorf("grant(%d, %d), want (3, 3)", runners, wanted)
			}
			return limit
		}
		p := planScale(jobs, runners, nil, 1, 1, grant, "h", time.Time{}, planNow)
		if len(p.Release) != want.release || len(p.Retire) != want.retire || p.NewIdle != 0 {
			t.Errorf("limit %d: Release = %v, Retire = %v, NewIdle = %d, want %+v",
				limit, names(p.Release), names(p.Retire), p.NewIdle, want)
		}
	}
}

func TestPlanScaleBorrowsOnlyForJobs(t *testing.T) {
	var wanted int
	grant := func(_, want int) int { wanted = want; return want }
	p := planScale([]forgejo.Job{waitingJob(1, "a"), waitingJob(2, "b"), waitingJob(3, "c")}, nil, nil, 1, 2, grant,
		"h", time.Time{}, planNow)
	if wanted != 3 || len(p.BindJobs) != 3 || p.NewIdle != 0 {
		t.Errorf("asked for %d, BindJobs = %v, NewIdle = %d, want 3 jobs and no idle runner", wanted, handles(p.BindJobs), p.NewIdle)
	}
	p = planScale([]forgejo.Job{waitingJob(1, "a")}, nil, nil, 1, 2, grant, "h", time.Time{}, planNow)
	if wanted != 2 || p.NewIdle != 1 {
		t.Errorf("asked for %d, NewIdle = %d, want 2 and the idle runner", wanted, p.NewIdle)
	}
}
