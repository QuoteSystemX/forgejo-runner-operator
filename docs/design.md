# Design

Status: implemented, and tested against Forgejo 15 and 17 with runner 13.3.0. Open questions are at the end.

## Goal

Run Forgejo Actions jobs on Kubernetes the way
[ARC](https://github.com/actions/actions-runner-controller) runs GitHub
Actions jobs: one fresh pod per job, scaled from the job queue (to zero when
idle), with no long-lived credentials in the runner pods.

## What Forgejo gives us (>= 15.0, runner >= 12.8)

| Need | Forgejo |
|---|---|
| Know what work is queued | `GET {scope}/actions/runners/jobs?labels=a,b`: active jobs with `handle`, `runs_on`, `status` |
| Get runner credentials without the CLI | `POST {scope}/actions/runners` `{"name","ephemeral":true}` → `{id, uuid, token}` |
| A runner that does one job and leaves | `forgejo-runner one-job` (`daemon` refuses ephemeral registrations) |
| Bind a runner to one job | `one-job --handle <handle> --wait`: Forgejo gives that job attempt or nothing |
| Clean up | `DELETE {scope}/actions/runners/{id}` (soft delete); ephemeral runners are deleted by Forgejo after their job |

`{scope}` is `/admin`, `/orgs/{org}`, `/user` or `/repos/{owner}/{repo}`.

How this differs from GitHub, and what it changes in the design:

- **No message queue or long-poll session.** ARC runs a listener pod per scale
  set because GitHub hands out jobs through a session-based message queue.
  Forgejo only has a list endpoint, so the controller polls it itself and
  there is no listener pod. One fewer moving part and one fewer place holding
  the token.
- **Jobs can be bound to runners.** GitHub picks which runner gets a job.
  With `--handle`, we decide: each EphemeralRunner is created *for* a
  specific job attempt. That avoids the label-superset race (a `[docker, gpu]`
  runner stealing a `[docker]` job and leaving the gpu job stranded).
- **"waiting" does not mean runnable.** A job held back by a concurrency
  group still shows as `waiting`, and nothing in the API tells it apart. The
  only way to know is to ask for the job, so its runner uses `--wait` and sits
  idle until Forgejo releases the job. It gives its slot up when another job
  needs it (see [Held jobs](#held-jobs)).
- **No Kubernetes-native job executor.** forgejo-runner runs job containers
  through a Docker API. It has no equivalent of ARC's container hooks (one
  pod per job container). Its plug-in interface for that (13.1)
  is experimental and not used yet, so it's DinD or host mode.

## Resources

```
RunnerScaleSet  (user-facing)                          ─┐
  forgejo url / scope / token secret, labels,           │ polls {scope}/actions/runners/jobs
  min/max runners, containerMode, pod template          │ every pollInterval
        │ owns                                         ─┘
        ▼
EphemeralRunner (one per job, operator-managed)        ── POST {scope}/actions/runners (ephemeral)
  jobHandle, templateHash                                 → Secret {uuid, token}
        │ owns                                            → Pod
        ▼
Pod: runner (forgejo-runner one-job --handle H --wait)
     + dind native sidecar (DinD mode)
```

There is deliberately no middle layer like ARC's EphemeralRunnerSet. There,
it exists to roll template changes out across long-lived runners. Here every
runner lives for one job, so a `templateHash` on each EphemeralRunner is
enough: busy runners finish on the old template, and idle ones with a stale
hash are replaced.

### RunnerScaleSet controller

Each `pollInterval`:

1. List active jobs at the scope, filtered by the set's label names. Forgejo
   returns only jobs whose every `runs_on` label is in the list, and the
   controller checks again. "Active" means waiting *or* running: a running
   job stays in the list with its `task_id`.
2. Desired = one EphemeralRunner per `waiting` job handle that does not
   already have one, plus enough idle (handle-less) runners to reach
   `minRunners`. A new job goes to an idle runner if there is one (see
   [Idle runners](#idle-runners)). The total is capped at `maxRunners`, or by what the sets of a
   [slot sharing](runnerscaleset.md#shared-slots) group agree on in memory:
   they poll at the same time, and the cache shows late what another one has
   just started. A free slot goes to a job of the highest
   [priority](runnerscaleset.md#priorities), among those to the repository with
   the fewest runners in the set, and there to its oldest job.
   Every 10 minutes, one job that others of a higher priority pass over goes first.
   Jobs known to be [held](#held-jobs) come after all others, except the one
   being tried again.
3. Create the missing EphemeralRunners. Delete finished ones (Failed ones
   an hour after they got their job, so they can be inspected, or a minute after
   that while their job still waits, so that it gets a new runner). Of the
   failed idle runners only the newest is kept, and the next one starts no
   sooner than a minute after it did.
   Delete idle runners with a stale `templateHash`, and those above
   `minRunners`.
4. A bound runner whose job is no longer waiting, and which hasn't reported
   running it, may have lost it (cancelled, for example).
   Forgejo hands a job over before the runner's status catches up: in
   testing, jobs showed `running` while their runners still said
   `Registered`. So 30 seconds after the job stopped waiting, the controller asks Forgejo for
   the runner's status and deletes it only if it isn't `active`.
5. Read which jobs of the active [runs](#runs) need others.
6. Write counts, the queue and a `Ready` condition to status. A 403 from Forgejo comes
   with a hint about scope ownership.

Runner names are deterministic: `{set}-{hash of the job handle}` for bound
runners, `{set}-idle-{n}` for idle ones. A reconcile working from a stale
cache can then not create a second runner for the same job: the create fails
with AlreadyExists. That is also why set names are limited to 46 characters
(runner names are used as label values, at most 63).

Status is written with a merge patch. The controller is its only writer, and
EphemeralRunner events requeue the set often, so updates with optimistic
locking mostly produced conflicts.

### Held jobs

A bound runner that has been online for 10 seconds and still has no job is
waiting for a job Forgejo holds back. (The EphemeralRunner controller records
in the `WaitingForJob` condition when the runner came online.) What happens to
it depends on whether anyone needs its slot:

- **No other job does:** it stays, and starts the job the moment Forgejo releases it.
- **Another job has no slot:** the scale set deletes as many of these runners as
  there are jobs without a slot, those of the newest jobs first.

A held job without a runner gets one again when there is a slot nobody else
needs. While there is none, the scale set can't see that the job was released,
so it tries:

- when an earlier run of the same repository finishes, which is what releases a
  job, its oldest held job queues like any other job again (Forgejo 16 and
  newer: 15 doesn't tell which run a job belongs to);
- otherwise one held job at a time, the one tried longest ago, a minute after the
  last try. The run it waits for may have no jobs this scale set can see. If
  runners of other held jobs fill the set, one of them makes room.

So when a run this scale set can't see holds the group, or on Forgejo 15, a
released job waits for its turn among the held jobs without a runner. A turn
takes a minute, or the time a pod needs to start when that is longer. As long as there are any, the tries cost about one runner a minute, and
none once every held job has a runner.

This is kept in memory. After a restart of the operator, held jobs are found
again by trying them.

Between the poll that shows the job waiting and the removal of its runner,
Forgejo can hand the job over. The runner is deregistered first, right after the
poll, which leaves a fraction of a second. A job caught in it never runs, and
Forgejo fails it once it counts as a zombie task (10 minutes by default).

### Runs

The list of active jobs doesn't say which workflow a job belongs to, and leaves out
the jobs that need others. Both come from
`GET /repos/{owner}/{repo}/actions/runs/{id}` and its `/jobs`, which need
`read:repository`. The repository's name is only in the job's `html_url`.

Scale sets of one namespace with the same `spec.forgejo` share what they read, because a
job of one set often needs one of another set. A run is kept while any of
them has active jobs of it. Rules that need the run are the only ones that make
the scaling wait for these requests; the blocked jobs are read after the
runners are created. One poll reads at most 10 runs of each kind, for at most 5 seconds,
those it knows nothing of first. A run that can't be read is left alone for a minute.
While none could ever be read, that goes for all of them: then it is the token.

#### Idle runners

A runner without a handle would take any job its labels can serve, and the
operator would learn which one only afterwards, if at all. Priorities, held jobs
and [lost jobs](runnerscaleset.md#lost-jobs) would not work for it. So the pod of an
idle runner starts everything but the runner itself. It waits for an annotation
with the job handle, which it sees as a file, and then starts `one-job` like any
other runner. The kubelet writes a changed annotation to the file at once (0.3
to 0.5 seconds on a test cluster).

The scale set controller gives out the job by writing it to the spec of the
EphemeralRunner, with optimistic locking, so that a runner gets one job only. It
remembers whom it gave the job to until the cache shows it, so that a job gets
one runner only. The EphemeralRunner controller passes it on to the pod.

### EphemeralRunner controller

1. Register an ephemeral runner (named after the EphemeralRunner), store `uuid` and
   `token` in a Secret owned by the EphemeralRunner, and record `runnerId`.
2. Create the pod: the user's template merged with the operator's `runner`
   container (`one-job --handle --wait`, labels, token from the Secret) and,
   in DinD mode, a `docker:dind` native sidecar, in its own user namespace with `dind.rootless`.
   `restartPolicy: Never`. Since the sidecar is native, it stops when the
   runner exits, so the pod completes without `shareProcessNamespace` hacks.
3. Track the phase from the pod and from Forgejo's runner status
   (`idle` → Registered, `active` → Running).
4. When the pod finishes: Succeeded or Failed. When Forgejo has already
   removed the runner (job finished or cancelled): Succeeded at once, because
   a runner removed on cancel would run its job to the end. That pod is deleted with
   a grace period of 10 seconds: a stopped runner spends the rest of a longer one
   on sending a log Forgejo refuses. A pod whose runner has not started after `podStartTimeout`
   is deleted and its runner Failed. The scale set deletes finished
   runners (Failed ones after an hour). A finalizer `DELETE`s the Forgejo registration in case the runner
   never ran a job (Forgejo only removes ephemeral runners that did).
5. With `rerunLostJobs`, a runner that failed while its job ran, or whose pod was being
   deleted or evicted when it ended, gets the condition `JobRerun: Pending` in the same update
   as its final phase, and the scale set keeps it until the condition is settled. Forgejo
   starts only ended jobs again, and would notice a vanished runner after 10 minutes, so the
   operator first ends the task as failed with the runner's own credentials. A job whose
   handle has changed was already started again, so a repeated request can't start it twice.

### Replicas

One replica at a time does the work, elected through a Lease; the others
wait. Nothing is handed over: runner names, registrations and
phases are in the cluster, and a new leader starts as after a restart. The leader
gives up the Lease when it is stopped, so a planned takeover takes about 2
seconds. After a crash the Lease has to run out first (15 seconds).

### Load

Each controller has 10 workers, and one object is never handled by two at once. A call to a
silent Forgejo holds its worker for up to 30 seconds, so a few sets or runners on such a
Forgejo don't hold up the rest, but many of them still can.

Measured with one replica and Forgejo on the same 4 CPUs: 100 jobs of 5 seconds on
`maxRunners: 30` finish in 47 seconds, and the operator uses 3.4 CPU seconds and
62 MiB. The limit is then Forgejo and the node, not the operator.

### Memory

The manager's cache holds only objects with the scale-set label, so memory
follows the number of runners, not the size of the cluster. The user's Secrets
and ConfigMaps (token, CA bundle) have no such label and are read from the API
server each time.

### Labels online without a runner

Forgejo shows "No matching online runner with label" for a workflow when no
runner with its label called in during the last minute. A set at zero runners has
none, so the scale set controller registers one permanent runner per set and calls
`Declare` for it every 20 seconds. `Declare` sets the labels and marks the runner
as online; Forgejo gives out jobs only in `FetchTask`, which the entry never
calls.

Its credentials stay in memory. They would be worth a Secret only to keep the
entry across restarts, and replacing it is simpler: the new process registers its
own entry, and the orphan sweep of its first poll deletes the old one.

### Orphan sweep

Every runner the operator registers carries a description marker
(`managed-by=forgejo-runner-operator/{namespace}/{scaleset}`). On a slower
interval (10 minutes), the scale set controller lists `visible=false`
runners at its scope and deletes those carrying its marker whose name
matches no EphemeralRunner, except the set's own online entry. This covers runners leaked by crashes between
register and status write. A runner is named after its EphemeralRunner, which
exists before the runner is registered, so a registration in progress is never
swept.

### Cache

`manager cache-server` serves `actions/cache` to the runners of all scale sets
and keeps the entries in S3. ARC has no such part because GitHub's own service
does this. It is our own server because forgejo-runner's needs a disk and an
embedded database, so it would be one pod with one volume. It runs in a pod of
its own, next to the operator but not in its process: jobs send it whatever
they like, and the operator may read Secrets and create pods. The pod has no
Kubernetes token.

Runners keep running their cache proxy, which job containers talk to. Pointed
at the server with `cache.external_server`, the proxy signs every request with
the repository of the job (an HMAC keyed by a shared secret). Pull request runs
write under their own isolation key.

The secret differs per tenant, a namespace and a Forgejo URL. It is an HMAC of
the tenant's name under one key, which only the operator and the server hold,
so the server needs no list of tenants. The runner's URL names its tenant in a
query parameter, which the proxy keeps. The EphemeralRunner controller takes
the tenant from the runner's own namespace, not from a setting, and puts the
secret into the runner's credentials Secret, read through `secret_url: file:`.

The server has no index and nothing in memory. An entry's object name holds the
repository, the scope (shared or one pull request), the version and the key, so
the prefix match that `restore-keys` asks for is a listing in S3. Uploads map to
S3 multipart uploads, a chunk's part number being its offset in units of 5 MiB.
Any replica can take the next chunk, and a restart loses nothing.

In `Host` mode job steps run in the runner's container as its user, so neither
a file nor the runner's memory may show them the secret:

- Only the init container gets it. It leaves a copy in a memory volume; the
  start script takes it, removes the file, and passes the secret on through a
  named pipe, which the runner reads once.
- The init container makes the runner's binary executable but not readable
  (mode 0111). Linux marks a process started from such a file non-dumpable, and
  then only `CAP_SYS_PTRACE` opens its `/proc/<pid>/mem`. A user who can read
  the file anyway, root with its default capabilities, does not get this, nor
  does a node with `fs.suid_dumpable=1`.

The runner reference (`spec.cache` on the EphemeralRunner) is part of the
template hash only when set, so turning the cache on replaces idle runners.

## Container modes

- **DinD** (default): privileged `docker:dind` native sidecar. The runner
  talks to it over a shared unix socket, and the TCP listener is disabled.
  The socket is group-owned by uid 1000, so the runner itself is non-root.
  `dind.mtu` sets the bridge MTU, which overlay networks (VXLAN, MTU 1450)
  need, or large downloads stall.
- **Host**: labels use the `host` scheme and steps run in the runner
  container. No privilege. `jobImage` carries the job's tooling, by default
  ARC's public image; an init container copies the static forgejo-runner
  binary into it, so the two images are updated apart.
- **DinD with `dind.rootless`**: the same sidecar in a pod with
  `hostUsers: false`. dockerd runs with `--rootless` because the node's
  cgroups, which the pod sees, are closed to it. Docker's rootless image as it
  is was no alternative: it needs a node setting on Ubuntu 24.04
  (`apparmor_restrict_unprivileged_userns=0`) and a user-space network stack.
  A sidecar without `privileged` runs jobs too, but gets a read-only `/sys`,
  so `docker run --privileged` fails, and with it Buildx's usual builder.

## Security notes

- Per-job ephemeral credentials. A leaked token can only fetch the job it was
  made for (and with `--handle`, nothing else).
- The entry that keeps a set's labels online is a permanent runner, whose
  credentials could fetch any job in the scope with those labels. They stay in
  the controller's memory and never go into a pod or a Secret.
- The Forgejo token (PAT) is read by the controller only. It never goes into
  runner pods.
- Runner pods get `automountServiceAccountToken: false`.
- The network of runner pods is limited by the user, not the operator: see [Network isolation](network-policy.md).

## Open questions

- **Token scope.** Forgejo checks ownership, not collaborator rights: a
  repository admin who doesn't own the repository gets `403 user should be
  the owner of the repo`. `write:repository` and `write:organization` are
  confirmed for their scopes. Still to confirm: `write:user` and `write:admin`
  for theirs, and whether a site administrator's token works at every scope.
- **Many scale sets on one instance.** Each set polls separately. If that
  gets chatty, share one poll per (url, scope, token) and fan out.
- **Image caches.** `actions/cache` is covered (see [Cache](#cache)), but per-pod
  DinD still pulls every job image from scratch, at best from a mirror
  (`dind.registryMirrors`, Docker Hub only). Open: a pull-through cache for
  other registries, and a registry-backed BuildKit cache for builds. A shared PVC for
  `/var/lib/docker` isn't safe for concurrent writers.
