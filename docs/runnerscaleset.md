# RunnerScaleSet

A `RunnerScaleSet` is a pool of ephemeral runners that serve one set of labels at one Forgejo scope. The operator polls Forgejo for waiting jobs that the labels can serve and starts one [`EphemeralRunner`](ephemeralrunner.md) per job, up to `maxRunners`.

```yaml
apiVersion: actions.quotesystemx.github.io/v1alpha1
kind: RunnerScaleSet
metadata:
  name: linux
  namespace: ci
spec:
  forgejo:
    url: https://code.example.com
    scope:
      kind: Organization
      owner: my-org
    tokenSecretRef:
      name: forgejo-token
  labels:
    - "docker:docker://node:24-bookworm"
    - "ubuntu-latest:docker://ghcr.io/catthehacker/ubuntu:act-latest"
  minRunners: 0
  maxRunners: 10
  dind:
    mtu: 1450
```

## How it scales

Every `pollInterval`, the operator asks Forgejo for the scope's active jobs and:

- **Starts one runner per waiting job** it can serve, bound to that job: Forgejo gives the runner that job and no other. The set never runs more than `maxRunners` runners at once, unless it [shares slots](#shared-slots). Jobs beyond that wait for a runner to finish.
- **Shares the slots between repositories.** A free slot goes to the repository with the fewest runners in the set (not counting idle ones that took a job), so one repository with many jobs doesn't keep the others waiting. Within a repository, the oldest job comes first. [Priorities](#priorities) go before both.
- **Lets held jobs step aside.** Forgejo reports a job held back by a [concurrency group](https://forgejo.org/docs/latest/user/actions/reference/#concurrency) as waiting too. Its runner uses a slot only while no other job needs it. When more jobs wait than the set has slots, a held job may start later than Forgejo releases it: usually within about a minute, but with many held jobs it can take a minute (or a slow pod start) for each held job without a runner (see [the design](design.md#held-jobs)).
- **Keeps `minRunners` idle runners** that take any job they can serve. They save the pod start-up time, at the cost of pods waiting around. For its first 5 seconds, a new job is left to an idle runner that is online; if it still waits then, it gets a runner of its own. Each job that other runners in the scope (another set's, say) run with the same labels counts as taking one of this set's idle runners, because Forgejo doesn't tell whose it is; so fewer new jobs, or none, are left to them.
- **Keeps its labels online.** The set has one permanent entry in Forgejo's runner list, named after the set and its limit, like `linux (max 10)`. The number is `maxRunners`, not what is free right now. The entry has no pod and never takes a job. It is there because Forgejo marks workflows with "No matching online runner with label" when it knows no online runner with their label, which would be the case whenever the set has no runner. The entry reports at the first poll after 20 seconds, so keep `pollInterval` below 30 seconds: with a longer one, the mark can come back for a while. It goes offline when the operator stops or the set isn't `Ready`, so then the mark is right. If you delete it in Forgejo, the operator makes a new one.
- **Deletes finished runners.** Succeeded runners go at once. Failed ones stay until an hour after their creation so you can look at them, or only a minute if their job is still waiting for a runner. Of failed idle runners only the newest stays, and a replacement starts at most once a minute (see [EphemeralRunner](ephemeralrunner.md#debugging)).
- **Stops cancelled jobs:** when a running job is cancelled, its runner is told to stop, and frees its slot, within about 5 seconds. The clean-up of the actions it used then has 10 seconds, or the `terminationGracePeriodSeconds` you set in the [pod template](#pod-template). Later steps don't run, those with `if: always()` neither.
- **Gives up pods that don't start:** a pod whose runner has not started after `podStartTimeout` is deleted, so that it doesn't hold its slot, and its job gets a new runner. While the pod is pending, the status of the [EphemeralRunner](ephemeralrunner.md#status) tells why; after that, its events do.
- **Starts lost jobs again**, if you turn it on: see [Lost jobs](#lost-jobs).
- **Cleans up runners that lost their job:** for example when the job was cancelled, or an idle runner took it first.

Changing the spec applies to new runners. Idle runners are replaced, and those above a lowered `minRunners` are removed. Runners that have a job, or are bound to one, keep the settings they started with. Before you move a set to another Forgejo or token, keep the old ones working until its runners are gone: they are deregistered with the settings they started with. If the old Forgejo is lost for good, their EphemeralRunners stay in `Terminating` until you remove the finalizer.

Deleting a `RunnerScaleSet` deletes its runners and their Forgejo registrations. If you delete it while the operator is stopped, or move it to another Forgejo or scope while the old one can't be reached, its permanent entry stays there as an offline runner; delete that one by hand.

The name of a `RunnerScaleSet` can be at most 46 characters long: runner names are built from it.

## Priorities

By default all jobs are equal. `priorities` says which ones get a free slot first:

```yaml
spec:
  priorities:
    - priority: 100               # deployments from main before everything
      workflows: ["deploy.yml"]
      refs: ["main"]
    - priority: 10                # then the web repository
      repositories: ["my-org/web"]
    - priority: -10               # nightly runs last
      events: ["schedule"]
```

The first rule that matches a job counts. All fields a rule sets have to match, and one of the values in each is enough; `*` stands for any characters. Jobs that no rule matches have priority 0.

| Field | Matches | Needs |
|---|---|---|
| `repositories` | `owner/name` | Forgejo 17, or `Repository` scope |
| `jobs` | the job's name, as Forgejo shows it | |
| `workflows` | the workflow's file name | [run details](#run-details) |
| `events` | what started the workflow, as in its `on`: `push`, `pull_request`, `schedule`, … | [run details](#run-details) |
| `refs` | the short name of the branch or tag; `#12` for pull request 12 | [run details](#run-details) |

Priorities only order the jobs that wait:

- A running job is never stopped for another one.
- An idle runner takes the job Forgejo gives it, whatever its priority. For strict priorities, keep `minRunners` at 0.
- No job waits forever. When jobs of a higher priority take all slots, the oldest of the others that has waited for 10 minutes gets one, at most once every 10 minutes per set.
- A job that Forgejo [held back](design.md#held-jobs) is tried again after the others, whatever its priority.

## Why a job waits

`status.queue` lists the first 20 jobs that have not started, in the order they get runners, each with a reason:

```console
$ kubectl get runnerscaleset linux -o jsonpath='{range .status.queue[*]}{.repository}{"\t"}{.name}{"\t"}{.reason}{"\t"}{.message}{"\n"}{end}'
my-org/web    test     RunnerStarting      runner linux-5d1c02a7be is starting
my-org/api    build    MaxRunnersReached   the scale set has all of its runners (maxRunners: 10)
my-org/web    deploy   NeedsOtherJobs      it needs other jobs first: test
```

| Reason | Meaning |
|---|---|
| `RunnerStarting` | The job's runner, or an idle one that could take the job, is being created or is starting. |
| `RunnerNotStarted` | Something keeps the runner's pod from starting: no node has room, an image can't be pulled. The message is Kubernetes' own. |
| `RunnerFailed` | The runner failed. The job gets a new one within a minute. |
| `MaxRunnersReached` | The set has `maxRunners` runners, and none of them is for this job. Or it [shares slots](#shared-slots), and none is free. |
| `HeldByForgejo` | A runner asked for the job and didn't get it, most likely because another run of its [concurrency group](https://forgejo.org/docs/latest/user/actions/reference/#concurrency) is not finished. |
| `NeedsOtherJobs` | The jobs in its `needs` are not finished. These come last in the list and are not part of `waitingJobs`. Needs [run details](#run-details). |

A run that waits for approval doesn't show up: Forgejo doesn't list its jobs.

## Run details

Which workflow, event and branch a job belongs to, which jobs need others, and how a job ended is only in Forgejo's workflow runs. The operator reads it when the token also has the permission `read:repository` (part of `write:repository`), its owner can see the repository, and Forgejo is version 17 or newer (for `Repository` scope 16, except for how a job ended). Without it, everything else works as usual: rules with `workflows`, `events` or `refs` match nothing, `NeedsOtherJobs` is missing, and the [job results](metrics.md#job-results) are `unknown`.

The condition `RunDetails` tells: `True`, or `False` with the cause, such as `Forbidden`. It appears with the first job, and never with an older Forgejo. To stay cheap for Forgejo, each run is read once, and again every 30 seconds while it has jobs that need others.

The operator learns of a run from its active jobs. So `NeedsOtherJobs` is also missing while the jobs that are needed run elsewhere: on other runners than the operator's, or in a scale set of another namespace, or with other `spec.forgejo` settings.

## Shared slots

`maxRunners` keeps the cluster from being overloaded, but a set with a full queue can't use what another one leaves free. Sets of the same group can:

```yaml
kind: RunnerScaleSet
metadata: {name: linux}
spec:
  maxRunners: 4
  slotSharing: {group: ci}
---
kind: RunnerScaleSet
metadata: {name: linux-big}
spec:
  maxRunners: 1
  slotSharing: {group: ci, runnerSize: 4}   # as much as four runners of `linux`
```

Together they have room for 4 × 1 + 1 × 4 = 8. While no big job waits, `linux` runs up to 8 jobs. While `linux` is empty, `linux-big` runs 2.

- **The total is never exceeded.** All runners of the group together take at most what they would if each set ran its `maxRunners`. Choose `runnerSize` by what a runner requests, memory for example. The operator doesn't compare it with the pods.
- **A set's own share comes first.** As soon as a job waits that fits into the share of its set, no other set borrows more, and borrowed runners that have no job are removed. Runners with a job stay, also while their pod is starting, so the job may have to wait until enough of them end.
- **Only jobs borrow.** Idle runners for `minRunners` stay within the set's own `maxRunners`.
- **Groups end at the namespace.** Sets in other namespaces with the same group name don't count.
- **The entry in Forgejo's runner list** and the limit on the dashboard keep showing the set's own `maxRunners`.

After the operator restarts, a set's share is not lent until the set has reached Forgejo once. A lower `maxRunners` or another `runnerSize` takes full effect as jobs end. Runners of a set that leaves the group no longer count, so let them finish first.

## Lost jobs

When a node fails, a pod is evicted or a runner crashes, the job it was running is lost: Forgejo shows it as failed, although nothing is wrong with it. With `rerunLostJobs`, the operator starts such a job again:

```yaml
spec:
  rerunLostJobs: 2
```

It is off by default, because a job that was stopped halfway runs again from its beginning. Leave it off for jobs where that does harm, like a deployment that can't be repeated, or give those jobs a set of their own.

- **Only lost jobs are started again**, never one that failed or was cancelled. There is one exception: when a job fails and its pod is removed before the operator sees that, for example because the operator was down, the operator takes it for lost. A runner that was killed because it used too much memory counts as lost, so its job is likely to be lost again until the limit is reached.
- **The limit counts all attempts of the job**, those you started by hand too: with `2`, a job lost in its third attempt stays failed.
- **It works like "Re-run" on the job's page:** the jobs that need it run again too, and Forgejo deletes the artifacts of the workflow run. Other jobs of the run keep going.
- **When a pod is deleted or evicted, the next attempt starts within seconds.** When a node stops answering, it starts after about 10 minutes: until then nobody can know whether the job is still running there.
- **The job of an idle runner is not started again:** the operator doesn't know which one it was.
- **It needs Forgejo 17 or newer and a token with `write:repository`**, of a user who can write to the repositories' Actions (see [Getting started](getting-started.md#create-a-forgejo-token)).

The condition `JobRerun` and the events of the [EphemeralRunner](ephemeralrunner.md#status) say what came of it, and `forgejo_runner_operator_jobs_rerun_total` counts the jobs started again.

## Spec fields

| Field | Default | Description |
|---|---|---|
| `forgejo.url` | required | URL of the Forgejo instance |
| `forgejo.scope.kind` | `Instance` | `Instance`, `Organization`, `User` or `Repository`. See [Getting started](getting-started.md#create-a-forgejo-token) for the token each one needs. |
| `forgejo.scope.owner` | | Organization name (`Organization`) or repository owner (`Repository`) |
| `forgejo.scope.repository` | | Repository name (`Repository` only) |
| `forgejo.tokenSecretRef.name` | required | Secret holding the Forgejo access token |
| `forgejo.tokenSecretRef.key` | `token` | Key in that Secret |
| `forgejo.caBundleRef` | | ConfigMap key with a PEM CA bundle, for an instance behind a private CA. Trusted by the operator and the runner, on top of the system CAs. |
| `labels` | required | Labels in forgejo-runner form: `name:docker://image` or `name:host` |
| `minRunners` | `0` | Idle runners to keep waiting for work |
| `maxRunners` | `10` | Most runners (idle and busy) at once; with `slotSharing`, the share of this set |
| `slotSharing.group` | | Sets of the namespace with the same group use each other's free slots. See [Shared slots](#shared-slots). |
| `slotSharing.runnerSize` | `1` | How much room a runner of this set takes, compared to those of the other sets |
| `pollInterval` | `3s` | How often Forgejo is asked for waiting jobs |
| `priorities` | | Which waiting jobs start first. See [Priorities](#priorities). |
| `runnerImage` | `code.forgejo.org/forgejo/runner:13.3.0` | forgejo-runner image (12.8 or newer) |
| `jobImage` | `ghcr.io/actions/actions-runner:2.339.1` | Image that steps run in, `Host` mode only. See [Container modes](container-modes.md#host). |
| `imagePullSecretRef.name` | | Secret with the login for private images. See [Private images](container-modes.md#private-images). |
| `containerMode` | `DinD` | `DinD` or `Host`. See [Container modes](container-modes.md). |
| `dind.image` | `docker:29-dind` | dind sidecar image; with `rootless` the default is `docker:29-dind-rootless` |
| `dind.rootless` | `false` | Run Docker without root on the node. See [Rootless](container-modes.md#rootless). |
| `dind.mtu` | | MTU of dockerd's bridges; set it to your pod network's MTU when it is below 1500 |
| `dind.registryMirrors` | | URLs of pull-through caches for Docker Hub images. See [Image cache](container-modes.md#image-cache). |
| `dind.resources` | | Resources of the dind sidecar |
| `podStartTimeout` | `10m` | How long the runner may take to start. It has to cover waiting for a node and pulling images. |
| `rerunLostJobs` | `0` | How often a job is started again after its runner was lost in the middle of it; at most 10. `0` turns it off. See [Lost jobs](#lost-jobs). |
| `config` | | A forgejo-runner [config file](#runner-config) |
| `template` | | Pod template merged into every runner pod. See [Pod template](#pod-template). |

## Labels

A label has a name and says where the job runs:

- `docker:docker://node:24-bookworm`: run jobs with `runs-on: docker` in a `node:24-bookworm` container
- `native:host`: run jobs with `runs-on: native` directly in the runner container ([host mode](container-modes.md#host))

A waiting job is served by the scale set only if **every** label in its `runs-on` is one of the scale set's label names. Forgejo filters jobs the same way.

## Runner config

`config` is passed to forgejo-runner as its config file, for settings such as job timeouts or container options:

```yaml
spec:
  config: |
    runner:
      timeout: 1h
    container:
      privileged: true      # let jobs run docker-in-docker themselves
      valid_volumes:
        - "**"
```

Keep `runner.report_interval` under 10 seconds (the default is 1): Forgejo takes a runner that reports less often for an idle one, and the operator may then remove it together with its job.

Leave out the `server` section: the operator gives each runner its connection settings on the command line. Run `forgejo-runner generate-config` for every option.

A `cache` section replaces the [cache server](cache.md) of the operator for this set.

## Pod template

`template` is merged into every runner pod. Use it for scheduling, resources, and extra volumes:

```yaml
spec:
  template:
    metadata:
      labels:
        team: infra
    spec:
      nodeSelector:
        kubernetes.io/arch: amd64
      tolerations:
        - key: ci
          operator: Exists
      containers:
        - name: runner          # merged with the operator's runner container
          resources:
            requests: { cpu: 500m, memory: 1Gi }
```

A container named `runner` is merged with the operator's runner container. Its image, env, volume mounts, resources and security context apply to the runner itself. The operator always sets the command, and it adds its own volumes, the dind sidecar, and the labels below.

Runner pods get `restartPolicy: Never`, and no service account token unless the template asks for one.

## Status

```console
$ kubectl get runnerscalesets
NAME    MIN   MAX   WAITING   RUNNERS   RUNNING   READY   AGE
linux   0     10    2         3         1         True    5m
```

| Field | Description |
|---|---|
| `waitingJobs` | Waiting jobs the scale set can serve, as of the last poll |
| `currentRunners` | EphemeralRunners that exist |
| `idleRunners` | Runners started that have no job yet |
| `runningRunners` | Runners running a job |
| `lastPollTime` | When Forgejo was last polled |
| `queue` | The first 20 jobs that have not started, and [why](#why-a-job-waits) |
| `conditions` | `Ready`: Forgejo is reachable and the token works. `RunDetails`: see [Run details](#run-details). |

The same counts are exported as Prometheus [metrics](metrics.md), along with runner startup and job queue times.

## Labels on created objects

| Label | Value |
|---|---|
| `actions.quotesystemx.github.io/scale-set` | name of the RunnerScaleSet |
| `actions.quotesystemx.github.io/ephemeral-runner` | name of the EphemeralRunner |
| `actions.quotesystemx.github.io/template-hash` | hash of the settings the runner was built from |

EphemeralRunners created for a job also carry the annotation `actions.quotesystemx.github.io/job-first-seen`: when the scale set first saw the job waiting, used for the `job_queue_seconds` [metric](metrics.md).
