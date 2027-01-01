# EphemeralRunner

An `EphemeralRunner` is one runner registered in Forgejo and the pod that runs **at most one job** with it. [`RunnerScaleSet`](runnerscaleset.md)s create them, and you normally only read them.

```console
$ kubectl get ephemeralrunners
NAME          SCALE SET   JOB    RUNNER        PHASE       AGE
linux-7k2qz   linux       1857   linux-7k2qz   Running     40s
linux-x9d4m   linux       1856   linux-x9d4m   Succeeded   2m
```

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Registered: ephemeral runner registered,\npod created
    Registered --> Running: Forgejo assigned the job
    Running --> Succeeded: runner exited 0,\nor job cancelled
    Registered --> Failed: pod failed, deleted\nor not started in time
    Running --> Failed: runner exited non-zero,\nor pod deleted
    Succeeded --> [*]
    Failed --> [*]
```

1. **Register.** The operator registers an ephemeral runner at the scale set's scope. The runner's token goes into a Secret named after the EphemeralRunner, which the EphemeralRunner owns.
2. **Start the pod.** The pod runs `forgejo-runner one-job --wait --handle`, and Forgejo hands it that job attempt or nothing. The pod of an idle runner (from `minRunners`) first waits until the operator gives the runner a job.
3. **Run the job.** Forgejo assigns the job, and the operator sees the runner go `active`.
4. **Finish.** The runner exits after the job. The dind sidecar is stopped and the pod completes. Forgejo deletes the ephemeral registration itself. When a job is cancelled, Forgejo deletes the registration while the runner still works; the operator then finishes the runner with the reason `RunnerGone` and deletes its pod.
5. **Clean up.** On deletion, a finalizer deletes the Forgejo registration if it still exists, for example when the runner never got a job.

## Status

| Field | Description |
|---|---|
| `phase` | `Pending`, `Registered`, `Running`, `Succeeded` or `Failed` |
| `reason`, `message` | Why the phase last changed |
| `runnerId`, `runnerUuid`, `runnerName` | The registration in Forgejo |
| `podName` | The runner pod |
| `conditions` | `Degraded` while Forgejo cannot be reached or refuses the registration, or while the Secret or pod of an earlier runner with the same name still exists (`NameTaken`). `WaitingForJob`: `Idle` when the runner is ready and has no job yet, `Online` when it asks Forgejo for its job and doesn't get it. `PodStarted` is `False` while something keeps the pod from starting, with the reason, such as `Unschedulable` or `ImagePullBackOff`. `JobRerun`, for a [lost job](runnerscaleset.md#lost-jobs): `True` once it was started again, else the reason: `Pending` while the operator is at it, `LimitReached`, `NotNeeded` (it passed or was cancelled), `NewAttempt` (it was started again already), `Forbidden`, `NotFound` (Forgejo is too old, or the workflow run was deleted) or `GaveUp` (no success for 20 minutes) |

## Debugging

```bash
kubectl describe ephemeralrunner linux-7k2qz       # phase, reason, events
kubectl logs linux-7k2qz -c runner                 # forgejo-runner output
kubectl logs linux-7k2qz -c dind                   # dockerd (DinD mode)
```

A runner that stays `Registered` while its job waits is normal when the job is held back by a [concurrency group](https://forgejo.org/docs/latest/user/actions/reference/#concurrency). Forgejo reports such jobs as `waiting`, and the runner keeps asking until Forgejo releases the job, or until another job needs its slot. In that case the runner is deleted, and the job gets a new one later (see [How it scales](runnerscaleset.md#how-it-scales)).

## Creating one by hand

To try the runner lifecycle without a scale set, for example while debugging, create an EphemeralRunner directly. Nothing deletes it when it finishes. It runs the job in `jobHandle`; without one it waits until you set it. The handles of waiting jobs are in Forgejo's answer to `GET /api/v1/repos/my-org/my-repo/actions/runners/jobs?labels=k8s`:

```yaml
apiVersion: actions.quotesystemx.github.io/v1alpha1
kind: EphemeralRunner
metadata:
  name: try-me
  namespace: ci
spec:
  scaleSetName: manual
  templateHash: manual
  jobHandle: 01234567-89ab-cdef-0123-456789abcdef
  forgejo:
    url: https://code.example.com
    scope:
      kind: Repository
      owner: my-org
      repository: my-repo
    tokenSecretRef:
      name: forgejo-token
  labels:
    - "k8s:docker://node:24-bookworm"
```

It accepts every [RunnerScaleSet runner field](runnerscaleset.md#spec-fields) except `minRunners`, `maxRunners`, `slotSharing`, `pollInterval` and `priorities`.
