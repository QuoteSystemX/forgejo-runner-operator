# Comparison

As of January 2027, from the documentation and source code of each project, unless noted. None of the others was tested for this page. If something is wrong or out of date, please [open an issue](https://github.com/QuoteSystemX/forgejo-runner-operator/issues).

| | This operator (0.6) | KEDA (2.21) | ARC (0.15) |
|---|---|---|---|
| Runs jobs of | Forgejo 15 and newer | Forgejo; KEDA scales other workloads too | GitHub |
| Made of | A controller, `RunnerScaleSet` resources and a chart for them | KEDA and a `ScaledJob` you write | A controller, a listener pod per set, and a chart for sets |
| How it learns of jobs | Asks Forgejo, every 3 seconds by default | Asks Forgejo, every 30 seconds by default | GitHub's message queue |
| A runner gets | The one job it was started for | Any waiting job with its labels | Any job of its set |
| Registration | One per job, by the operator, revoked afterwards | One for all pods, by hand, in the documented setup | One per runner, by the controller |
| Limits | `minRunners`, `maxRunners`, and free slots lent between sets | `minReplicaCount`, `maxReplicaCount` | `minRunners`, `maxRunners` |
| Who is next | The repository with the fewest runners, or your priorities | Forgejo decides | GitHub decides |
| Why a job waits | In the set's status and the dashboard | Not reported by KEDA | Partly, by GitHub; ARC reports why a runner failed |
| Docker in jobs | `DinD` mode, also without root on the node | You add it to the pod | `dind` mode; [rootless by hand](https://docs.github.com/en/actions/how-tos/manage-runners/use-actions-runner-controller/deploy-runner-scale-sets), still privileged |
| A pod per job container | No | No | `kubernetes` mode |
| `actions/cache` across pods | Optional cache server; you provide S3 | Up to you | Provided by GitHub |
| Jobs lost with their node | Can run again, if you turn it on (Forgejo 17) | Stay failed | Stay failed |
| Metrics | Queue, runners, job results, with a dashboard | Queue length, scaler errors and latency, with a sample dashboard; no job results | Queue, runners, job results, with a sample dashboard |
| Scope | Repository, user, organization, instance | The same | Repository, organization, enterprise |
| Maturity | Young, `v1alpha1` | Graduated CNCF project; the Forgejo scaler came with 2.18 and is kept by the community | GitHub's own, used widely |

## KEDA

[KEDA](https://keda.sh) scales any workload by events, and its [Forgejo scaler](https://keda.sh/docs/2.21/scalers/forgejo/) (since KEDA 2.18) does so by the number of jobs in Forgejo's queue. It tells KEDA how many jobs there are, not which ones: every pod is a copy of the same template, and what is in it is up to you.

In the setup its documentation describes, you register a runner by hand, keep its credentials in a ConfigMap, and write the pod yourself: the runner, Docker-in-Docker, and the script that stops Docker when the job is done. All pods then share this one registration.

Choose KEDA if:

- you already run it for other workloads and want one tool for everything;
- your jobs are alike and there is usually room for all of them, so that their order doesn't matter;
- you want full control over the runner pod.

Choose this operator if you want to install a chart and have runners, or if several repositories compete for a limited number of them.

## Other operators for Forgejo

Two more that we know of, both on Codeberg. We only read their project pages, not their code:

- [thaddeuscleo/forgejo-runner-operator](https://codeberg.org/thaddeuscleo/forgejo-runner-operator) has the same name but is a separate project. It manages Forgejo runners through custom resources. It had no release yet when we looked.
- [inomotech/calf-runner](https://codeberg.org/inomotech/calf-runner) runs each job in a virtual machine of its own, with [KubeVirt](https://kubevirt.io), for GitHub and Forgejo. Look at it if pods don't separate jobs enough for you.

## ARC

[actions-runner-controller](https://github.com/actions/actions-runner-controller) runs GitHub Actions jobs only. It can't serve Forgejo, and this operator can't serve GitHub. If you move from one to the other, this is familiar:

| ARC | Here |
|---|---|
| `gha-runner-scale-set-controller` chart | `forgejo-runner-operator` chart |
| `gha-runner-scale-set` chart | `forgejo-runner-scale-set` chart |
| `AutoscalingRunnerSet` | [`RunnerScaleSet`](runnerscaleset.md) |
| `EphemeralRunner` | [`EphemeralRunner`](ephemeralrunner.md) |
| `minRunners`, `maxRunners` | the same |
| `containerMode.type: dind` | [`containerMode: DinD`](container-modes.md#dind) |
| No `containerMode`, your own runner image | [`containerMode: Host`](container-modes.md#host) with the same image as `jobImage` |

And this is different:

- **No pod per job container.** ARC's `kubernetes` container mode has [no counterpart](container-modes.md#not-supported-yet).
- **No listener pod.** GitHub announces jobs through a message queue; Forgejo has none, so the operator asks for them, every 3 seconds by default.
- **Cache in your own S3.** GitHub stores `actions/cache` itself. Forgejo leaves it to the runner, so the operator can run a [cache server](cache.md) that keeps the entries in your S3 bucket.
- **The operator decides who is next.** Forgejo lets it bind a runner to one job, which is what makes [priorities](runnerscaleset.md#priorities), fair shares between repositories and [reasons for waiting](runnerscaleset.md#why-a-job-waits) possible.

## The original project

This operator started from [duchaineo1/forgejo-runner-operator](https://github.com/duchaineo1/forgejo-runner-operator) v0.4.1. Its resources are in the API group `actions.quotesystemx.github.io`, so those of the original have to be [created anew](releases/v0.5.0.md#upgrade-from-04-of-the-original-project). Compared with that version, it adds:

- **Cancelled jobs stop.** The pod of a cancelled job is deleted; before, the job ran to its end.
- **A job survives its runner.** When a runner fails before it starts the job, a new one takes the job after about a minute instead of an hour.
- **Pods that never start give up.** They free their slot after `podStartTimeout`, and the job gets a new one.
- **Lost jobs run again**, if you turn it on: when a node fails or a pod is evicted, the operator starts the job once more.
- **Held jobs don't block others.** A job that waits for its `concurrency` group gives its slot to a job that can run.
- **Repositories share the slots.** A free slot goes to the repository with the fewest runners. [Priorities](runnerscaleset.md#priorities) can put some jobs first.
- **Scale sets lend each other free slots.** With [`slotSharing`](runnerscaleset.md#shared-slots), a full queue uses what another set leaves free, and the total stays the same.
- **You see why a job waits.** The set's status and the dashboard tell: no free slot, a pod that can't start, a concurrency group, other jobs it needs.
- **Warm runners come first.** A new job goes to a ready runner before a new pod is started for it.
- **Labels stay online.** Forgejo doesn't mark workflows as having no runner while a set is at zero.
- **Docker without root on the node.** [`dind.rootless`](container-modes.md#rootless) keeps the privileges of Docker-in-Docker inside the pod.
- **Safer with two replicas.** On a planned stop the [second operator pod](getting-started.md#two-replicas) takes over at once, and the chart spreads the replicas over nodes.
- **Images made for ARC work.** `Host` mode uses GitHub's public runner image by default and adds forgejo-runner to any other; [private images](container-modes.md#private-images) need only a Secret reference.
- **A chart for scale sets**, next to the one for the operator.
- **Cache in S3.** One cache server for all scale sets, without a volume; by default, job steps can't read its secret.
- **Less memory in big clusters.** The operator keeps only its own objects in memory.
- **Docker Hub mirror.** Docker-in-Docker can pull through an [image cache](container-modes.md#image-cache) that you run.
