# forgejo-runner-operator

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

A Kubernetes operator that runs [Forgejo Actions](https://forgejo.org/docs/latest/user/actions/) jobs in ephemeral pods, one fresh pod per job, inspired by GitHub's [actions-runner-controller](https://github.com/actions/actions-runner-controller) (ARC).

> **Status:** tested with Forgejo 15 and 17, and CI runs jobs on a real Forgejo 17. The API is `v1alpha1` and may still change.

**Documentation: [docs/](docs/index.md)** · [Getting started](docs/getting-started.md) · [Examples](docs/examples.md)

## What it does

- **Scales with the queue.** A `RunnerScaleSet` starts one runner per waiting job, up to `maxRunners`, and none when there is nothing to do. `minRunners` keeps some ready.
- **A fresh pod per job.** Each runner gets its own short-lived registration and is deleted after its job.
- **With or without Docker.** [`DinD`](docs/container-modes.md#dind) gives every job its own Docker daemon, for `services:`, `container:` and image builds. [`Host`](docs/container-modes.md#host) runs steps right in the pod, without privileged containers, in GitHub's public runner image or [your own](docs/container-modes.md#your-own-image).
- **Shared cache.** An optional [cache server](docs/cache.md) makes `actions/cache` work across pods and keeps everything in S3.
- **Jobs kept apart from the cluster.** An example [network policy](docs/network-policy.md) leaves them Forgejo, the cache and the internet.
- **One repository or all of them.** A set serves a repository, a user, an organization or the whole instance.
- **Metrics.** [Prometheus metrics](docs/metrics.md), example alerts and a [Grafana dashboard](dashboards/forgejo-runner-operator.json).

## Install

Requires Forgejo >= 15.0 and Kubernetes >= 1.29. Take the version from the [releases](https://github.com/QuoteSystemX/forgejo-runner-operator/releases), without the leading `v`. Images and charts are [signed](docs/getting-started.md#verify-the-signatures).

```bash
helm install forgejo-runner-operator oci://ghcr.io/quotesystemx/forgejo-runner-operator \
  --version X.Y.Z --namespace forgejo-runner-operator --create-namespace
```

Then add runners. The token must belong to an owner of the organization and have the `write:organization` permission ([other scopes](docs/getting-started.md#create-a-forgejo-token)):

```bash
kubectl create namespace forgejo-runners
kubectl -n forgejo-runners create secret generic forgejo-token --from-literal=token=<token>

helm install linux oci://ghcr.io/quotesystemx/forgejo-runner-scale-set \
  --version X.Y.Z --namespace forgejo-runners \
  --set forgejo.url=https://code.example.com \
  --set forgejo.scope.kind=Organization,forgejo.scope.owner=my-org \
  --set 'labels={linux:host}'
```

Jobs with `runs-on: linux` now run in the cluster. For everyday, big and Docker runners side by side, see [Three sets with Helm](docs/examples.md#three-sets-with-helm).

## Differences from the original project

This is a fork of [duchaineo1/forgejo-runner-operator](https://github.com/duchaineo1/forgejo-runner-operator) (v0.4.1), developed on its own by QuoteSystemX. Its resources are in the API group `actions.quotesystemx.github.io`, so those of the original have to be [created anew](docs/releases/v0.5.0.md#upgrade-from-04-of-the-original-project). It adds:

- **Cancelled jobs stop.** The pod of a cancelled job is deleted; before, the job ran to its end.
- **A job survives its runner.** When a runner fails before it starts the job, a new one takes the job after about a minute instead of an hour.
- **Pods that never start give up.** They free their slot after `podStartTimeout`, and the job gets a new one.
- **Lost jobs run again**, if you turn it on: when a node fails or a pod is evicted, the operator starts the job once more.
- **Held jobs don't block others.** A job that waits for its `concurrency` group gives its slot to a job that can run.
- **Repositories share the slots.** A free slot goes to the repository with the fewest runners. [Priorities](docs/runnerscaleset.md#priorities) can put some jobs first.
- **Scale sets lend each other free slots.** With [`slotSharing`](docs/runnerscaleset.md#shared-slots), a full queue uses what another set leaves free, and the total stays the same.
- **You see why a job waits.** The set's status and the dashboard tell: no free slot, a pod that can't start, a concurrency group, other jobs it needs.
- **Warm runners come first.** A new job goes to a ready runner before a new pod is started for it.
- **Labels stay online.** Forgejo doesn't mark workflows as having no runner while a set is at zero.
- **Docker without root on the node.** [`dind.rootless`](docs/container-modes.md#rootless) keeps the privileges of Docker-in-Docker inside the pod.
- **Two replicas.** A [second operator pod](docs/getting-started.md#two-replicas) can take over.
- **Images made for ARC work.** `Host` mode uses GitHub's public runner image by default and adds forgejo-runner to any other; [private images](docs/container-modes.md#private-images) need only a Secret reference.
- **A chart for scale sets**, next to the one for the operator.
- **Cache in S3.** One cache server for all scale sets, without a volume; by default, job steps can't read its secret.
- **Less memory in big clusters.** The operator keeps only its own objects in memory.
- **Docker Hub mirror.** Docker-in-Docker can pull through an [image cache](docs/container-modes.md#image-cache) that you run.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [development guide](docs/development.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
