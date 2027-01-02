# forgejo-runner-operator

[![Release](https://img.shields.io/github/v/release/QuoteSystemX/forgejo-runner-operator)](https://github.com/QuoteSystemX/forgejo-runner-operator/releases)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Autoscaling [Forgejo Actions](https://forgejo.org/docs/latest/user/actions/) runners on Kubernetes: one fresh pod per job, none when there is nothing to do.** Like GitHub's [actions-runner-controller](https://github.com/actions/actions-runner-controller) (ARC), but for Forgejo.

[Getting started](docs/getting-started.md) · [Documentation](docs/index.md) · [Examples](docs/examples.md) · [Comparison](docs/comparison.md)

![Grafana dashboard: runners and queue of three scale sets, why jobs wait, and job results per repository](docs/images/dashboard.png)

*The included [Grafana dashboard](dashboards/forgejo-runner-operator.json), here with sample data.*

> **Status:** tested with Forgejo 15 and 17, and CI runs jobs on a real Forgejo 17. The API is `v1alpha1` and may still change.

## What it does

**Runners**

- **Scale with the queue.** A `RunnerScaleSet` starts one runner per waiting job, up to `maxRunners`. `minRunners` keeps some ready.
- **Start clean.** Each job gets its own pod and its own short-lived registration. No pod or registration is used twice.
- **With or without Docker.** [`DinD`](docs/container-modes.md#dind) gives every job its own Docker daemon, for `services:`, `container:` and image builds, if you like [without root on the node](docs/container-modes.md#rootless). [`Host`](docs/container-modes.md#host) runs steps right in the pod, without privileged containers, in the image ARC uses or [your own](docs/container-modes.md#your-own-image).
- **For one repository or all of them.** A set serves a repository, a user, an organization or the whole instance.

**Queue**

- **Fair.** A free slot goes to the repository with the fewest runners, and [priorities](docs/runnerscaleset.md#priorities) can put some jobs first.
- **Uses free slots.** Scale sets can [lend each other free slots](docs/runnerscaleset.md#shared-slots). A job that waits for its `concurrency` group gives its slot to one that can run.
- **Explained.** The set's status and the dashboard tell [why a job waits](docs/runnerscaleset.md#why-a-job-waits): no free slot, a pod that can't start, other jobs it needs.
- **Failures handled.** When a runner fails before it starts its job, the job gets a new one. Jobs lost with their node can [run again](docs/runnerscaleset.md#lost-jobs), if you turn it on. Cancelled jobs stop and free their slot.

**Operation**

- **Shared cache.** An optional [cache server](docs/cache.md) makes `actions/cache` work across pods and keeps everything in S3.
- **Metrics.** [Prometheus metrics](docs/metrics.md), example alerts and the dashboard above.
- **Kept apart.** An example [network policy](docs/network-policy.md) leaves jobs only Forgejo, the cache and the internet. The operator can be limited to [some namespaces](docs/getting-started.md#only-some-namespaces).
- **Two replicas.** A [second operator pod](docs/getting-started.md#two-replicas) can take over.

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

## Comparison

| | This operator | [KEDA](https://keda.sh) with its Forgejo scaler | [ARC](https://github.com/actions/actions-runner-controller) |
|---|---|---|---|
| Runs jobs of | Forgejo | Forgejo (KEDA scales other workloads too) | GitHub |
| You provide | A token and a few chart values | A token, a runner you registered, and the whole pod, with Docker if jobs need it | A token or GitHub App and a few chart values |
| A runner gets | The one job it was started for | Any waiting job with its labels | Any job of its set |
| Registration | One per job, revoked afterwards | One for all pods, in the documented setup | One per runner, for one job |
| Who is next | Fair between repositories, or your priorities | Forgejo decides | GitHub decides |
| Why a job waits | In the status and the dashboard | Not reported by KEDA | Partly, by GitHub |
| `actions/cache` | Optional cache server; you provide S3 | Up to you | Provided by GitHub |
| Maturity | Young, `v1alpha1` | Graduated CNCF project; the Forgejo scaler is newer and kept by the community | GitHub's own, used widely |

KEDA is the better choice if you already run it for other workloads and a simple "one pod per waiting job" is enough. More on each, and what to expect when you come from ARC: [Comparison](docs/comparison.md).

## Origin

This project started from [duchaineo1/forgejo-runner-operator](https://github.com/duchaineo1/forgejo-runner-operator) v0.4.1 and is developed on its own by QuoteSystemX. [What was added](docs/comparison.md#the-original-project), and [how to move over](docs/releases/v0.5.0.md#upgrade-from-04-of-the-original-project).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [development guide](docs/development.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
