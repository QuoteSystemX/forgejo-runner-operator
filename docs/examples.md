# Examples

See the [`examples/`](https://github.com/QuoteSystemX/forgejo-runner-operator/tree/main/examples) directory for ready-to-use manifests:

- [`basic.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/basic.yaml): runners for one repository, jobs in Docker containers
- [`organization.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/organization.yaml): runners for a whole organization, with one warm runner
- [`host-mode.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/host-mode.yaml): no Docker and no privileged containers
- [`full.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/full.yaml): every option, including a private CA, MTU, runner config and scheduling
- [`network-policy.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/network-policy.yaml): keeps jobs away from the rest of the cluster, see [Network isolation](network-policy.md)
- [`workflow.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/workflow.yaml): a workflow that runs on `basic.yaml`

Apply an example:

```bash
kubectl apply -f examples/basic.yaml
```

## Three sets with Helm

[`examples/scale-sets/`](https://github.com/QuoteSystemX/forgejo-runner-operator/tree/main/examples/scale-sets) has values for the `forgejo-runner-scale-set` chart that give an organization three kinds of runners:

| Release and label | For | Steps run in |
|---|---|---|
| `linux` | everyday checks, one runner always ready | the runner image, without Docker |
| `linux-big` | heavy builds and tests | the same, with more CPU and memory |
| `linux-docker` | `services:`, `container:` and image builds | a container inside the job's own Docker |

Set your address and organization in `common.yaml`. Give the runners a namespace of their own, apart from Forgejo and the operator, and put the [token](getting-started.md#create-a-forgejo-token) there by hand, so that it stays out of the values:

```bash
kubectl create namespace forgejo-runners
kubectl -n forgejo-runners create secret generic forgejo-token --from-literal=token=<token>

cd examples/scale-sets
for set in linux linux-big linux-docker; do
  helm upgrade --install $set oci://ghcr.io/quotesystemx/forgejo-runner-scale-set \
    --version X.Y.Z-rc.N --namespace forgejo-runners -f common.yaml -f $set.yaml
done
```

Use the version of the operator you installed, 0.5.0-rc.6 or newer. A job picks a set with `runs-on: linux-big`.
