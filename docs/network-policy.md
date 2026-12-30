# Network isolation

A job runs whatever its workflow says, and by default a pod reaches everything in the cluster: databases, internal sites, the Kubernetes API. A [`NetworkPolicy`](https://kubernetes.io/docs/concepts/services-networking/network-policies/) limits that. The operator does not create one, because only you know what your jobs need. Start from [`examples/network-policy.yaml`](https://github.com/QuoteSystemX/forgejo-runner-operator/blob/main/examples/network-policy.yaml), set your namespaces and apply it:

```bash
kubectl apply -f examples/network-policy.yaml
```

It covers every runner pod in its namespace, of all scale sets, and the containers that Docker starts inside them. Runners get to:

- the DNS of the cluster (change this rule if yours is not CoreDNS in `kube-system`, or if you use NodeLocal DNSCache)
- Forgejo
- the [cache servers](runnerscaleset.md#cache) of the scale sets
- the internet

Everything else is closed, and nothing can connect to a runner. The cluster's network has to enforce policies: k3s, Calico and Cilium do, plain flannel does not. Try it from a job:

```yaml
- run: curl -k -m 5 https://kubernetes.default.svc # has to fail
```

## Open one more service

Add a rule for the pods behind it. `port` is the port of the pod, not of the Service:

```yaml
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: storage
          podSelector:
            matchLabels:
              app: s3
      ports:
        - protocol: TCP
          port: 9000
```

A machine outside the cluster but on a private network, such as a registry, needs its address:

```yaml
    - to:
        - ipBlock:
            cidr: 192.0.2.10/32
      ports:
        - protocol: TCP
          port: 443
```

The address of a load balancer of this same cluster does not work here: it is replaced by that of a pod before the policy is checked. Allow the pods behind it, usually those of the ingress controller. That goes for Forgejo too, when its URL leads to such an address.

To give one scale set more than the others, put the extra rules in a second policy that selects `actions.quotesystemx.github.io/scale-set: <name>`. Policies add up.

## What it does not stop

- **Nodes and services with public addresses.** The policy counts them as the internet, the Kubernetes API on such a node included. Add their addresses to `except`.
- **Other sites behind an open address.** A policy knows addresses, not host names. If Forgejo shares its ingress with other sites, jobs reach those too.
- **Services that act for the job.** A shared BuildKit, for example, runs `RUN` steps in its own pod, under its own policy.
- **A job that breaks out to the node.** The [Docker sidecar](container-modes.md#dind) is privileged by default, so a hostile job can leave its pod. [`rootless`](container-modes.md#rootless) and [`Host`](container-modes.md#host) mode make that much harder; run code you don't trust on nodes of its own.
- **The first moment of a pod.** Many networks apply a policy shortly after the pod starts. On k3s that took about a second.
- **IPv6.** The example opens the internet over IPv4 only. For a dual-stack cluster add `::/0` without your own ranges.
