# forgejo-runner-operator

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

A Kubernetes operator that runs [Forgejo Actions](https://forgejo.org/docs/latest/user/actions/) jobs in ephemeral pods, one fresh pod per job, inspired by GitHub's [actions-runner-controller](https://github.com/actions/actions-runner-controller).

> **Status: early development.** Scaling from the job queue works against Forgejo 15 and 17, but the API is `v1alpha1` and may still change.

**Documentation: [docs/](docs/index.md)**

## Install

```bash
helm install forgejo-runner-operator oci://ghcr.io/quotesystemx/forgejo-runner-operator \
  --namespace forgejo-runner-operator --create-namespace
```

This fork has no stable release yet. A trial version has to be named: add `--version X.Y.Z-rc.N`, taken from the [tags](https://github.com/QuoteSystemX/forgejo-runner-operator/tags) (only tags with `-rc` have a published package).

Requires Forgejo >= 15.0 and Kubernetes >= 1.29. Then follow [Getting started](docs/getting-started.md).

## Differences from the original project

This is a fork of [duchaineo1/forgejo-runner-operator](https://github.com/duchaineo1/forgejo-runner-operator) (v0.4.1), developed on its own by QuoteSystemX. It adds:

- **Cancelled jobs stop.** The pod of a cancelled job is deleted; before, the job ran to its end.
- **A job survives its runner.** When a runner fails before it starts the job, a new one takes the job after about a minute instead of an hour.
- **Held jobs don't block others.** A job that waits for its `concurrency` group gives its slot to a job that can run.
- **Repositories share the slots.** A free slot goes to the repository with the fewest runners.
- **Image cache.** Docker-in-Docker can pull through a [Docker Hub mirror](docs/container-modes.md#image-cache).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [development guide](docs/development.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
