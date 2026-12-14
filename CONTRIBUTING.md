# Contributing to ZooKeeper Operator

Use Rust 1.96.0 as pinned in [rust-toolchain.toml](rust-toolchain.toml). Run commands from the repository root. Validate deployment changes on a clean test cluster with a single installation managing the `zookeeper.operator.io` API.

## Find the code

- [zk-manager](crates/zk-manager/src/) runs the controller and admission server. [zk-pki](crates/zk-pki/src/) provides the certificate management CLI.
- [zk-api](crates/zk-api/src/) defines the resource model. [zk-controller](crates/zk-controller/src/) plans membership changes, rollouts, status updates and finalization.
- [zk-build](crates/zk-build/src/) renders desired Kubernetes resources. [zk-kubernetes](crates/zk-kubernetes/src/) handles API operations.
- [zk-ensemble](crates/zk-ensemble/src/) communicates with ZooKeeper. [ensemble-config](crates/ensemble-config/src/) parses dynamic membership configuration.

## Build and test

```sh
make build          # Build manager and certtool
make lint           # Check formatting and run Clippy with warnings as errors
make test           # Run workspace tests
make golden         # Replay frozen JSONL cases
make docker-build   # Build zookeeper-operator:dev with Docker
```

Run the relevant integration suites before opening a pull request.

- `make test-e2e` exercises the [sample manifests](config/samples/README.md) and lifecycle scenarios on Linux. Install Docker, prebuilt kind and kubectl binaries, OpenSSL, curl, jq and GNU timeout. See the [test guide](docs/operator-guide.md#测试) for scenario filters and probe targets.
- `make test-helm` checks Chart rendering and generated files with Helm. Run `make test-e2e-helm` for installation, upgrades and certificate management on kind.

Keep product and test code in Rust. The [zk-tests](tests/) package exercises public behavior and must remain independent of the Operator's business crates.

## Change the API or manifests

Edit [config/](config/) for the CRD, RBAC, Webhook, Kustomize resources and samples. Run `make chart-sync` after changes and include the resulting Chart updates. For schema changes, update the versioned CRD, `zk-api`, samples and field documentation together. Run both `make golden` and `make test-e2e`.

Document user-visible behavior in the [operator guide](docs/operator-guide.md). Describe defaults, failure symptoms and recovery steps where applicable. Keep the [quick start](README.md#快速开始) reproducible on a clean installation.

## Submit and release

Use concise, imperative commit subjects. Explain the behavior change, tests run and any CRD, RBAC or Chart changes in the pull request.

Pushing a `v*` tag triggers the [release workflow](.github/workflows/release.yaml). It builds Linux images for amd64 and arm64, signs the image with cosign, produces a software bill of materials and publishes the OCI Helm Chart and GitHub release.
