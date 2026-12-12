# Contributing

- Use Rust 1.96.0 from `rust-toolchain.toml`.
- Run `make lint`, `make test`, `make golden`, and the relevant cluster suite before opening a pull request.
- Keep `config/` as the source of truth for the CRD, RBAC, Webhook, Kustomize, and samples. Run `make chart-sync` after editing it and include the Chart changes.
- Do not add a Go dependency to the product build, Dockerfile, or release workflow. The Go module under `tests/` is test-only and must remain self-contained.
- The Go and Rust implementations share the `zookeeper.operator.io` API but are alternatives. Never install both in one cluster.
- Use concise, imperative commit subjects. Explain the behavior change, tests run, and any CRD, RBAC, or Chart changes in the pull request.
