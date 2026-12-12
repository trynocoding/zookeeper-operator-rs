#!/usr/bin/env bash
# Replay the frozen JSONL fixtures against the Rust examples.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

cargo build --locked \
    -p ensemble-config --example ensemble-config-oracle \
    -p zk-api --example zk-api-oracle \
    -p zk-build --example zk-build-oracle \
    -p zk-controller --example zk-controller-oracle

check() {
    python3 hack/golden.py "$1" "target/debug/examples/$2"
}

check tests/cases/ensemble-config.jsonl ensemble-config-oracle
check tests/cases/zookeeper-crd.jsonl zk-api-oracle
check tests/cases/zookeeper-config.jsonl zk-build-oracle
check tests/cases/zookeeper-resources.jsonl zk-build-oracle
check tests/cases/zookeeper-jaas.jsonl zk-build-oracle
check tests/cases/zookeeper-controller.jsonl zk-controller-oracle