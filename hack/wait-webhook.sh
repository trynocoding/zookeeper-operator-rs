#!/usr/bin/env bash
# Wait until the admission webhook actually answers a server-side dry-run.
# Deployment readiness alone does not prove the kube-proxy rules and the
# webhook endpoint exist; the E2E suite uses the same probe.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

timeout=${1:-120}
probe=config/samples/zk_v1alpha1_zookeepercluster.yaml
deadline=$((SECONDS + timeout))
while true; do
    if output=$(kubectl create --dry-run=server -f "$probe" 2>&1); then
        echo "admission webhook is ready"
        exit 0
    fi
    # An existing instance means admission already ran and answered.
    case "$output" in
        *AlreadyExists*|*"already exists"*)
            echo "admission webhook is ready"
            exit 0
            ;;
    esac
    if ((SECONDS >= deadline)); then
        echo "admission webhook not ready after ${timeout}s: $output" >&2
        exit 1
    fi
    sleep 2
done
