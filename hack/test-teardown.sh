#!/usr/bin/env bash
# Exercise the actual Make recipes without depending on a live cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PATH="$work:$PATH" LOG="$work/calls"
cat > "$work/kubectl" <<'MOCK'
#!/usr/bin/env bash
set -eu
echo "$*" >> "$LOG"
case "$1 $2" in
    'get crd')
        [[ $CASE != forbidden ]] || exit 1
        if [[ $CASE != absent ]]; then echo crd/zookeeperclusters.zookeeper.operator.io; fi ;;
    'get zookeeperclusters.zookeeper.operator.io')
        [[ $CASE != unavailable ]] || exit 1
        if [[ $CASE == active ]]; then echo zookeepercluster/zk; fi ;;
    'delete zookeeperclusters.zookeeper.operator.io')
        [[ $CASE != timeout ]] || exit 1 ;;
esac
MOCK
chmod +x "$work/kubectl"
run() {
    : > "$LOG"
    local expected=$1 scenario=$2 actual=ok
    shift 2
    CASE=$scenario make --no-print-directory "$@" > "$work/output" 2>&1 || actual=failed
    if [[ $expected != "$actual" ]]; then
        echo "unexpected $actual: $scenario $*" >&2
        head -50 "$work/output" "$LOG" >&2
        exit 1
    fi
}
for scenario in forbidden unavailable active; do
    run failed "$scenario" undeploy
    if grep -q '^delete ' "$LOG"; then exit 1; fi
done
for scenario in absent empty; do
    run ok "$scenario" undeploy DEPLOY_CONFIG=config/default/
    grep -qx 'delete -k config/undeploy --ignore-not-found' "$LOG"
done
run failed empty destroy CONFIRM=no
[[ ! -s $LOG ]]
for scenario in forbidden timeout active unavailable; do
    run failed "$scenario" destroy CONFIRM=yes
    if grep -Eq '^delete (crd|-k|namespace) ' "$LOG"; then exit 1; fi
done
run ok empty destroy CONFIRM=yes DESTROY_TIMEOUT=30s
diff -u - <(grep '^delete ' "$LOG") <<'EXPECTED'
delete zookeeperclusters.zookeeper.operator.io --all -A --wait --timeout=30s
delete crd zookeeperclusters.zookeeper.operator.io --ignore-not-found --wait --timeout=30s
delete -k config/undeploy --ignore-not-found --wait --timeout=30s
delete namespace zookeeper-operator-system --ignore-not-found --wait --timeout=30s
EXPECTED
