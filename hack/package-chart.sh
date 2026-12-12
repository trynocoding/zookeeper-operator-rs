#!/usr/bin/env bash
# Verify the defaults in the actual release archive, before pushing any tags.
set -euo pipefail
version=${1:?semver required}
repository=${2:?image repository required}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
chart="$work/zookeeper-operator-rs"
cp -R charts/zookeeper-operator-rs "$chart"
# The repository comes from GitHub's owner/repo, not a Helm render override.
[[ $repository =~ ^ghcr\.io/[a-z0-9_.-]+/[a-z0-9_.-]+$ ]]
sed -i "/^image:$/,/^[^ ]/s|^  repository: .*|  repository: $repository|" "$chart/values.yaml"
helm package "$chart" --version "$version" --app-version "$version" --destination "$work"
archive="$work/zookeeper-operator-rs-${version}.tgz"
helm template zookeeper-operator "$archive" --namespace zookeeper-operator-system \
  --kube-version 1.35.0 > "$work/rendered.yaml"
images=$(sed -nE '/^[[:space:]]*image:/ { s/^[[:space:]]*image:[[:space:]]*//; s/^"//; s/"$//; p; }' "$work/rendered.yaml")
[[ -n $images ]] || { echo 'no container images found' >&2; exit 1; }
while IFS= read -r image; do
    if [[ $image != "$repository:$version" ]]; then
        echo "chart references $image, expected $repository:$version" >&2
        exit 1
    fi
done <<< "$images"
mv "$archive" .
