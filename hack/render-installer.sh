#!/usr/bin/env bash
set -euo pipefail

kustomize=$(realpath "$(command -v "$1")")
shift

# Kustomize edits in place; keep each installation's image and endpoint out of the shared base.
workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT
cp -R config "$workdir/config"
(
    cd "$workdir/config/manager"
    "$kustomize" edit set image "controller=$IMG"
    "$kustomize" edit add patch --kind Deployment --name controller-manager --patch "- op: add
  path: /spec/template/spec/containers/0/args/-
  value: |-
$(printf '%s\n' "--resource-map-endpoint=$RESOURCE_MAP_ENDPOINT" | sed 's/^/    /')"
) >&2
"$kustomize" build "$workdir/config/install" "$@"
