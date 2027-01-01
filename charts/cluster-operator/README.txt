Tandemn cluster operator

Install once per cluster. The manager needs a Linux amd64 node, cluster-wide
RBAC, and a reachable resource-map endpoint on a trusted network or tunnel
(plaintext gRPC). Install Dynamo Operator 1.8.0 and its CRDs first. Dynamo
must watch the existing workload namespace. The default vLLM 0.35.0 profile
requires the NVIDIA Device Plugin and a driver compatible with CUDA 13.2.
Multi-node ranks also require Grove v0.2.1-beta1 or later, or LeaderWorkerSet.

Installation

Set VERSION to the published chart version, for example:

  CHART=oci://ghcr.io/tandemn-labs/charts/cluster-operator
  VERSION=0.1.0
  helm upgrade --install cluster-operator "$CHART" --version "$VERSION" \
    --namespace tandemn-system --create-namespace --wait \
    --set-string resourceMapEndpoint="$RESOURCE_MAP_ENDPOINT" \
    --set-string workloadNamespace=default

Set RESOURCE_MAP_ENDPOINT to host:port reachable from the manager Pod.
For private packages, log in with helm registry login ghcr.io and provide
the manager's imagePullSecrets in the release namespace.

When moving from make install and make run, stop the local controller and
add --set defaultProfile.create=false to keep the existing InferenceProfile
under external management. Keep this value on subsequent upgrades. Avoid
make uninstall and make undeploy: both delete Tandemn CRDs and their data.

Apply a cluster-specific ClusterProfile named default separately. See
config/samples/planner_v1alpha1_clusterprofile.yaml in the source repository.
Use the same cluster-id for the long-lived ClusterPlan. Check reporting with:

  kubectl wait --for=condition=Reporting clusterprofile/default --timeout=2m

Upgrades

Helm installs missing CRDs on first install. Before upgrading, set VERSION
to the target chart version, apply its schemas, then repeat the Helm command
with the same installation values:

  helm show crds "$CHART" --version "$VERSION" | kubectl apply -f -

Removal

  helm uninstall cluster-operator --namespace tandemn-system

Uninstall removes the manager, its RBAC, metrics Service and any chart-owned
default InferenceProfile. CRDs, ClusterProfile, ClusterPlan and workloads
remain. Preserve ClusterProfile status to retain the reporting counter.
