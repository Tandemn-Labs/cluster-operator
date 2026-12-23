# Cluster resource map reporting

Install the operator CRDs, then apply a manager-authored `ClusterProfile/default`.
`config/samples/planner_v1alpha1_clusterprofile.yaml` shows the configuration shape.
Use the same cluster ID in the one long-lived ClusterPlan.

The manager requires `--resource-map-endpoint=host:port` and exits before
connecting to Kubernetes if the endpoint is missing or blank. Pass
`RESOURCE_MAP_ENDPOINT=host:port` to `make run`, `make deploy`, or
`make build-installer`. For a custom Kubernetes deployment, set the flag in
the manager container's `args`.

The connection uses plaintext gRPC. Use a trusted private network or an
authenticated tunnel.
The leader submits an initial snapshot, then a new snapshot every minute.
Reporting failures do not stop ClusterPlan reconciliation.
Set the control plane's `CLUSTER_TIMEOUT` longer than one reporting interval
(for example, five minutes).

The profile selector controls reporting only, not workload placement.
Nodes need `node.kubernetes.io/instance-type` and an accelerator-model label.
GCP defaults to `cloud.google.com/gke-accelerator`, with fallback to
`nvidia.com/gpu.product`. Other providers use the latter by default.
The profile can select another model label and override interconnects.

All capacity belongs to the `default` pool. A node-type ID equals its instance
type, which must identify one homogeneous whole-GPU configuration. Prices are
unknown (`""`), availability is RESERVED, and fabric/pool bounds are omitted.
Discovery/accounting currently uses the NVIDIA Device Plugin's `nvidia.com/gpu`.
MIG, GPU sharing, and known fractional G4 instances are excluded.

Unhealthy/unselected nodes are excluded. Taints are ignored. Cordoned nodes
remain visible only while they host nonterminal Tandemn Pods; anonymous external
allocations block their remaining GPUs. Other nonterminal external Pods also
appear anonymously. CPU and memory consumption are not modeled by this proto.

Chains come only from existing accelerator-bearing Pods. Multi-pod workers use
LWS/Grove grouping labels; missing Pods are not synthesized. Reservations
account for `max(0, max-chains - existing-chains)` additional copies of the
frozen per-chain requirements. No autoscaler targets are inspected.
Draining rank status remains until its descendant Pods release their allocations.

`ClusterProfile.status` exposes the durable logical counter, latest plan ID seen,
last successful submission time, and Reporting condition. Preserve this status
when restoring/replacing the profile: resetting it can leave counters behind
the resource-map service's durable high-water mark.

The generated gRPC client comes from the public `github.com/Tandemn-Labs/tdcp/resource-map`
module pinned in `go.mod`. Build the image with `make docker-build`; the bindings
download without GitHub credentials.
