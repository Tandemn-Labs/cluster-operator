# cluster-operator

Tandemn's per-cluster operator reconciles a cluster-scoped `ClusterPlan` into
`nvidia.com/v1beta1` DynamoGraphDeployments (DGDs). The initial adapter supports
online, aggregated vLLM serving.

## Prerequisites

- Go 1.27.3+ for development.
- Dynamo Operator **1.7.0** and its CRDs installed and watching the workload namespace.
- NVIDIA Device Plugin exposing `nvidia.com/gpu`.
- **Grove or LeaderWorkerSet** configured in Dynamo for multi-node chains.
- Nodes labeled `node.kubernetes.io/instance-type` with the plan's `node-type-id`.

The Dynamo Go module is pinned to the v1.7.0 release commit. Its runtime image
bundles vLLM **0.33.0**, which is the exact `engine-version` used by the default
profile. The planner uses the dedicated `dynamo-planner:1.7.0` image; backend
runtime images do not include all planner dependencies. The operator manages
DGDs; Dynamo manages their Pods, Services, planner RBAC and scaling adapters.

## Install and run

Using the intended kubeconfig context:

```sh
# Installs Tandemn's CRDs and the default profile in namespace default.
make install
make run
```

To deploy the controller in-cluster:

```sh
make docker-build docker-push IMG=<registry>/cluster-operator:<tag>
make deploy IMG=<registry>/cluster-operator:<tag>
```

`config/install` combines the controller deployment with the pre-installed
profiles. Profiles retain their well-known names and workload namespace, outside
the manager's name-prefix/namespace transformations. `make build-installer`
includes them in `dist/install.yaml`; install CRDs before applying custom
resources from a bundle on a fresh cluster.

Edit the model, instance type and GPU sizes in
`config/samples/planner_v1alpha1_clusterplan.yaml` for your cluster, then:

```sh
kubectl apply -f config/samples/planner_v1alpha1_clusterplan.yaml
kubectl get clusterplan clusterplan-sample -o yaml
kubectl get dgd -n default
```

The sample includes both single-node and multi-node ranks. For a small smoke
test, use one rank with `Qwen/Qwen3-0.6B`, `tp: 1`, `pp: 1`,
`same-node: true`, `min-chains: 1`, and your GPU node's instance-type label.
Once its DGD is ready, port-forward Dynamo's frontend Service and send a
request to `/v1/chat/completions`:

```sh
kubectl get services -n default
kubectl port-forward -n default svc/<dgd-name>-frontend 8000:8000
```

```sh
curl http://localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"Qwen/Qwen3-0.6B","messages":[{"role":"user","content":"Hello"}],"max_tokens":16}'
```

## Profiles

`InferenceProfile` is namespaced. The controller's `--workload-namespace` defaults
to `default`; it is used for profile lookup and new DGDs. Install profiles and
any referenced Secrets/service accounts in that namespace.

For each new rank, profile resolution is:

1. Select the unique custom profile matching `framework`, `engine`, and
   `engine-version` exactly.
2. If no custom profile matches, fetch `default-dynamo-vllm`.
3. Report an error for ambiguous custom profiles or a missing/incompatible default.

The default is an ordinary YAML object in
`config/profiles/default-dynamo-vllm.yaml`. To customize it, copy that manifest,
give the copy a different name, adjust its settings, and apply it. There is no
compiled-in fallback image.

Profiles can configure each component's image, Pod labels/annotations, env
(including `valueFrom`), CPU/memory/ephemeral-storage resources, node selectors,
tolerations, service account, runtime class and image-pull secrets.
All three `dynamo.frontend`, `dynamo.planner` and `dynamo.worker` blocks are required.
Leave the planner's `service-account-name` unset: Dynamo supplies its service
account and RBAC. The adapter sets its Deployment update strategy to `Recreate`
so planners with different bounds do not overlap during a Deployment rollout.
`resource-metadata` applies to the DGD; component `pod-metadata` applies to Pods.
For custom image tags, set `dynamo.runtime-version` to the actual Dynamo version.
The profile's engine version must describe the engine actually in the image.

The rank owns model, TP/PP, GPU quantities and worker instance type. Profiles
cannot override those settings, operator identity metadata, or device/discovery
identity environment variables. The default uses public images/models and
does not require an access-token Secret; gated models can use an env secret reference.

## Reconciliation semantics

- Update the **same ClusterPlan object** for each plan revision.
- One DGD per `(job-id, rank-id)`, with one frontend, one planner, and initially
  `min-chains` worker replicas.
- `same-node: true`: one worker Pod per chain, with `TP × PP` GPUs.
- `same-node: false`: `PP` worker Pods per chain, each with `TP` GPUs.
  `pp: 1` is rejected in this mode. Dynamo supplies leader/worker coordination.
- `node-type-id` becomes the worker's `node.kubernetes.io/instance-type` selector.
  `pool-id` is part of the execution identity; pool-based placement is not implemented yet.
- Tandemn owns the chain bounds; Dynamo Planner owns the current worker replica
  count through its scaling adapter. Online Dynamo ranks require
  `1 <= min-chains <= max-chains`; equal bounds request a fixed chain count.
- The planner runs in aggregated `throughput` optimization mode, with
  `min_endpoint = min-chains` and `max_gpu_budget = max-chains × TP × PP`.
  Dynamo supplies the worker forward-pass metrics used for throughput scaling.
- Stable job/rank IDs retain their DGD and worker execution configuration.
  Bounds updates modify the planner's inline `--config` JSON and restart the
  planner. Autoscaling briefly pauses, then converges into the new range.
  Reconciliation preserves autoscaler-selected worker replicas.
  Changing execution settings requires a **new rank ID**.
- The resolved profile is checkpointed in ClusterPlan status before creation.
  Profile edits and default-profile upgrades affect new ranks. A deleted DGD is
  recreated using the retained configuration.
- Engine argument keys are long flag names without `--`; values are passed as
  single argv elements. An empty string means a bare flag. Model, parallelism,
  distributed-launch and disaggregation arguments are reserved.
- All ranks are validated before resource writes. Failed validation/application
  preserves existing resources and prevents pruning. Kubernetes writes are not
  transactional; successfully created/scaled ranks converge on the next retry.
- Removed ranks are pruned after successful application. An empty rank list
  removes all owned DGDs. Deleting the ClusterPlan uses Kubernetes garbage collection.
- `Applied` reports accepted resources; `Ready` reflects current-generation
  Dynamo readiness. No Pods are reported ready merely because the DGD was created.

Batch execution, other frameworks, disaggregated serving, and resource-map
reporting are not implemented yet.
The adapter's bounds contract supports fixed-count batch execution through equal
bounds. Existing pre-planner DGDs and saved profiles are not migrated; roll out
the updated CRDs and profiles with fresh ClusterPlans.

## Checks

```sh
make test
make lint
make build
```

Controller tests run a real API server and the controller with watches and its
generated RBAC permissions, using the DGD CRD from the pinned Dynamo Go module.
They test schemas, ownership, profile resolution, bounds updates, preservation of
autoscaler-selected replicas, recovery and pruning. They do not start Dynamo,
its admission webhooks, or GPU workloads.

`make test-e2e` uses an isolated Kind cluster and installs the upstream DGD CRD
to test the deployed controller and Kubernetes garbage collection. A GPU-cluster
smoke test is still required to verify actual single-/multi-node serving.
For autoscaling, apply load and verify the worker count stays within the configured
bounds. Change each bound independently and check that the DGD identity and
surviving worker Pod UIDs are retained while the planner restarts and scaling
converges. Repeat for the cluster's Deployment/LeaderWorkerSet or Grove provider.
