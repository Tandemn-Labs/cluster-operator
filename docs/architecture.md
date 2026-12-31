# Architecture of the cluster operator

The cluster operator has 2 key responsibilities: (A) Continuously reconcile the ClusterPlan into downstream framework-specific resources or built-in K8s resources; (B) Periodically produce the ClusterResourceMap (CRM) and submit it to the resource-map gRPC service in the Tandemn control plane.

Overall, the cluster operator is made to be modular and adaptable, in order to accommodate different inference frameworks and execution engines.

## Reconciling the ClusterPlan

The ClusterPlan is essentially a list of ranks. Each rank specifies the machine, the parallelism config, and the execution (framework + engine). The operator reconciles using a collection of adapters. For each rank, the operator chooses the appropriate framework adapter (e.g. Dynamo + vllm, llm-d + SGLang) to reconcile that rank and produce the downstream resources.

### Dynamo

Each Dynamo rank reconciles into one DGD, with a frontend, a planner and the aggregated worker.

## Producing the resource map

The resource map is made by combining a few sources: ClusterProfile + ClusterPlan (Both spec & status) + Nodes + Pods

The nodes and pods are watched by cached informers, and the pods are indexed based on whether they use GPUs or not. There is a separation, first grabbing the current view of the nodes and pods from the informer in one pass, then building the CRM exclusively with the information gathered. This is in contrast to grabbing the information as we build the resource map. This separation can be seen in Collector.Collect(), during the portion where information is processed, there should be no more calls to the API or cache.