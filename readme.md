# Carbon Backpressure Controller

A Go service that adjusts the `maxReplicaCount` of configured KEDA `ScaledObject`s using electricity price, estimated grid carbon intensity, and queue urgency. It polls once per minute and patches KEDA objects; KEDA remains responsible for scaling workloads from their configured triggers.

## How it works

Each reconciliation:

1. Reads the current day-ahead spot price and the latest generation mix for the cluster's ENTSO-E bidding zone.
2. Inspects each configured RabbitMQ queue, SQS queue, or Kafka consumer group/topic.
3. Computes a desired maximum replica count. Cheap, low-carbon electricity allows more capacity; expensive, carbon-intensive electricity limits it. Queue urgency gradually overrides that limit as work approaches its SLA.
4. Patches `spec.maxReplicaCount` on the corresponding KEDA `ScaledObject`.

An empty queue targets the workload's `min_replicas`. Price data is kept in an in-memory cache and refreshed when less than six hours of future prices remain. Transient ENTSO-E requests are retried. If price retrieval fails and no current cached price is usable, that cycle leaves existing KEDA limits unchanged. Carbon data uses a recent cached sample for up to 30 minutes; when no sufficiently recent sample exists, the controller uses the configured carbon midpoint. A queue-inspection error falls back to grid-only scaling and assumes backlog exists.

The default score weights spot price at 60% and carbon intensity at 40%. SLA urgency begins boosting the score after 50% of the configured deadline. At 90% urgency or above, the controller applies the desired maximum immediately. Ordinary maximum changes have a one-replica deadband and are limited to two replicas per reconciliation to reduce oscillation.

## Requirements

- A Kubernetes cluster with KEDA installed and the referenced `ScaledObject`s already created.
- Permissions to list Kubernetes Nodes and to get and patch the configured KEDA `ScaledObject`s.
- Network access from the controller to ENTSO-E and each configured broker/lag endpoint.
- An ENTSO-E API security token.
- AWS credentials and SQS permissions when using the `sqs` inspector.
- Go version declared in `go.mod` for local builds, or Docker for building the container image.

## Configure workloads

The controller reads a JSON array from `WORKLOADS_CONFIG`; if unset, it reads `workloads.json` from the current directory. Each entry maps one queue/topic to one namespaced KEDA object.

| Field | Meaning |
| --- | --- |
| `namespace` | Namespace containing the KEDA ScaledObject. Defaults to `default`. |
| `keda` | ScaledObject name to patch. Required. |
| `min_replicas` | Lower bound used by the decision function. Defaults to `1`. |
| `max_replicas` | Upper bound used by the decision function. Defaults to `10`; must be at least the minimum. |
| `queue` | `rabbitmq`, `sqs`, `kafka`, or `none`. |
| `queue_name` | RabbitMQ/SQS queue name or URL, or Kafka topic. Required for broker-backed queues. |
| `sla_deadline` | Maximum queue wait, such as `30m` or `1h`. Defaults to `30m`. |
| `endpoint` | RabbitMQ Management API base URL or Kafka/Burrow lag API base URL. |
| `vhost` | RabbitMQ virtual host. Defaults to `/`. |
| `consumer_group` | Kafka consumer group used for the lag query. |
| `username`, `password` | RabbitMQ Management API credentials. |
| `aws_region` | AWS region for SQS. |
| `max_lag_hint` | Kafka topic lag corresponding to full SLA urgency. Defaults to `5000`. |

The repository's [workloads.json](workloads.json) shows a RabbitMQ and Kafka example. `queue: "none"` selects grid-only scaling; it assumes backlog exists because it cannot inspect a queue.

Broker-specific setup:

- **RabbitMQ:** enable/reach the Management API. Set `endpoint`, `queue_name`, and credentials; `vhost` is optional. The endpoint should be the API base, for example `http://rabbitmq.rabbitmq.svc.cluster.local:15672`.
- **SQS:** set `aws_region` and `queue_name`. The value may be an SQS URL or a queue name. Queue-name resolution occurs at startup. The AWS SDK default credential chain is used, so configure workload identity/IRSA or another supported AWS credential source. The role needs `sqs:GetQueueUrl` and `sqs:GetQueueAttributes` for the target queue.
- **Kafka:** the current inspector expects a Burrow-compatible endpoint at `/v3/kafka/local/consumer/{group}/lag`. It reads the configured topic's total lag or sums that topic's partition lag from the response. Set `endpoint`, `consumer_group`, `queue_name` (topic), and optionally `max_lag_hint`.

Invalid or duplicate namespace/ScaledObject targets, invalid replica ranges, unsupported queue types, missing required broker settings, and non-positive SLA deadlines cause startup to fail.

## Grid configuration

The controller selects the ENTSO-E bidding zone once at startup. It uses `ENTSOE_EIC_OVERRIDE` when set. Otherwise, it examines Ready Kubernetes worker nodes, their provider IDs, and `topology.kubernetes.io/region`; supported cloud-region mappings are in [eic_resolver.go](eic_resolver.go). Conflicting regions that map to different bidding zones fail startup. For local clusters or unmapped regions, set the override to the correct ENTSO-E EIC.

Decision thresholds can be set through environment variables:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `GREEN_CARBON_LIMIT` | `150` | Carbon intensity treated as fully green, in gCO2/kWh. |
| `DIRTY_CARBON_LIMIT` | `450` | Carbon intensity treated as fully dirty, in gCO2/kWh. |
| `CHEAP_PRICE_EUR` | `40` | Spot price treated as fully cheap, in EUR/MWh. |
| `EXPENSIVE_PRICE_EUR` | `130` | Spot price treated as fully expensive, in EUR/MWh. |

Dirty must be greater than green, and expensive must be greater than cheap. The controller validates these values at startup.

**ENTSO-E token:** `main.go` currently initializes the token directly in source; it does not read `ENTSOE_API_TOKEN` from the environment despite the startup error text. Insert your token into the `token` initializer before building, and do not commit a real token.

## Run locally

Use a kubeconfig with the required Node and KEDA permissions. Set an EIC override when the local cluster has no mapped cloud topology.

```powershell
$env:ENTSOE_EIC_OVERRIDE = "10Y1001A1001A82H"
$env:WORKLOADS_CONFIG = ".\workloads.json"
go test ./...
go run .
```

The health and metrics server listens on `:8080` by default. Override it with `METRICS_ADDR` if needed. Local execution still requires reachable broker endpoints and AWS credentials for configured SQS targets.

## Build and deploy to Kubernetes

The supplied [Dockerfile](Dockerfile) builds a static Linux binary and runs it as a non-root user. The sample deployment and permissions are in [deploy/controller.yaml](deploy/controller.yaml).

1. Build and push the image to a registry reachable by your cluster:

   ```sh
   docker build -t registry.example.com/carbon-backpressure-controller:1.0.0 .
   docker push registry.example.com/carbon-backpressure-controller:1.0.0
   ```

2. Edit `deploy/controller.yaml` before applying it:
   - Replace `carbon-backpressure-controller:latest` with the image you pushed.
   - Update the ConfigMap's `workloads.json` with your namespaces, ScaledObjects, queue settings, and broker endpoints.
   - Ensure the target namespaces exist (create `ai-workers` if you are using the sample).
   - Add `ENTSOE_EIC_OVERRIDE` to the Deployment's `env` list for clusters without a supported, uniform node topology, for example with value `10Y1001A1001A82H`.
   - Add any non-default grid threshold variables from the table above to the Deployment's `env` list.

3. Apply the manifest:

   ```sh
   kubectl apply -f deploy/controller.yaml
   kubectl -n kube-system rollout status deployment/carbon-backpressure-controller
   kubectl -n kube-system logs -f deployment/carbon-backpressure-controller
   ```

The sample deployment runs two replicas. Leader election through a Kubernetes Lease ensures only one performs reconciliation at a time. The manifest grants Node read access cluster-wide, Lease access in `kube-system`, and access to the two example ScaledObjects in `ai-workers`. If workloads live in other namespaces or use different ScaledObject names, add a namespaced Role and RoleBinding granting `get` and `patch` on those objects to the controller ServiceAccount.

The workload configuration is loaded at process startup. After changing the ConfigMap, restart the Deployment so the controller reloads it:

```sh
kubectl -n kube-system rollout restart deployment/carbon-backpressure-controller
```

For SQS, associate the controller ServiceAccount with the appropriate AWS workload identity and queue permissions in your cluster. The sample manifest does not configure provider-specific AWS identity annotations.

## Health and metrics

- `GET /healthz` returns HTTP 200 while the process is alive.
- `GET /readyz` returns HTTP 200 only on the current leader; followers return HTTP 503.
- `GET /metrics` exposes Prometheus text metrics for grid inputs and freshness, queue depth, queue-age metric availability, SLA ratio, target maximum replicas, reconciliation duration, and controller errors.

The Deployment includes probes and a Service on port `8080`. Pod scrape annotations are included for Prometheus setups that honor `prometheus.io/*` annotations.

## Troubleshooting

- **Topology detection fails:** check node region/provider labels or set `ENTSOE_EIC_OVERRIDE` to the appropriate bidding-zone EIC.
- **Startup config validation fails:** check JSON syntax, unique `namespace`/`keda` pairs, replica bounds, SLA duration strings, and required broker fields.
- **Queue inspection fails:** verify DNS/network access and API paths/credentials. For Kafka, verify the Burrow response contains topic totals or partition lag for the configured topic.
- **KEDA patch is forbidden or not found:** verify KEDA is installed, the ScaledObject exists, and the controller's RoleBinding covers its namespace and name.
- **Price data is unavailable:** the controller retains existing KEDA limits for that cycle if there is no usable current cache entry. Check ENTSO-E reachability and the token configured in the built binary.

