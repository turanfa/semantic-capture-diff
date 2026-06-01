# Semantic Capture Diff Design

## 1. High-Level Architecture

The framework is capture-centric. A capture is an immutable historical point in
time with its own identity, timestamp, environment, foundation, provider,
domain, cluster, and optional label. Labels such as `before`, `after`, or
`post-maintenance` are only human hints; the diff engine compares any two
capture IDs.

Pipeline:

1. Provider/domain selection chooses a platform layer such as workload,
   workload-ns, supervisor, or supervisor-ssh.
2. Kubernetes preflight validates the intended context before capture.
3. Foundation context discovery groups available contexts into workload,
   workload-ns, and supervisor targets.
4. Resource plugins collect structured payloads with APIs or `kubectl -o json`.
5. Plugins normalize raw resources into semantic objects.
6. The comparison engine compares normalized objects, not raw YAML.
7. Supporting objects are folded under root objects where possible.
8. The report renderer emits executive summary, severity summary, family
   summary, detailed changes, and appendices.
9. SQLite persistence stores captures, objects, diffs, summaries, and health
   transitions for later querying and Grafana.

## 2. Module and Package Layout

```text
semantic_capture_diff/
  README.md
  pyproject.toml
  docs/design.md
  scd/
    cli.py                 # capture/list/diff/preflight commands
    capture.py             # capture artifacts, batch capture, and kubectl preflight
    diff.py                # semantic comparison and child suppression
    foundations.py         # config-driven foundation loading and context discovery
    model.py               # capture, object, health, diff data model
    persistence.py         # SQLite schema and inserts
    plugin.py              # resource plugin contract
    remote_supervisor.py   # non-interactive remote kubectl for full supervisor capture
    registry.py            # enabled plugin set per provider
    report.py              # JSON and Markdown output
    plugins/kubernetes/
      core.py              # nodes, namespaces, pods
      workloads.py         # deployments, statefulsets, daemonsets, jobs, cronjobs, replicasets
      workload_ns.py       # VM Operator and Cluster API resources from workload namespace contexts
      networking.py        # services, ingress-like resources, endpoints/endpointslices
      storage.py           # PVC, PV, PDB
      platform.py          # Carvel Apps, pkgi, Flux, HelmRelease
```

## 3. Plugin Contract

Each `ResourcePlugin` declares:

- `name`: stable plugin ID, for example `kubernetes.deployments`
- `family`: report grouping, for example `deployments`
- `role`: `primary`, `supporting`, or `ignored_by_default`
- `queries`: structured collection requests
- `semantic_fields`: normalized config fields worth comparing
- `normalize()`: raw API object to `NormalizedObject`
- `compare()`: semantic object comparison and severity mapping

Provider expansion should add a provider collector and resource plugins without
changing the core diff engine. The current Kubernetes providers are:

- `kubernetes-workload`
- `kubernetes-workload-ns`
- `kubernetes-supervisor`
- `kubernetes-supervisor-ssh`

The current CLI-level operational commands are:

- `scd preflight`
- `scd discover-contexts`
- `scd capture`
- `scd capture-all`
- `scd list-foundations`
- `scd diff`
- `scd diff-all`
- `scd list`

## 4. Normalization Strategy

Normalization keeps fields an operator can act on:

- identity: provider, cluster, namespace, kind, name
- capture identity: environment, foundation, provider, domain, label, effective kube context
- ownership: owner chain, root kind/name when resolvable
- config: selected semantic fields only
- health: `healthy`, `unhealthy`, or `unknown` with reason/evidence
- role: primary/supporting/ignored

Noisy fields are excluded by design:

- `metadata.uid`
- `metadata.resourceVersion`
- `metadata.managedFields`
- generated timestamps
- observed generation churn
- controller-generated revision values

Examples:

- Deployment config includes replica target, ready replicas, strategy, selector,
  images, pod template labels, and service account.
- Workload namespace captures normalize VM Operator and Cluster API objects such
  as virtual machines, clusters, machines, machinesets, and kubeadm control planes.
- Service config includes type, selector, ports, cluster IPs, and load balancer
  addresses.
- EndpointSlice config is supporting evidence: ready endpoint count and
  addresses.
- Package/reconciliation objects compare desired spec plus readiness conditions.

## 5. Comparison Strategy

The engine indexes objects by stable semantic identity:

```text
provider/cluster/namespace/kind/name
```

For each primary object:

- created/removed objects are reported directly
- selected semantic fields are compared
- health transitions are classified
- supporting evidence is attached from Pods, ReplicaSets, Endpoints, and
  EndpointSlices

Health transitions:

- `newly_regressed`: healthy -> unhealthy
- `recovered`: unhealthy -> healthy
- `unchanged_healthy`: healthy -> healthy
- `unchanged_unhealthy`: unhealthy -> unhealthy
- `unknown`: missing or indeterminate state

Default reporting emphasizes newly regressed and recovered objects. Unchanged
unhealthy objects are sent to an appendix.

## 6. Noise Suppression Strategy

The framework suppresses child-object churn by role and ownership.

Default primary objects:

- Nodes
- Namespaces
- Deployments
- StatefulSets
- DaemonSets
- Jobs
- CronJobs
- Services
- Ingress, HTTPProxy, Gateway, HTTPRoute
- PVC, PV, PDB
- Carvel Apps
- pkgi/package resources
- Flux Kustomization and source resources
- HelmRelease

Default supporting objects:

- Pods
- ReplicaSets
- Endpoints
- EndpointSlices

Supporting objects are not shown as first-class diff items unless a future
debug mode requests them. Their health and count changes are folded into the
root object when ownership can be resolved.

Examples:

- Deployment image changes and creates a ReplicaSet plus Pods: report the
  Deployment image change and rollout health, not raw ReplicaSet/Pod churn.
- Service selector changes and endpoints drop: report the Service selector
  change and ready endpoint count evidence, not EndpointSlice churn.
- A release that was already unhealthy and stays unhealthy: hide from the main
  report and list in the pre-existing issues appendix.

## 7. Persistence Schema

SQLite is the first persistence layer.

Tables:

- `captures`: capture identity, timestamp, environment, provider, cluster, label
- `capture_objects`: normalized object rows with config/evidence JSON
- `diffs`: compared capture pair and summary JSON
- `diff_details`: per-object diff rows for reports and dashboards
- `health_transitions`: Grafana-friendly transition history

Indexes are provided for:

- provider/cluster/family filtering
- severity and health transition aggregation
- per-object historical lookup

This is intentionally not Prometheus-first. Prometheus can enrich live trend
views later, but semantic comparisons are based on stored captures.

## 8. Sample Output Format

```markdown
# Semantic Capture Diff Report

- From: `20260422T090000Z-prod-kubernetes-workload-payments-pre-12ab34cd`
- To: `20260422T110000Z-prod-kubernetes-workload-payments-post-98ef76aa`
- Clusters checked: payments
- Critical regressions: 1
- Warnings: 1
- Recovered items: 1
- Unchanged pre-existing issues: 2

## Resource Family Summary

- deployments: changes=2, health_regressions=1, config_changes=1, recovered=1
- services: changes=1, health_regressions=0, config_changes=1, recovered=0

## Details

### payments:checkout/Deployment/payment-api

- Severity: `critical`
- Change: `changed`
- Health transition: `newly_regressed`
- Summary: payments:checkout/Deployment/payment-api health regressed
- Config changes:
  - `images`: `["payment:v1.2.3"]` -> `["payment:v1.2.4"]`
- Supporting evidence:
  - Pod/payment-api-7cfbc88d9b-q8kt4 regressed: CrashLoopBackOff
  - ReplicaSet/payment-api-7cfbc88d9b ready replicas changed 3 -> 1

## Appendix: Pre-existing Issues Unchanged

### payments:legacy/HelmRelease/old-adapter

- Health transition: `unchanged_unhealthy`
- Summary: remained unhealthy and is not counted as a new regression
```

## 9. Phased Implementation Plan

Phase 1:

- Implement generic capture IDs and artifact storage.
- Implement workload and supervisor Kubernetes providers.
- Add fail-fast Kubernetes context preflight.
- Add config-driven foundation batch capture.
- Add plugins for requested core, workload, networking, storage, platform, and
  supporting resources.
- Emit CLI, JSON, Markdown, and SQLite outputs.
- Suppress supporting resources in default reports.

Phase 2:

- Improve owner resolution using full UID references and label-based service
  endpoint mapping.
- Add environment-specific plugin profiles for used Flux and ingress CRDs.
- Add report filters by namespace, family, severity, and provider.
- Add unit test fixtures for each plugin family.
- Add optional debug appendix for suppressed child resources.

Phase 3:

- Add Grafana dashboards over SQLite or exported analytical tables.
- Add richer rollout analysis for Deployment/StatefulSet/DaemonSet.
- Add cross-cluster summaries for supervisor-to-workload reconciliation.
- Add import/export bundles for offline review.
- Improve `diff-all` matching when multiple captures share the same label.

## 10. Risks and Tradeoffs

- `kubectl -o json` is operationally simple but slower than client-library
  collection for large estates. A Kubernetes client provider can be added later
  behind the same plugin contract.
- CRD availability varies by environment. Platform plugins are optional by
  default so missing Flux/Carvel/Avi-related CRDs do not fail captures.
- Owner resolution is best-effort in phase 1. Some supporting evidence may stay
  suppressed without being attached if ownership is not resolvable.
- Comparing full custom resource specs can be noisy. Environment-specific
  plugin profiles should narrow fields for heavily customized CRDs.
- SQLite is excellent for operational simplicity but not a long-term warehouse.
  It can be exported or replicated later if retention/query volume grows.

## 11. Supervisor SSH and Future Providers

Some environments expose fuller supervisor visibility only through a remote
wrapper such as `kubectl-supervisor`.

That should not be folded silently into `kubernetes-supervisor`. The cleaner
implementation is a separate provider, `kubernetes-supervisor-ssh`, with
config-driven command execution, for example:

- remote command prefix
- SSH host alias or wrapper command
- credentials handled outside the core capture engine

This keeps local-context capture honest: the local `kubernetes-supervisor`
provider remains RBAC-limited, while `kubernetes-supervisor-ssh` is the full
supervisor capture path when remote non-interactive `kubectl` is available.

## 12. NSX and Avi Integration Recommendations

Treat NSX and Avi as provider plugins, not Kubernetes resource plugins.

Recommended provider model:

- `nsx`: collect Tier-0/Tier-1 gateways, segments, NAT rules, firewall policy,
  load balancer objects where applicable, realized-state health, and alarms.
- `avi`: collect virtual services, pools, pool members, service engines, health
  scores, WAF/policy changes, certificates, and VIP placement.

Normalize them into the same core object model:

- provider, environment, logical cluster or domain
- kind/name
- root ownership when known
- semantic config
- health status and evidence
- primary/supporting role

For Kubernetes integration, add correlation fields rather than coupling:

- Kubernetes Service/Ingress/Gateway references
- VIP/address
- namespace/name annotations
- Avi pool or virtual service IDs
- NSX policy path or segment ID

This keeps Kubernetes semantic diffs readable while allowing later reports such
as: "Gateway changed in supervisor, Service backend endpoints dropped in
workload cluster, Avi pool health regressed."
