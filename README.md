# Semantic Capture Diff

Semantic Capture Diff (SCD) is a Kubernetes-focused capture, comparison, and reporting tool designed for platform engineering and operations teams.

Instead of comparing raw Kubernetes resources line-by-line, SCD performs semantic comparisons that highlight meaningful operational changes while suppressing noisy Kubernetes churn.

## Why

Platform engineers frequently need to answer questions such as:

- What changed during a maintenance window?
- Did a platform upgrade introduce unexpected configuration drift?
- Are there new operational risks after a deployment?
- Which changes are meaningful and which are normal Kubernetes noise?

Traditional YAML diffs often produce large amounts of output that are difficult to review.

Semantic Capture Diff aims to provide concise, operationally useful answers.

## Features

### Capture cluster state

Capture Kubernetes platform state at any point in time.

Examples:

- Before maintenance
- After maintenance
- Before upgrades
- After upgrades
- During incident investigations

### Semantic comparison

Compare two captures and focus on:

- Configuration drift
- Resource changes
- Health changes
- Platform component changes

instead of transient runtime churn.

### Noise suppression

Reduce noise from resources such as:

- Pods
- ReplicaSets
- Endpoint updates
- Other rapidly changing runtime objects

### Human-readable reports

Generate reports suitable for:

- Change reviews
- Maintenance reports
- Platform validation
- Operational documentation

### Extensible architecture

Provider and plugin architecture allows support for:

- Kubernetes workload clusters
- Namespace-scoped captures
- Supervisor-style management clusters
- Additional future platforms

## Example workflow

Capture state before maintenance:

```bash
scd capture --provider kubernetes-workload --cluster example-cluster --label pre-maintenance
```

Capture state after maintenance:

```bash
scd capture --provider kubernetes-workload --cluster example-cluster --label post-maintenance
```

Generate a semantic diff:

```bash
scd diff \
  --from-capture <capture-a> \
  --to-capture <capture-b> \
  --format markdown
```

## Typical use cases

- Kubernetes upgrade validation
- Platform maintenance verification
- Configuration drift detection
- Incident investigation
- Change management reviews
- AI-assisted operational reporting

## Project status

Early-stage project under active development.

Interfaces, schemas, and report formats may change.

## Documentation

Additional design notes are available in:

```text
docs/design.md
```

## Roadmap

Planned areas of development:

- Additional Kubernetes providers
- Enhanced semantic classification
- AI-assisted change summaries
- Risk scoring
- HTML reporting
- Capture visualization

## License

TBD