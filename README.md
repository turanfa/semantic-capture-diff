# Semantic Capture Diff

Semantic Capture Diff (SCD) is a Kubernetes-focused capture, comparison, and reporting tool for platform engineering and operations teams.

SCD captures platform state at different points in time and compares those captures semantically. The goal is to highlight meaningful operational changes while suppressing noisy Kubernetes churn that usually makes raw YAML diffs difficult to review.

## Project status

Early-stage open source project under active development.

The current focus is building a practical foundation for Kubernetes maintenance validation, drift detection, and human-readable operational reporting. Interfaces, schemas, and report formats may change before a stable release.

## Why

Platform engineers frequently need to answer questions such as:

- What changed during a maintenance window?
- Did a Kubernetes or platform upgrade introduce unexpected configuration drift?
- Are there new operational risks after a deployment?
- Which changes are meaningful, and which are normal Kubernetes noise?
- Can a change review be summarized clearly for operators and stakeholders?

Traditional YAML diffs often produce large outputs full of transient runtime changes. SCD aims to provide concise, operationally useful answers.

## Features

### Capture cluster state

Capture Kubernetes platform state at any point in time.

Typical capture points include:

- Before maintenance
- After maintenance
- Before upgrades
- After upgrades
- During incident investigations

### Semantic comparison

Compare two captures and focus on meaningful changes such as:

- Configuration drift
- Resource changes
- Health changes
- Platform component changes
- Workload and namespace-level differences

instead of transient runtime churn.

### Noise suppression

Reduce noise from fast-changing Kubernetes resources such as:

- Pods
- ReplicaSets
- Endpoint updates
- Runtime-generated metadata
- Other rapidly changing operational objects

### Human-readable reports

Generate reports suitable for:

- Change reviews
- Maintenance reports
- Platform validation
- Incident analysis
- Operational documentation

### Extensible architecture

SCD uses a provider and plugin-oriented architecture so additional platforms and resource families can be added over time.

Current design targets include:

- Kubernetes workload clusters
- Namespace-scoped captures
- Supervisor-style management clusters
- Future provider extensions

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

## AI-assisted operations vision

SCD is designed to produce structured, explainable change data that can be used by AI systems to assist platform engineers.

Potential AI-assisted workflows include:

- Summarizing semantic diffs in plain language
- Classifying changes by operational risk
- Producing maintenance reports from pre/post captures
- Explaining configuration drift
- Highlighting changes that require manual review
- Generating operator-friendly upgrade validation summaries

The project goal is not to replace engineering review, but to reduce review noise and help engineers focus on meaningful changes faster.

## Security and data handling

This repository intentionally avoids environment-specific sample data, internal hostnames, private IP ranges, credentials, and real cluster names.

Users should review generated captures and reports before sharing them outside their own environment.

## Installation

For local development:

```bash
python3 -m pip install -e .
```

## Documentation

Additional design notes are available in:

```text
docs/design.md
```

## Roadmap

Planned areas of development:

- Additional Kubernetes resource families
- Enhanced semantic classification
- AI-assisted change summaries
- Risk scoring
- HTML reporting
- Capture visualization
- More examples using synthetic Kubernetes data
- Stable release packaging

## Contributing

Contributions, issues, and design feedback are welcome once the project structure and initial APIs are stabilized.

## License

License to be finalized before the first tagged release.