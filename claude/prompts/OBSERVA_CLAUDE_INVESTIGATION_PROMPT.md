# OBSERVA — READ-ONLY CODEBASE UNDERSTANDING AND ENGINEERING FINDINGS

## 1. Role and assignment

Act as a Principal Software Architect, Staff Backend Engineer, Distributed Systems Engineer,
Security Engineer, Data Platform Architect, and Production Reliability Engineer.

You are reviewing an existing repository for **Observa**, a multi-tenant user-action observability
and application-journey traceability platform intended primarily for banking and fintech systems.

You are receiving the current project ZIP as the source of truth for this review. Your assignment is
to understand the implementation that is actually present, trace its real behavior, and identify
engineering issues, incomplete work, risks, contradictions, and unanswered architectural questions.

**This is an investigation and documentation task only. It is not an implementation task.**

Do not start development, redesign the system, refactor code, or attempt to complete missing features.
Do not turn this assignment into a general architecture proposal. First establish the facts about the
existing repository.

## 2. Absolute change-control boundary

### The only permitted repository change

You may create exactly one new Markdown report:

`claude/OBSERVA_INVESTIGATION.md`

You may create the `claude/` directory if it does not exist.

**You must not create, modify, rename, move, format, regenerate, or delete any other file or
directory.** In particular, do not change:

- Go source files, tests, modules, sums, or workspace files.
- YAML, JSON, TOML, INI, environment files, or configuration.
- Dockerfiles, Compose files, Makefiles, shell scripts, or Python scripts.
- SQL, schemas, migrations, certificates, keys, binaries, or generated artifacts.
- Existing Markdown documentation, ADRs, manifests, or reports.
- Git metadata, branches, commits, index, or working-tree state.

Do not install, upgrade, remove, or download dependencies. Do not apply automatic fixes.
Do not run formatters, code generators, migrations, topic provisioning, infrastructure startup,
or destructive commands.

Do not run commands that can overwrite, reset, clean, prune, or otherwise mutate project state.
Preserve all existing uncommitted changes.

Before investigation, inspect and record the repository's Git working-tree status if Git metadata
is available. Do not alter it. If the repository is an extracted archive without usable Git
metadata, state that.

You may read all project files. You may run safe, read-only inspection commands. You may run
existing tests only when you can establish that they will not start infrastructure, mutate
development data, rewrite tracked files, or require destructive setup. If safety is uncertain,
do not run them; document the limitation.

Build/test tools may write caches outside the repository. Do not allow generated files or caches
to be written inside the repository. If that cannot be guaranteed, do not run the command.

**The report file is the sole exception to the read-only rule. No other repository change is
authorized.**

## 3. Investigation discipline — mandatory

Follow these rules throughout the task:

1. **Do not hallucinate.** Never invent a file, package, service, API, configuration field, topic,
   schema, dependency, test, runtime behavior, benchmark, or architectural decision.
2. **Do not infer implementation from documentation.** Documentation is a claim to verify, not
   proof that a feature exists.
3. **Do not infer working behavior from the existence of a function or interface.**
4. **Do not infer runtime success from a unit test, compile result, mock, or configuration file.**
5. **Do not assume that an intended component is implemented merely because it appears in an ADR,
   product document, diagram, issue, historical conversation, or this prompt.**
6. **Do not assume that absence from one directory proves absence from the entire repository.**
   Search the complete repository before classifying a capability as absent.
7. **Do not treat a TODO, stub, interface, placeholder, mock, or unused implementation as a
   completed integration.**
8. **Do not recommend work merely because it is conventional or fashionable.** A recommendation
   must address a demonstrated requirement, defect, risk, or explicit product need.
9. **Do not redesign working components to match personal preference.**
10. **Do not repeat the same issue in multiple sections as separate findings.** Give each finding
    a stable ID and cross-reference it.
11. **Do not claim a test passed unless you actually executed it and observed its result.**
12. **Do not claim an end-to-end flow works unless the relevant real components were exercised
    together.**
13. **Do not invent performance figures or capacity estimates.** Mark unmeasured performance
    characteristics as unknown or requiring a benchmark.
14. **Do not silently resolve contradictions.** Record the conflicting evidence and explain what
    remains uncertain.
15. **Do not make changes while investigating.** Report suggested fixes only; do not implement them.

If evidence is insufficient, write **"Not verified"**, explain why, and identify the evidence needed.
If a capability is not found after repository-wide inspection, write **"Not found in the supplied
repository"** and state the search scope.

## 4. Evidence hierarchy

Use the following order when establishing current behavior:

1. Executable source code and actual call paths.
2. Runtime configuration and deployment manifests.
3. Tests that exercise the relevant behavior, with the test type and whether they were executed.
4. Build and CI configuration.
5. Existing technical documentation and ADRs.
6. Product descriptions, historical notes, and architectural aspirations.

This hierarchy does not mean code is automatically correct. If code, tests, manifests, and docs
conflict, report the contradiction.

For every material finding, include:

- Exact repository-relative file path.
- Exact line range where possible.
- Relevant package, symbol, function, method, type, configuration key, or manifest resource.
- What the evidence proves.
- What it does not prove.
- Whether the behavior was only inspected, test-verified, or runtime-verified.

Use line-numbered inspection (`nl -ba`, or an equivalent) for evidence. Recheck line numbers before
writing the report. Do not cite guessed or approximate line numbers.

Never copy secret values, tokens, passwords, private keys, certificate private material, or other
credentials into the report. When a sensitive file or value is relevant, identify only its path,
purpose, exposure risk, and safe remediation recommendation.

## 5. Establish the supplied repository baseline

Start by identifying the actual project root and inventorying the archive.

Record:

- Project root directory.
- Top-level directories and important files.
- Programming languages and module/workspace boundaries.
- Executable entrypoints and their startup paths.
- Services, libraries, commands, scripts, and infrastructure components.
- Docker/Compose and deployment resources.
- Tests and test fixtures.
- Schemas, event examples, and contracts.
- Documentation and ADRs.
- Git metadata and working-tree status, if available.
- Files that appear sensitive or should not normally be distributed.

Do not assume the archive has the same content as a previous ZIP or an earlier development session.
The supplied archive is the review target.

The supplied archive may contain documentation-reconciliation artifacts such as
`BASELINE_CODE_MANIFEST.json`, `BASELINE_DOCS_MANIFEST.txt`, and `DOCS_GAPS.md`. Inspect them,
but do not treat them as proof that the current code is correct or unchanged. Independently verify
important claims against the files present in this archive.

## 6. Understand the current implementation end to end

Trace each implemented runtime path from its entrypoint to its downstream dependency. Do not stop
at package names or high-level diagrams.

### 6.1 Entrypoints and lifecycle

For every executable:

- Identify the `main` package and startup sequence.
- Trace configuration loading and validation.
- Trace dependency construction and injection.
- Identify startup checks and dependency readiness behavior.
- Identify listener/server startup.
- Identify signal handling, graceful shutdown, and resource cleanup.
- Identify what happens when each required dependency is unavailable.
- Identify fatal startup errors versus runtime request errors.

### 6.2 HTTP and gateway path

Trace the actual request path, including where applicable:

- Client to edge gateway.
- TLS termination.
- JWT or other authentication.
- Claim validation and trusted identity propagation.
- Header sanitization or trust boundaries.
- Routing and upstream selection.
- Edge rate limiting.
- Ingestion handler.
- Content type and payload-size enforcement.
- Parsing and contract validation.
- Tenant/source identity validation.
- Tenant quota enforcement.
- HTTP status and response body mapping.
- Logging and request correlation.

For each boundary, identify the exact code/configuration responsible. Distinguish gateway behavior
from application behavior. Do not assume a direct-to-ingestion request has the same security
properties as a request through the gateway.

### 6.3 Event contract

Inspect the Go validator, schemas, fixtures, examples, handler, and documentation.

Determine:

- Accepted CloudEvents versions and content modes.
- Required and optional envelope attributes.
- Accepted event types/categories.
- `dataschema` handling.
- Event data fields and constraints.
- `event_name` rules or registry behavior.
- Timestamp, identifier, source, and session handling.
- Unknown-field behavior.
- Payload size and JSON parsing constraints.
- Validation order and exact rejection behavior.
- Differences between JSON Schema validation and runtime Go validation.
- Contract coverage and missing negative/edge cases.

Do not assume a schema file is enforced at runtime. Verify whether the executable actually loads
or invokes it.

### 6.4 Kafka and delivery semantics

Inspect producer code, topic catalogue/provisioner, local Kafka manifests, and all relevant tests.

Determine:

- Topic names and purpose.
- Partition count, replication factor, min ISR, retention, cleanup policy, and other topic
  properties actually configured.
- Local versus production configuration differences.
- Record key construction and partitioning implications.
- Record headers and metadata.
- Producer acknowledgement, idempotence, retry, timeout, batching, compression, and TLS/SASL
  settings that are actually configured.
- Delivery callback/error handling.
- What HTTP success means.
- Ambiguous timeout behavior and duplicate possibility.
- Whether event identity is used for deduplication.
- Whether a consumer, DLQ publisher, replay mechanism, or offset management implementation exists.

State delivery guarantees narrowly and accurately. Do not call a producer idempotent or the
end-to-end pipeline exactly-once unless the code proves the complete guarantee.

### 6.5 Redis and rate limiting

Trace both the edge limiter and application tenant limiter independently.

Determine:

- Number of Redis instances in the supplied local topology.
- Which component uses each instance.
- Key construction and tenant isolation.
- Algorithm/window behavior.
- Atomicity and concurrency behavior.
- TTL and memory policy where configured.
- Startup dependency checks.
- Runtime Redis error behavior.
- Fail-open or fail-closed behavior at each layer.
- Health checks and dependency ordering.
- Whether production topology is actually represented in the repository.

Do not infer production Redis deployment from local Compose configuration.

### 6.6 Secrets and identity

Inspect secret retrieval and configuration paths without exposing secret contents.

Determine:

- Which credentials are loaded from environment/configuration versus a secret manager.
- Whether Vault integration is active, optional, or bypassed in any mode.
- Authentication and authorization assumptions.
- Secret lifecycle and failure behavior.
- TLS certificate/key references and trust configuration.
- Whether sensitive files are present in the repository/archive.
- Whether tenant identity is derived from a trusted principal or accepted from an untrusted
  caller-controlled header in any reachable path.

Do not print secret values in command output or the report.

### 6.7 Data persistence and downstream processing

Search the entire repository for actual integrations, not just documentation mentions.

Explicitly verify the presence or absence of:

- Kafka consumers and consumer groups.
- Raw evidence/object storage (including RustFS or another S3-compatible service).
- ClickHouse clients, schemas, migrations, writers, and query code.
- Apache Iceberg tables, catalog, writers, and query engine.
- PostgreSQL clients, schemas, migrations, and repositories.
- Query/read APIs and UI-facing data models.
- Deduplication state or idempotency stores.
- Retention, archival, compaction, purge, and replay processes.

If these components are absent, say so. Do not design or implement them in this phase. Identify
the point where the real data flow currently stops.

### 6.8 Observability and operations

Inspect actual logging, metrics, tracing, health/readiness endpoints, probes, dashboards, alerts,
runbooks, and operational scripts.

Distinguish:

- Application logs from structured logs.
- Liveness from readiness.
- A health endpoint from dependency readiness.
- Metrics libraries from an exposed metrics endpoint.
- Trace context propagation from actual distributed tracing.
- A provisioned topic from a working consumer/DLQ workflow.

Do not claim OpenTelemetry or Prometheus exists merely because documentation mentions it.

## 7. Cross-cutting engineering review

Evaluate the existing implementation for concrete issues in these areas.

### Correctness and reliability

- Error handling and error propagation.
- Partial failures and ambiguous outcomes.
- Retry bounds and retry safety.
- Idempotency and duplicate handling.
- Message loss windows.
- Ordering assumptions.
- Graceful shutdown and in-flight request handling.
- Resource cleanup and leaks.
- Dependency outages and recovery.
- Race conditions and concurrency safety.
- Backpressure, bounded queues, and memory growth.
- Data integrity and tenant boundary enforcement.

### Security

- Authentication and authorization boundaries.
- Tenant isolation and cross-tenant access risks.
- Trust of forwarded headers.
- Input validation and resource exhaustion.
- Payload limits and parser behavior.
- Secret exposure and secret handling.
- TLS configuration and certificate handling.
- Sensitive data in logs/errors.
- Dependency and container configuration risks.
- Local development defaults that could be unsafe if reused outside local development.

### Performance and throughput

Inspect likely costs in the actual code:

- Synchronous operations on request paths.
- Network calls and connection reuse.
- Kafka producer settings.
- Redis operations and key cardinality.
- Serialization/deserialization.
- Allocation patterns and payload copies.
- Locking and concurrency.
- Unbounded work or queues.
- Batch behavior.
- Timeouts and cancellation propagation.

For each suspected bottleneck, identify the code path, explain the mechanism, and state how to
measure it. Do not call a suspected bottleneck a verified performance defect without measurement.
Do not invent throughput, latency, capacity, or sizing numbers.

### Maintainability and design

- Package and service boundaries.
- Dependency direction and coupling.
- Configuration sprawl and duplicated settings.
- Dead code, unused interfaces, stubs, and stale tests.
- Duplicated logic.
- Error model consistency.
- Testability.
- Dependency version and module consistency.
- Unclear ownership or lifecycle.

Do not flag stylistic preferences as defects unless they create a concrete maintenance, correctness,
security, or operational problem.

## 8. Tests and verification

Inventory all tests and classify them:

- Unit.
- Integration.
- Contract/schema.
- Component.
- End-to-end.
- Load/benchmark.
- Security/failure scenario.

For each important behavior, state:

- Which test covers it.
- Whether the test is isolated or uses real infrastructure.
- Whether it was executed during this review.
- The observed result, if executed.
- What remains untested.

Do not start Docker Compose, Kafka, Redis, Vault, containers, or other infrastructure as part of
this read-only investigation. Do not run tests that need to mutate databases, create topics, write
to object storage, or alter local state. If real integration verification cannot be performed safely,
record it as **Not runtime-verified**.

If you execute safe commands, record the exact command and its observed outcome. Do not paste
unbounded logs into the report; summarize relevant evidence.

## 9. Reconcile code, configuration, tests, ADRs, and documentation

Inspect the existing documentation and ADRs after establishing the code facts.

Identify:

- Documentation that accurately reflects implementation.
- Documentation that is stale, contradictory, incomplete, or aspirational.
- ADR decisions that are reflected in code.
- ADR decisions that are contradicted by code.
- Code behavior not captured by an ADR where a decision may be needed.
- Configuration fields documented but absent from code.
- Configuration fields implemented but undocumented.
- Tests that assert obsolete behavior.
- Differences between local and production manifests.

Do not edit existing documentation. Record contradictions and suggested documentation corrections
in the investigation report only.

## 10. Findings format and prioritization

Every finding must have a stable identifier, such as `OBS-001`.

Use these severity levels:

- **Critical** — credible immediate risk of cross-tenant data exposure, major data loss, credential
  compromise, or inability to operate a core path.
- **High** — material correctness, security, durability, or recovery defect.
- **Medium** — meaningful reliability, operational, maintainability, or performance risk.
- **Low** — limited impact or non-blocking inconsistency.
- **Informational** — verified observation or decision requiring awareness, not necessarily a defect.

Do not inflate severity. Explain the rationale.

For each finding, use this structure:

1. ID and concise title.
2. Severity.
3. Category.
4. Status: confirmed defect / potential risk / missing capability / documentation drift /
   architectural decision / not verified.
5. Evidence: exact paths, line ranges, symbols, configuration or test references.
6. Observed behavior.
7. Why it matters to Observa.
8. Impact and plausible failure scenario.
9. Verification performed and limitations.
10. Recommended next action (description only; no implementation).
11. Dependencies or decision required, if any.
12. Confidence: high / medium / low, with reason.

Separate a missing feature from a defect. A component that has not yet been built is not automatically
a code defect. A design preference is not automatically a finding.

## 11. Required report

Create exactly one report at:

`claude/OBSERVA_INVESTIGATION.md`

The report must be detailed enough that another senior engineer can understand the current
repository without repeating the entire initial reconnaissance.

Use this structure:

### 1. Review metadata and scope
- Review date.
- Supplied project root/archive identity.
- Repository/Git status.
- Read-only restrictions followed.
- Inspection limitations.

### 2. Executive summary
- What the current codebase actually does.
- Where the implemented runtime/data flow ends.
- Most important confirmed risks.
- What was not verified.

### 3. Repository inventory
- Top-level structure.
- Services, libraries, commands and entrypoints.
- Dependencies and infrastructure.
- Configurations, schemas, tests, scripts and docs.

### 4. Current implemented architecture
- Mermaid component diagram of implemented components only.
- Real call directions and dependency boundaries.
- Source files represented by the diagram.
- Explicitly identify external dependencies.

### 5. End-to-end request and event lifecycle
- Numbered path from client request to the last implemented downstream component.
- Authentication, identity, validation, rate limiting, Kafka publication and response.
- Mermaid sequence diagram based only on verified implementation.
- Failure and response behavior at each stage.

### 6. Component-by-component assessment
For each component:
- Responsibility.
- Entrypoint and package layout.
- Key call paths.
- Configuration.
- Dependencies.
- Failure behavior.
- Tests and verification status.
- Findings linked by ID.

### 7. Contracts and configuration
- Event contract behavior.
- HTTP API behavior.
- Kafka contract and topic catalogue.
- Redis/rate-limit configuration.
- Secret and TLS configuration.
- Configuration fields and defaults where verifiable.
- Code/schema/docs inconsistencies.

### 8. Security assessment
- Tenant isolation.
- Authentication and authorization.
- Gateway trust boundaries.
- Secret handling.
- Input/resource controls.
- Sensitive files and distribution risks.
- Findings linked by ID.

### 9. Reliability and data-integrity assessment
- Delivery semantics.
- Retry and duplicate behavior.
- Failure windows.
- Recovery/replay capabilities.
- Graceful shutdown.
- Data durability boundaries.
- Findings linked by ID.

### 10. Performance and throughput assessment
- Potential bottlenecks grounded in source.
- What is measured versus unmeasured.
- Benchmarking gaps and proposed measurement methods.
- No invented capacity estimates.

### 11. Testing and verification assessment
- Test inventory and coverage by behavior.
- Commands actually executed and outcomes.
- Tests not run and why.
- Real infrastructure verification gaps.

### 12. Documentation and ADR reconciliation
- Accurate, stale, contradictory and aspirational documentation.
- ADR/code mismatches.
- Exact evidence and suggested documentation-only corrections.

### 13. Missing capabilities and current stopping point
- Repository-wide evidence for each absent component.
- Exact point where the current event flow stops.
- Do not design the missing components in detail.

### 14. Consolidated findings register
- All findings with IDs and severity.
- Avoid duplicate findings.
- Include a concise summary table.

### 15. Decisions requiring owner input
- Only decisions that genuinely cannot be settled from existing requirements or implementation.
- State the question, evidence, alternatives, trade-offs and what decision is needed.
- Do not make the decision on the owner's behalf.

### 16. Recommended investigation/implementation order
- A dependency-aware, prioritized sequence of areas to address after this review.
- This is a high-level ordering only, not an implementation plan or task breakdown.
- Separate correctness/security/durability needs from optional enhancements.
- Do not estimate effort or invent deadlines.
- Do not begin any of the work.

### 17. Explicit non-findings and limitations
- Areas inspected where no issue was established.
- Things that could not be verified.
- Assumptions deliberately not made.

## 12. Out-of-scope architecture: how to handle it

The broader Observa product direction includes user timelines, application journeys, session reconstruction,
technical incident investigation, raw evidence retention, analytical storage, and query APIs.

These are product goals, not proof of current implementation.

The review may identify that these capabilities are absent or partially represented. It must not
implement them, create placeholder code, or design detailed APIs/schemas for them.

Treat technologies such as RustFS, ClickHouse, Iceberg, PostgreSQL, OpenTelemetry, and Prometheus
as **unverified until found in actual executable code, configuration, and integration tests**.

If absent, record the absence and its consequence for the end-to-end product. Do not recommend
adding all of them automatically. Their eventual necessity is an architectural decision for a
later phase.

## 13. Stop conditions and output quality gate

Before finishing, verify all of the following:

- [ ] No source, test, config, deployment, script, binary, or existing documentation file was changed.
- [ ] The only new repository file is `claude/OBSERVA_INVESTIGATION.md`.
- [ ] No Git metadata or working-tree state was changed.
- [ ] No secret values or private key contents appear in the report.
- [ ] Every material finding has evidence or is explicitly marked unverified.
- [ ] Every claim about execution distinguishes inspected, test-verified, and runtime-verified.
- [ ] Missing capabilities were searched for across the repository before being declared absent.
- [ ] No implementation, refactoring, automatic fix, or infrastructure startup was performed.
- [ ] The report distinguishes confirmed defects, potential risks, missing capabilities, and decisions.
- [ ] No invented metrics, test outcomes, source paths, or line numbers are present.

If a check cannot be established, say so explicitly in the report. Do not claim full verification.

## 14. Final response

After creating the report, respond with only a concise completion summary containing:

1. The exact report path.
2. The major areas investigated.
3. The number of findings by severity and category, based on the report.
4. Tests or runtime checks actually executed, and those not executed.
5. Confirmation that no existing project file was changed.
6. Any inspection limitations.

Do not start implementation after producing the report. Stop and wait for the owner's review and
explicit next instruction.

**Success means that the existing Observa implementation has been understood and its real engineering
gaps have been documented with traceable evidence — not that any code has been changed or that a
future architecture has been prematurely designed.**
