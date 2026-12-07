# Working on SIBench

SIBench captures benchmark index operations into immutable Traces for service replay and runs
Pixels experiments over prepared baselines and CDC inputs, including SQL and freshness checks.
Preserve supported source semantics, comparable measurements and reproducible evidence.

## Design principles

1. **Preserve declared source semantics.** Preserve upstream workload behavior, commit/snapshot
   versions, Abort effects, transaction-local reads and complete transaction groups. Trace
   completeness applies to its declared projection; it does not establish full SQL or HTAP
   coverage. Reject unsupported semantics explicitly.
2. **Give shared production behavior one owner.** Keep one authoritative implementation of shared
   rules and isolate backend mechanisms behind common contracts. Keep reference models independent
   of the behavior they validate, whether used by tests or acceptance tools.
3. **Publish immutable, verified artifacts.** Separate generation, backend evaluation and independent
   acceptance. Publish only validated complete inputs with explicit identities. Reject incomplete
   or altered artifacts, and never overwrite existing evidence.
4. **Use comparable replay and measurement rules.** All backends share global send order, same-key
   write ACK and snapshot dependencies, batching and latency definitions. Send order does not imply
   service execution or completion order. Keep logical-operation and RPC counts distinct.
5. **State guarantees precisely.** Preserve timestamp visibility, retained versions, tombstones and
   request-scoped private writes. Index Service has no transaction or Abort RPC; WriteBatch may
   execute partially, without atomic visibility or rollback. Native snapshots and batches alone
   do not satisfy this contract. ACK establishes same-instance visibility; durability and
   cross-instance visibility require separate evidence. Unsupported operations must fail explicitly.
6. **Validate at the boundary that owns the invariant.** Check external inputs and state transitions
   where errors can arise. Internal code may rely on invariants established by construction or
   validation when ownership and immutability preserve them. Passing tests alone do not prove a
   runtime check redundant; identify the guarantee and all callers before removing it. I/O failures,
   concurrency and native lifetimes still require runtime handling.
7. **Treat resource ownership as correctness.** Make resource limits, cancellation and failure
   propagation explicit. Keep backend handles alive until transport, workers and asynchronous
   calls exit. Shutdown timeouts must never release native state still in use.
8. **Choose verification by risk and maintenance cost.** Automate current observable contracts and
   regressions with counterexamples or independent oracles. Matching counts do not establish correct
   values, versions or order. Use bounded execution and output inspection for presentation changes;
   test counts and coverage percentages are not goals. Remove checks whose contract no longer exists.
9. **Measure before optimizing.** Optimize a measured bottleneck with a bounded comparison and a
   preserved correct build. Match inputs, cache/storage conditions, resources and correctness
   checks. Report variation and costs; stop when benefit is noise or complexity outweighs it.

## Start here

Read the relevant contract, then check the implementation and its consumers.

| Work | Contract |
| --- | --- |
| Engines, JNI, dependencies and build entry points | [Build](docs/build.md) |
| Workload selection, configuration and capture | [Generate a Trace](docs/generate.md) |
| Trace encoding, versions and projection | [Trace contract](docs/trace.md) |
| Replay, backends, ACK semantics and statistics | [Index Service](docs/index-service.md) |
| Correctness acceptance and deployment checks | [Validation](docs/validation.md) |
| Pixels preparation and experiments | [Pixels experiments](docs/pixels-experiment.md) |
| Plotting and report analysis | [Plotting](graph/README.md) |

## Workflow

- Stay within the requested scope. Review or research alone does not authorize implementation or
  experiments; historical runs are evidence, not run requests. Proceed within existing authorization.
- Preserve unrelated edits, staging boundaries, active jobs, comparison builds and submodule pins.
  Do not stage, commit, deploy or take over processes without authorization.
- Prefix shell commands with `rtk`; use `rtk proxy` for unsupported commands. Use CodeGraph for
  symbols, callers and impact when its index is current. Use `rtk rg` for exact text, configuration
  and unavailable or stale indexes. Refresh an index only when needed and authorized.
- Keep each change focused on one problem and small enough to review. Include all changes needed
  for that problem; leave unrelated refactoring and formatting out.
- Before changing semantics, architecture or performance, state the evidence, affected behavior and
  intended validation. Update consumers, configuration, entry points, tests and documentation together.
- Remove superseded APIs, aliases and fallbacks after checking consumers and reproduction needs.
  Introduce abstractions only for demonstrated current needs; avoid speculative compatibility or
  negotiation.
- Report findings by severity with concrete triggers and file references. Distinguish confirmed
  defects from hypotheses. Report what changed, why, what checks passed and what remains unverified.

## Ownership, builds and configuration

| Area | Owner |
| --- | --- |
| Configuration, generation, Trace interpretation, scheduling, replay and validation | Java under `src/main/java/org/sibench/` |
| Native instrumentation and thin bindings | `src/main/native/`; engine mechanisms stay upstream |
| CLI orchestration and report analysis | `scripts/`; plotting code and styles in `graph/` |
| Pinned dependencies | `benchmark/`, `index/`, `third_party/`; gitlinks own versions |
| Source workloads, backends, engines, runtime selection | `config/benchmark/`, `config/index/`, `config/engine/`, `config/sibench.yaml`, respectively |
| Core, benchmark and index builds; local service state | `build/sibench/`, `build/benchmarks/`, `build/index/`; `build/services/` |

- Build from pinned sources and patch build copies, leaving upstream clean. Match headers,
  libraries and JNI/Java artifacts to recorded build identities. Maven consumes those artifacts;
  it has no prebuilt fallback or second upstream pin. Builds and tests never update gitlinks.
  Record a verified default branch for new submodules in `.gitmodules` and preserve licenses.
- Keep one public profile per benchmark, without scale suffixes. Put experiment variants with their
  results and test variants in test resources or temporary files. Store credential environment
  variable names in configuration; never put credential values in snapshots.

## Validation

Use JDK 17 and root Maven. Check [build prerequisites](docs/build.md) before starting; a missing
artifact or service is a validation gap, never a passing result.

| Change | Required checks |
| --- | --- |
| Java, protocol or configuration semantics | Targeted `rtk mvn -Dtest=CLASS test` during editing; root `rtk mvn test` after the related changes are complete |
| Native / JNI | Owning build and native tests, plus affected Java integration checks; SlateDB's build script runs its pinned-toolchain Rust tests |
| Python / Shell workflows | Relevant tests under `src/test/python/` or `src/test/native/`; include Java checks when its build or behavior changes |
| Plotting | Bounded input, visual inspection, exported-table reconciliation with reports |
| Documentation | Links, commands and consistency with current behavior |
| Deployment or performance claims | Explicit acceptance or experiment under the rules below |

- Extend the test that owns the contract using the smallest useful counterexample. Add automated
  coverage for a distinct failure mode or integration boundary, not merely because code changed.
  A regression case should fail for the defect it claims to catch; validators must reject
  deliberately wrong results. Avoid tests that mirror implementation details or freeze incidental
  public profile settings; use explicit small fixtures and keep configuration parsing checks.
- Deduplicate cases with the same contract, boundary and failure mode. Independent reference models
  and integration checks can detect different defects and are not duplicates merely because they
  exercise the same code. Remove obsolete tests, fixtures and references with the behavior they cover.
  Put shared fixtures in test support rather than borrowing helpers from test classes.
- Do not weaken assertions, skip failures or regenerate expectations just to pass. Preserve relevant
  rejection coverage when simplifying validation. Reuse passing checks until inputs change or a
  failure reveals an unresolved risk. After deleting or renaming tests, use fresh Maven outputs so
  stale compiled tests cannot supply false evidence; see [Validation](docs/validation.md#local-suites).
- Keep tests, fixtures and fault injection under `src/test/`, outside production artifacts. Native
  language test layouts are allowed when excluded from production. Add no production test bypasses.
- Plotting has no dedicated test suite: run the affected scripts on bounded input, inspect figures
  and reconcile exported tables with reports. Keep Trace analysis semantics and their tests in Java.

## Experiments and evidence

- Large captures, long benchmarks and paid runs require authorized inputs, resources, duration and
  stop conditions. Use explicit small configurations for checks; public profiles are full-scale inputs.
  Bound setup, execution and teardown using the applicable input, resource and time limits.
- Pixels capture pipelines are an explicit exception to the overall duration requirement: finite
  inputs, workload settings, resource guards, failures and cancellation control completion.
  Add no elapsed-time cutoff unless requested. Keep HyBench workload durations and
  connection/RPC/shutdown timeouts separate from overall run limits.
- Reuse Traces for backend work and raw capture for compiler work. Small tests establish neither
  full-input capacity nor deployed correctness or performance.
- Verify publication, durability, visibility and fencing on the actual storage deployment. An
  S3-compatible API establishes none of them. Measure ACK, remote durability and cross-instance
  visibility separately, including adapter and maintenance costs.
- Use unique outputs with matching source/build, input, effective configuration, correctness and
  same-run resource evidence. Preserve the first failure. Repeat expensive acceptance only after a
  fix or new evidence, starting with the smallest check of the failure hypothesis.
- Keep the latest complete acceptance until a replacement passes, plus evidence needed for named
  comparisons, regressions and negative results. Before pruning, check consumers, reproduction
  inputs and copies; obtain a decision for necessary irrecoverable losses. Preserve raw evidence
  when relocating it.

## Documentation and research

- Write documentation, comments, configuration explanations and CLI help in English. Preserve
  required Unicode data and upstream content. Explain observable behavior and why decisions matter.
- Give each fact one home. Keep durable agent rules here, public contracts in workflow-oriented
  `docs/`, and effective run settings with results. README covers prerequisites, usage, supported
  inputs and tests. Link to detailed contracts instead of duplicating them.
- Write for a reader without the conversation. Remove obsolete design descriptions and compatibility
  guidance when their code is removed. Keep temporary plans and session history out of the repository;
  use established names and organize files by responsibility, without iteration names in product paths.
- Research uses primary sources and seeks counterevidence. Separate facts, inferences, hypotheses
  and measurements; assess novelty, significance, feasibility and evaluability separately.
