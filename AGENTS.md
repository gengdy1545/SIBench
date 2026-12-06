# Working on SIBench

SIBench captures benchmark index operations into immutable Traces and replays them against index
services. Preserve source semantics, comparable measurements and reproducible evidence.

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
- Before changing semantics, architecture or performance, state the evidence, affected behavior and
  intended validation. Update consumers, configuration, entry points, tests and documentation together.
- Keep one implementation of each behavior. Remove superseded APIs, aliases and fallbacks after
  checking consumers and reproduction needs. Do not add speculative compatibility or negotiation.
- Report findings by severity with concrete triggers and file references. Distinguish confirmed
  defects from hypotheses, and state what passed and what remains unverified.

## Ownership and invariants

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
- Preserve upstream workload behavior and the Trace contract's commit/snapshot versions, Abort
  effects, transaction-local reads and complete transaction groups. Reject unsupported capture
  semantics. Publish only validated complete inputs and never overwrite existing evidence.
- All backends share replay order, same-key write ACK and snapshot dependencies, batching and latency
  definitions. Keep logical-operation and RPC counts distinct.
- Preserve timestamp visibility, retained versions, tombstones and request-scoped private writes.
  Index Service has no transaction or Abort RPC; WriteBatch allows partial execution without atomic
  visibility or rollback. Native snapshots and batches alone do not satisfy this contract.
- Keep backend handles alive until transport, workers and asynchronous calls exit. Shutdown timeouts
  must never release native state still in use. Unsupported operations must fail explicitly.

## Validation

Use JDK 17 and root Maven. Check [build prerequisites](docs/build.md) before starting; a missing
artifact or service is a validation gap, never a passing result.

| Change | Required checks |
| --- | --- |
| Java, protocol or configuration semantics | Targeted `rtk mvn -Dtest=CLASS test`, then root `rtk mvn test` |
| Native / JNI | Owning build and native tests, plus affected Java integration checks; SlateDB's build script runs its pinned-toolchain Rust tests |
| Python / Shell workflows | Relevant tests under `src/test/python/` or `src/test/native/`; include Java checks when its build or behavior changes |
| Plotting | Bounded input, visual inspection, exported-table reconciliation with reports |
| Documentation | Links, commands and consistency with current behavior |
| Deployment or performance claims | Explicit acceptance or experiment under the rules below |

- Test observable contracts with a counterexample or independent oracle. Validators must reject
  deliberately wrong results. Do not weaken assertions, skip failures or regenerate expectations
  just to pass. Reuse passing checks until inputs change or a failure reveals an unresolved risk.
- Keep tests, fixtures and fault injection under `src/test/`, outside production artifacts. Native
  language test layouts are allowed when excluded from production. Add no production test bypasses.
- Extend the existing test that owns an invariant. Add separate coverage only for a distinct failure
  mode or integration boundary; retain rejection coverage when removing duplicates. Avoid tests that
  mirror implementation details. Trace analysis semantics belong in Java; add plotting tests only
  for a specific regression not covered by those checks or output inspection.

## Experiments and evidence

- Large captures, long benchmarks and paid runs require authorized inputs, resources, duration and
  stop conditions. Use explicit small configurations for checks; public profiles are full-scale inputs.
  Bound setup, execution and teardown. Pixels capture pipelines need no duration budget: finite
  inputs, workload settings, resource guards, failures and cancellation control completion. Add no
  elapsed-time cutoff unless requested. Keep HyBench phase durations and connection/RPC/shutdown
  timeouts separate from run limits.
- Separate generation, backend evaluation and independent acceptance. Reuse Traces for backend work
  and raw capture for compiler work. Small tests establish neither full-input capacity nor deployed
  correctness or performance.
- Optimize only a measured bottleneck with a bounded comparison and a preserved correct build.
  Match inputs, cache/storage conditions, resources and correctness checks. Report variation and
  costs; stop when benefit is noise or complexity outweighs it.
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
