# SIBench contributor instructions

SIBench captures real benchmark index operations through instrumented engines into immutable
Traces, then replays them against index services through a common protocol. Correct source semantics,
backend comparisons and reproducible evidence are central to the project.

## Task navigation

Read the relevant contract before changing behavior, then verify it against source and consumers.

| Task | Start here |
| --- | --- |
| Engines, JNI, dependencies and builds | [Build](docs/build.md) |
| Workload selection, configuration and capture | [Generate a Trace](docs/generate.md) |
| Trace encoding, versions and projection | [Trace contract](docs/trace.md) |
| Replay, backends, ACK semantics and statistics | [Index Service](docs/index-service.md) |
| Correctness acceptance and deployment checks | [Validation](docs/validation.md) |
| Pixels CDC preparation and experiments | [Pixels experiments](docs/pixels-experiment.md) |
| Plotting and report analysis | [Plotting](graph/README.md) |

## Working boundaries

- Follow the requested scope and proceed autonomously within existing authorization. Discussion,
  review and research do not authorize implementation or experiments; historical runs activate no work.
- Preserve unrelated changes, staging boundaries, active jobs, comparison builds and submodule pins.
  Do not stage, commit, deploy or take over processes without authorization.
- Run shell commands through `rtk`. Use CodeGraph for symbol lookup, callers/callees and impact when
  its index is usable; use `rtk rg` for exact text, configuration, unsupported languages or a missing
  or stale index. Refresh only when needed for the task.
- For semantic changes, architectural changes and optimization, state the evidence, affected behavior
  and intended validation before implementation. Small mechanical edits can be explained on completion.
- Update affected consumers, configuration, build entry points, tests and documentation together.
  Remove superseded APIs and fallbacks after checking real consumers and reproduction needs; add
  compatibility or protocol negotiation only for an established consumer.

## Architecture and contracts

- Java owns configuration, generation, Trace interpretation, scheduling, replay adaptation and result
  validation. Sources and tests live under `src/main/java/org/sibench/` and `src/test/java/org/sibench/`.
  Python/Shell orchestrate the CLI or analyze reports without duplicating core semantics.
- Native instrumentation and thin bindings belong in `src/main/native/`; engine mechanisms belong
  upstream. Keep benchmark, index and general dependencies as pinned submodules in `benchmark/`,
  `index/` and `third_party/`. Gitlinks own pins; builds/tests never update them. Record the verified
  default branch for new submodules in `.gitmodules` and preserve upstream licenses.
- Build engines from pinned sources and patch build copies, leaving upstream clean. Match headers,
  libraries and JNI/Java artifacts to recorded build identities; Maven consumes these artifacts
  without a prebuilt fallback or a second upstream pin. Follow the build guide's output requirements.
- Keep build/capture/report entry points in `scripts/`, plotting code and styles in `graph/`.
  Core, benchmark and index builds belong in `build/sibench/`, `build/benchmarks/` and `build/index/`;
  local service state belongs in `build/services/`.
- Give each setting one owner: benchmark profiles in `config/benchmark/`, backends in `config/index/`,
  engines in `config/engine/`, runtime selections in `config/sibench.yaml`. Keep one public profile per
  benchmark, named without a scale suffix. Experiment variants stay with results; test variants use
  test resources or temporary files. Credentials stay in named environment variables, never snapshots.
- **Capture and Trace:** upstream clients own workload behavior. Preserve source commit/snapshot
  versions, Abort effects, transaction-local reads and complete transaction groups as defined by the
  Trace contract. Keep input, completeness and integrity checks; reject unsupported capture semantics
  explicitly. Publish only validated complete Traces and never overwrite existing inputs or evidence.
- **Replay:** all backends share the scheduling and measurement contract. Preserve global Trace send
  order, same-key write ACK and snapshot dependencies, and the distinction between logical operations
  and RPCs. Batching, client routing and latency definitions belong in the Index Service guide.
- **Index Service:** preserve timestamp visibility, retained versions, tombstones and request-scoped
  private writes. The service exposes no transaction or Abort RPC; WriteBatch may partially execute
  and promises neither atomic visibility nor rollback. Native snapshots/batches alone do not provide
  the common versioned-index semantics. Unsupported operations must fail explicitly.
- **Shutdown:** backend handles remain alive until transport, workers and asynchronous calls exit.
  Use the owning shutdown boundary; a timeout must not release native state still used by active calls.

## Validation

Use JDK 17 and root Maven for Java. Check build prerequisites before running suites; missing local
engine artifacts or services are validation gaps to report, never passing checks. Apply the relevant
rows below; expand coverage when a change crosses component or semantic boundaries.

| Change | Validation |
| --- | --- |
| Java, shared protocol or configuration semantics | Targeted `rtk mvn -Dtest=CLASS test`, then root `rtk mvn test`. |
| Native / JNI | Owning component build and tests from the build guide, plus affected Java integration checks. SlateDB's build script already runs its pinned-toolchain Rust tests. |
| Python / Shell build workflows | Relevant tests under `src/test/python/` or `src/test/native/`; expand to Java checks when its build or behavior is affected. |
| Plotting | Run on bounded inputs, inspect figures and reconcile exported tables with input reports. |
| Documentation only | Check links, command references and consistency with current behavior. |
| Deployment or performance claims | Explicit acceptance or experiment with the budgets and evidence below. |

- Semantic changes need a counterexample or independent oracle that distinguishes intended behavior
  from the old or an incorrect implementation. Validators must reject deliberately wrong results.
  Do not weaken assertions, skip failures or regenerate expectations merely to pass.
- Keep tests, fixtures and fault injection under `src/test/`, outside production artifacts. Native
  test modules may use their language's layout when excluded from production builds. Avoid runtime
  bypasses solely for tests. Verify that retained checks enforce the same invariants before removing
  duplicates, including meaningful rejection coverage.
- Keep Trace analysis semantics tested in Java. Add automated plotting checks only for a specific
  regression not already covered by those tests or existing output checks.
- Reuse successful validation while relevant inputs are unchanged. Repeat or broaden it for new
  changes, failures or unresolved risks. Report what ran, what passed and what remains unverified.

## Experiments and evidence

- Large captures, long benchmarks and paid runs need authorized inputs, resources, duration and stop
  conditions. Bound setup, execution and teardown. Public profiles are full-scale inputs; use explicit
  smaller configurations for short checks. Historical commands and results are not run requests.
- Separate generation, backend evaluation and independent acceptance. Reuse Trace for backend work
  and raw capture for compiler work. Unit tests and short runs do not certify full-input capacity,
  real-service correctness or performance.
- Before optimizing, identify a measured bottleneck and a bounded comparison. Preserve a correct
  comparison build; match inputs, cache/storage conditions, resources and correctness checks. Report
  variation and costs; stop when benefit is noise or complexity outweighs it.
- For storage guarantees, verify publication primitives on the actual deployment. S3-compatible
  access does not establish atomic publication or fencing. Measure ACK, remote durability and
  cross-instance visibility separately, including adapter and maintenance costs.
- Give each run unique outputs with matching source/build, input, effective configuration, correctness
  and same-run resource evidence. Preserve the first failure and diagnostics; use the smallest check
  that tests the failure hypothesis. Repeat expensive acceptance only after a fix or new evidence.
- Keep the latest complete acceptance until a replacement passes, plus older evidence needed for
  named comparisons, regressions or relevant negative results. Before pruning, check consumers,
  reproduction inputs and copies; obtain a decision for necessary irrecoverable losses.
  Preserve raw evidence when relocating it.

## Documentation and research

- Use English for documentation, comments, docstrings, configuration explanations and CLI help.
  Preserve required Unicode data and upstream content. Follow established naming and organize by
  responsibility; keep iteration names out of product paths.
- Keep durable agent rules here, public contracts in workflow-oriented `docs/`, and effective
  experiment configurations with results. Maintain each fact in one home and update its references.
  Keep README focused on prerequisites, usage, supported inputs and tests.
- Keep temporary task lists and development plans in the conversation rather than repository files.
  Do not publish session history or experiment schedules as product contracts.
- For requested research, use primary sources and seek counterevidence. Separate facts, inferences,
  hypotheses and measurements; assess novelty, significance, feasibility and evaluability separately.
