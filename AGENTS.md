# Working on SIBench

SIBench captures benchmark index operations into immutable Traces, replays them against index
services, and runs Pixels experiments over prepared baselines and CDC inputs. Preserve source
semantics, comparable measurements and reproducible evidence.

## Principles

1. **Preserve declared source semantics.** Keep upstream workload behavior, commit and snapshot
   versions, Abort effects, transaction-local reads and complete transaction groups. A Trace is
   complete for its declared projection only. Reject unsupported semantics explicitly.
2. **One owner per rule.** Each shared rule has one implementation; backends sit behind one
   contract. Reference models stay independent of the code they check.
3. **Validate once, where the invariant is owned.** Check external input and state transitions at
   their boundary; downstream code relies on construction and immutability instead of checking
   again. Pin each such guarantee with a test before removing a runtime check, after reviewing all
   callers. I/O, concurrency and native lifetimes still need runtime handling.
4. **Publish immutable, verified artifacts.** Separate generation, evaluation and acceptance.
   Publish only validated, complete inputs with explicit identities; reject incomplete or altered
   ones and never overwrite evidence.
5. **Replay and measure comparably.** All backends share send order, same-key write ACK and
   snapshot dependencies, batching and latency definitions. Send order is not execution order.
   Keep logical-operation and RPC counts apart.
6. **State guarantees precisely.** The Index Service has versioned reads, tombstones and
   request-scoped private writes, but no transactions: WriteBatch may apply partially, and native
   snapshots or batches alone do not meet the contract. ACK means same-instance visibility;
   durability and cross-instance visibility need separate evidence. Unsupported operations fail.
7. **Own resources explicitly.** Make limits, cancellation and failure propagation explicit. Keep
   native handles alive until every transport, worker and asynchronous call has exited.
8. **Keep only the current design.** Once consumers and reproduction needs are checked, remove
   superseded code, aliases, fallbacks, tests and docs together. Add abstractions for present needs
   only.
9. **Verify by risk; optimize by measurement.** Test observable contracts with counterexamples or
   independent oracles; counts alone prove nothing. Optimize only a measured bottleneck, with
   matched conditions and a preserved correct build.

## Start here

| Work | Contract |
| --- | --- |
| Engines, JNI, dependencies and builds | [Build](docs/build.md) |
| Workload selection, configuration and capture | [Generate a Trace](docs/generate.md) |
| Trace encoding, versions and projection | [Trace](docs/trace.md) |
| Replay, backends, ACK semantics and statistics | [Index Service](docs/index-service.md) |
| Acceptance and deployment checks | [Validation](docs/validation.md) |
| Pixels preparation and experiments | [Pixels experiments](docs/pixels-experiment.md) |
| Plots | [Plotting](graph/README.md) |

## Workflow

- Stay within the requested scope. Reviews and past runs do not authorize implementation or runs.
- Preserve unrelated edits, staging, running jobs, comparison builds and submodule pins. Do not
  stage, commit, deploy or take over processes without authorization.
- Prefix shell commands with `rtk` (`rtk proxy` for exact output). Use CodeGraph for symbols and
  callers (refresh its index only when authorized), `rtk rg` for text and configuration.
- Keep a change to one problem, complete: code, tests, scripts, configuration and docs together.
  Before changing semantics or architecture, state the evidence, the affected behavior and the
  planned validation.
- Report by severity with file references; separate confirmed defects from hypotheses and say
  what was verified and what was not.

## Structure

| Area | Owner |
| --- | --- |
| Configuration, capture, Trace format, replay and analysis | Java in `src/main/java/org/sibench/` |
| Native instrumentation and thin bindings | `src/main/native/`; engine mechanisms stay upstream |
| Build and pipeline orchestration | `scripts/` |
| Plots | `graph/` |
| Pinned sources | `benchmark/`, `index/`, `third_party/` (gitlinks own versions) |
| Settings | `config/benchmark/`, `config/index/`, `config/engine/`, `config/sibench.yaml` |
| Build outputs and local service state | `build/` |

- Java packages depend one way. `config`, `query`, `state` and `timing` are leaves; `schema` and
  `workloads` read configuration; `adapters` (Index Service protocol, server, backends) uses only
  configuration and state; `trace` builds on the protocol; `replay` and `generation` build on
  `trace`; `capture.postgres` builds on those without naming the rest of `capture`; `capture` and
  `analysis` build on all of them; `cli` composes them. Move a shared rule down or pass a callback
  rather than reaching up. JNI and scripts pin `adapters.CloudRocksStore`, `adapters.SlateDbStore`,
  `generation.RocksDbTimestamps`, `capture.NativeBuildCheck` and `capture.RocksYcsb`.
- Scripts and plots read settings from configuration, not literals. Plots present Java analysis
  output; Trace semantics and their tests stay in Java. Plots share one global style and its
  constants (such as page width); a figure adds only its local style.
- Build from pinned sources and patch build copies, never upstream. Match headers, libraries and
  JNI/Java artifacts to their recorded build identities; Maven has no prebuilt fallback, and builds
  and tests never move gitlinks. Record a verified default branch for new submodules and keep their
  licenses.
- One public profile per benchmark, without scale suffixes; variants live with their results or in
  test resources. Configuration names credential variables, never credential values; each process
  reads them from its own environment. The runtime's `object_storage` is the one home of SIBench's
  object-storage connections; Relive keeps its own in its client YAML, which its maintenance job
  reads.
- Java follows google-java-format (AOSP): `mvn spotless:apply` formats it.

## Validation

Use JDK 17 and root Maven; check [build prerequisites](docs/build.md) first. A missing artifact
or service is a validation gap, never a pass.

| Change | Required checks |
| --- | --- |
| Java, protocol or configuration | `rtk mvn -Dtest=CLASS test` while editing; root `rtk mvn spotless:check test` when done |
| Native / JNI | Owning build and native tests, plus affected Java integration checks |
| Python and shell | Their tests in `src/test/python/` or `src/test/native/`, plus Java checks they rely on |
| Plots | Run the affected scripts on bounded input, inspect the figures and reconcile exported tables; running is the test |
| Documentation | Links, commands and agreement with current behavior |
| Deployment or performance claims | An explicit acceptance or experiment (below) |

- Put each test in the package of the contract it checks and extend that test with the smallest
  counterexample. A regression test must fail for the defect it names; validators must reject
  deliberately wrong results.
- Test contracts, not implementation details or public profile values. Keep one case per
  contract, boundary and failure mode; independent oracles are not duplicates. Shared fixtures
  live in test support. Remove tests together with the behavior they cover.
- Never weaken assertions, skip failures or regenerate expectations to pass; keep rejection
  coverage when simplifying validation. Reuse a passing check until its inputs change. After
  renaming or deleting tests, use a fresh Maven output directory.
- Tests, fixtures and fault injection stay under `src/test/`; production code has no test bypass.
  Every opt-in `*Check` and diagnostic is listed in [Validation](docs/validation.md).

## Experiments and evidence

- Large captures, long benchmarks and paid runs need authorized inputs, resources, duration and
  stop conditions. Checks use small explicit configurations; public profiles are full-scale inputs.
  Bound setup, execution and teardown. Pixels capture pipelines are the exception to an overall
  time limit: finite inputs, settings, resource guards and cancellation end them; add no
  elapsed-time cutoff unless asked. Keep workload durations apart from connection, RPC and
  shutdown timeouts.
- Reuse Traces for backend work and raw capture for compiler work. Small tests prove neither
  full-input capacity nor deployed correctness or performance.
- Verify publication, durability, visibility and fencing on the real storage; an S3-compatible
  API proves none of them. Measure ACK, durability and cross-instance visibility separately.
- Give each run a unique output with its source and build identity, input, effective settings,
  correctness and resource evidence. Keep the first failure; rerun expensive acceptance only after a
  fix or new evidence. Keep the latest passing acceptance and evidence for named comparisons;
  check consumers and copies before pruning, ask before an irrecoverable deletion, and keep raw
  evidence intact when moving it.

## Documentation

- Write in English for a reader without this conversation, plainly and precisely, like the docs of
  a mature open-source project: what the reader does, then why it matters. Describe current
  behavior only; no history, run results or links into `results/`. Keep required Unicode data and
  upstream text intact.
- Give each fact one home: rules here, public contracts in `docs/`, run settings with results,
  usage and prerequisites in the README. Link instead of repeating.
- Keep plans and session notes out of the repository; name files by responsibility, never by
  iteration.
- Research uses primary sources and seeks counterevidence; keep facts, inferences, hypotheses and
  measurements apart, and judge novelty, significance, feasibility and evaluability separately.
