# Structure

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
