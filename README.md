# SIBench

SIBench captures real benchmark index operations into immutable Traces and replays the same requests
against Relive, RocksDB-Cloud and SlateDB through one gRPC protocol.

| Benchmark | Capture path | Workload |
| --- | --- | --- |
| HyBench | PostgreSQL | One native workload per Trace: TP by default, or XP. IQ clients are configurable and default to zero. |
| Sysbench | PostgreSQL | Upstream `oltp_read_write`, with or without SELECTs; both use Zipfian exponent 0.99. |
| YCSB | RocksDB | Official A–F workloads, restored from one initial load. |
| HyBench / Sysbench | PostgreSQL CDC → pixels-sink → Pixels | Committed updates from one selected workload; HyBench AP/IQ and Sysbench client SELECTs disabled. Exports Pixels primary-index calls. |

See [workload selection and client patches](docs/generate.md).

## Build

Requires Linux/glibc x86-64, JDK 17, Maven, Git and native build tools. Follow
[Build](docs/build.md) to build pinned engines, benchmark clients and service bindings.

```bash
java -jar build/sibench/sibench.jar --help
```

## Generate

Select entries in [config/sibench.yaml](config/sibench.yaml), configure fresh outputs, and enable
`trace.generate`. No Trace artifacts are bundled. Public profiles use full-scale inputs; see
[profile sizes and request targets](docs/generate.md#scale). Use a separate smaller
configuration for short runs.

```bash
java -jar build/sibench/sibench.jar inspect-scale
java -jar build/sibench/sibench.jar generate config/sibench.yaml
```

See [Generate a Trace](docs/generate.md) for native capture and input transfer, or [Pixels
experiments](docs/pixels-experiment.md) to prepare CDC inputs and run Pixels on them.

## Replay

Configure the selected [backend](config/index/), storage credentials and fresh state. Start the
service and replay in separate terminals:

```bash
java -jar build/sibench/sibench.jar index-server config/sibench.yaml config/index/rocksdb_cloud.yaml
java -jar build/sibench/sibench.jar replay-service config/sibench.yaml hybench-tp results/service.json
```

All services use the same Trace and protocol. Replay checks completion and result counts;
[independent acceptance](docs/validation.md#service-values) checks values and order. The [service
guide](docs/index-service.md) defines storage, ACK semantics and fair comparison requirements.

## Test and analyze

After building the prerequisites:

```bash
mvn spotless:check test
python3 -m unittest discover -s src/test/python -p 'test_*.py'
```

See [Validation](docs/validation.md) for native and deployment checks, and
[Plotting](graph/README.md) for Trace analysis and replay figures.

## Documentation

- [Build](docs/build.md)
- [Generate a Trace](docs/generate.md)
- [Trace format and semantics](docs/trace.md)
- [Index Service](docs/index-service.md) and [experiment observations](docs/index-observability.md)
- [Primary-index performance evaluation](docs/index-evaluation.md)
- [Pixels experiments](docs/pixels-experiment.md)
- [Validation](docs/validation.md)
- [Plotting](graph/README.md)
