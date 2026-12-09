# Build

SIBench builds every engine, client and binding from the pinned submodules into fresh directories
under `build/`. Use Linux (glibc, x86-64), JDK 17 with `JAVA_HOME` set, Maven and Git.

| Component | Also needs |
| --- | --- |
| RocksDB | Python 3.9+, a C++17 compiler, CMake 3.16+, make and patch, plus LZ4, Zstd, zlib, Snappy and bzip2 development libraries |
| PostgreSQL | A C compiler, make, patch, Perl, Bison and Flex; build as an unprivileged user |
| Benchmark clients | sysbench: autotools, pkg-config, libtool, libaio and libpq headers; HyBench and YCSB: Maven |
| Relive client | A C compiler for its native I/O |
| Pixels | Python 3, C and C++ compilers, CMake, make, curl, PostgreSQL build tools and access to Maven Central and GitHub |
| Index backends | RocksDB-Cloud: Python 3 and a yum or apt-get host with root or sudo for its dependencies; SlateDB: Python 3, a C linker and rustup |

## Core

Build the embedded RocksDB runtime, the PostgreSQL runtime and the Relive client, then SIBench:

```bash
git submodule update --init --recursive
bash scripts/build-rocksdb.sh build/services/rocksdb
mvn -f index/relive/pom.xml -DskipITs install
mvn -DskipTests package   # the PostgreSQL build check needs the CLI
bash scripts/build-postgres.sh config/sibench.yaml
mvn package
java -jar build/sibench/sibench.jar --help
```

## Engines and clients

Build what your selected benchmarks and experiments use:

```bash
scripts/build-benchmarks.sh config/benchmark/ycsb.yaml
scripts/build-benchmarks.sh config/benchmark/sysbench.yaml
scripts/build-benchmarks.sh config/benchmark/hybench.yaml
scripts/build-pixels.sh java build/services/pixels
scripts/build-pixels.sh native build/services/pixels
```

Each script patches a fresh copy of the pinned source and records source, patch and binary
identities; the checkouts stay clean. Trino for Pixels queries is described in
[Pixels experiments](pixels-experiment.md#trino-deployment).

## Index backends

Build the JNI library of each service backend you run:

```bash
scripts/build-rocksdb-cloud.sh
JOBS=4 scripts/build-slatedb.sh build/index/slatedb-build
```

RocksDB-Cloud loads `build/index/librocksdb_cloud_jni.so` by default; override it with
`-Dsibench.rocksdb_cloud.library=PATH`. Select SlateDB with
`-Dsibench.slatedb.library=build/index/slatedb-build/libslatedb_jni.so`. Java and JNI builds must
come from the same source.

## Custom locations

Set each engine's `build_directory`, a directory under `build/services/`, in
[config/engine/](../config/engine/). When the RocksDB or
PostgreSQL runtime lives elsewhere, pass absolute paths to Maven: `-Drocksdb.build.directory=PATH`
(the packaged RocksDB JNI runtime) and `-Dpostgres.build.directory=PATH` (the instrumented
PostgreSQL runtime that tests use). `SIBENCH_JAR=PATH` makes `build-benchmarks.sh` and
`build-postgres.sh` use another SIBench build, and `JOBS` sets compile parallelism.

Build on hosts that are ABI-compatible with the hosts that run the binaries. Upstream licenses stay
in their submodules and in the packaged RocksDB JNI jar.
