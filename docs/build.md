# Build

Use Linux/glibc x86-64, JDK 17 (`JAVA_HOME`), Maven and Git. Builds need fresh destinations and the
pinned submodules.

| Component | Additional prerequisites |
| --- | --- |
| RocksDB | Python 3.9+, C++17, CMake 3.16+, make, patch; RocksDB also needs LZ4, Zstd, zlib, Snappy and bzip2 development libraries. |
| PostgreSQL | C compiler, make, patch, Perl, Bison and Flex; run as an unprivileged user. |
| Benchmark clients | sysbench needs autotools, pkg-config, libtool, libaio and libpq headers; HyBench/YCSB use Maven. |
| Pixels | C/C++, CMake, make, curl, PostgreSQL build tools and network access to Maven Central/GitHub. |
| Cloud backends | RocksDB-Cloud: yum or apt-get build host, root or sudo for dependency installation and C/C++ tools. SlateDB: Python 3, C/C++ linker and rustup with its pinned toolchain. |

Build the embedded RocksDB runtime, PostgreSQL runtime and Relive client, then the application:

```bash
git submodule update --init --recursive
bash scripts/build-rocksdb.sh build/services/rocksdb
mvn -f index/relive/pom.xml -DskipITs install
mvn -DskipTests package # Bootstrap the engine build CLI.
bash scripts/build-postgres.sh config/sibench.yaml
mvn package
java -jar build/sibench/sibench.jar --help
```

Build the engines and clients you will use:

```bash
scripts/build-benchmarks.sh config/benchmark/ycsb.yaml
scripts/build-benchmarks.sh config/benchmark/sysbench.yaml
scripts/build-benchmarks.sh config/benchmark/hybench.yaml
scripts/build-pixels.sh java build/services/pixels
scripts/build-pixels.sh native build/services/pixels
```

Set each engine's `build_directory` in `config/engine/`. For custom locations, also pass absolute
`-Drocksdb.build.directory=PATH` (the packaged RocksDB JNI runtime) and
`-Dpostgres.build.directory=PATH` (the instrumented PostgreSQL runtime used by tests) to Maven.
`SIBENCH_JAR=PATH` selects an isolated application build for `build-benchmarks.sh`; `JOBS` controls
compilation parallelism. Run native builds on hosts ABI-compatible with execution hosts; upstream
licenses remain in their submodules and the packaged RocksDB JNI JAR.

For Index Service backends, build the selected JNI library:

```bash
scripts/build-rocksdb-cloud.sh
JOBS=4 scripts/build-slatedb.sh build/index/slatedb-build
```

RocksDB-Cloud loads `build/index/librocksdb_cloud_jni.so` by default. Select SlateDB with
`-Dsibench.slatedb.library=build/index/slatedb-build/libslatedb_jni.so`; the RocksDB-Cloud override
is `-Dsibench.rocksdb_cloud.library=PATH`.
