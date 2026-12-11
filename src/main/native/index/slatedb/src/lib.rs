//! JNI byte storage only. Java owns index keys, versions, Trace semantics and result validation.
mod conditional;
mod observed_stream;
#[cfg(test)]
mod request_stats_tests;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use jni::{
    objects::{JByteArray, JClass, JObjectArray, JString},
    sys::{jboolean, jbyteArray, jint, jlong, jstring},
    JNIEnv,
};
use slatedb::{
    config::{CompactionWorkerOptions, CompactorOptions, CompressionCodec, ScanOptions, Settings, SstBlockSize},
    db_cache::{
        foyer::{FoyerCache, FoyerCacheOptions},
        DbCache, SplitCache,
    },
    object_store::{
        aws::AmazonS3Builder, path::Path, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult,
        MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions,
        PutOptions, PutPayload, PutResult, UploadPart,
    },
    Db, DbIterator, DbSnapshot, IterationOrder, WriteBatch,
};
use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue};
use std::{
    collections::HashMap,
    ops::Bound,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc, Mutex, OnceLock, RwLock,
    },
    time::Instant,
};
use tokio::runtime::Runtime;

type Result<T> = std::result::Result<T, String>;
static NEXT: AtomicI64 = AtomicI64::new(1);
static STORES: OnceLock<RwLock<HashMap<i64, Arc<Store>>>> = OnceLock::new();
/// Every index lookup opens, moves and closes a cursor, so one registry lock would serialize them.
const CURSOR_SHARDS: usize = 64;
static CURSORS: OnceLock<[Mutex<HashMap<i64, Arc<Mutex<Cursor>>>>; CURSOR_SHARDS]> =
    OnceLock::new();
const OWNER: &[u8] = b"SIBench SlateDB byte store\n";

/// SlateDB reports background failures and write backpressure only through `log`. Without a logger
/// they vanish, so a stalled writer leaves no first error. Each call site prints at most once per
/// interval, with the number of suppressed repeats, because backpressure warns on every waiting write.
struct ServerLog {
    sites: Mutex<HashMap<(&'static str, u32), (Instant, u64)>>,
}

const LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
static SERVER_LOG: OnceLock<ServerLog> = OnceLock::new();

impl ServerLog {
    /// The number of suppressed repeats to report, or None while the site is throttled.
    fn admit(&self, site: (&'static str, u32), now: Instant) -> Option<u64> {
        let mut sites = self.sites.lock().ok()?;
        match sites.get_mut(&site) {
            Some((last, suppressed)) if now.duration_since(*last) < LOG_INTERVAL => {
                *suppressed += 1;
                None
            }
            Some((last, suppressed)) => {
                let repeats = *suppressed;
                *last = now;
                *suppressed = 0;
                Some(repeats)
            }
            None => {
                sites.insert(site, (now, 0));
                Some(0)
            }
        }
    }
}

impl log::Log for ServerLog {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Warn
    }
    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let site = (record.file_static().unwrap_or("?"), record.line().unwrap_or(0));
        if let Some(repeats) = self.admit(site, Instant::now()) {
            let epoch = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis());
            eprintln!(
                "slatedb {epoch} {} {}: {} (suppressed repeats: {repeats})",
                record.level(),
                record.target(),
                record.args()
            );
        }
    }
    fn flush(&self) {}
}

fn install_log() {
    let logger = SERVER_LOG.get_or_init(|| ServerLog {
        sites: Mutex::default(),
    });
    // Another logger in the process already receives these records.
    if log::set_logger(logger).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
}

struct Store {
    cache_scan_blocks: bool,
    runtime: Runtime,
    db: Db,
    wal: bool,
    requests: Arc<Requests>,
    metrics: Arc<DefaultMetricsRecorder>,
}

/// Remote request statistics in the rocksdb-cloud layout: per type, the count, failures, bytes,
/// microseconds and 32 latency buckets with power-of-two microsecond upper bounds.
const REQUEST_TYPES: [&str; 7] = ["read", "write", "list", "create", "delete", "copy", "info"];
const READ: usize = 0;
const WRITE: usize = 1;
const LIST: usize = 2;
const DELETE: usize = 4;
const COPY: usize = 5;
const INFO: usize = 6;

struct Requests {
    counters: [[AtomicU64; 36]; 7],
}

impl Default for Requests {
    fn default() -> Self {
        Self {
            counters: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
        }
    }
}

impl std::fmt::Debug for Requests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Requests")
    }
}

impl Requests {
    fn record(&self, kind: usize, bytes: u64, started: Instant, ok: bool) {
        let micros = started.elapsed().as_micros() as u64;
        let row = &self.counters[kind];
        row[0].fetch_add(1, Ordering::Relaxed);
        row[1].fetch_add(u64::from(!ok), Ordering::Relaxed);
        row[2].fetch_add(bytes, Ordering::Relaxed);
        row[3].fetch_add(micros, Ordering::Relaxed);
        let bucket = if micros <= 1 {
            0
        } else {
            64 - (micros - 1).leading_zeros() as usize
        };
        row[4 + bucket.min(31)].fetch_add(1, Ordering::Relaxed);
    }

    fn text(&self) -> String {
        let mut out = String::new();
        for (name, row) in REQUEST_TYPES.iter().zip(&self.counters) {
            out.push_str(name);
            for value in row {
                out.push(' ');
                out.push_str(&value.load(Ordering::Relaxed).to_string());
            }
            out.push('\n');
        }
        out
    }
}

/// Counts logical operations reaching object_store; SDK requests/pages/retries are not observable here.
#[derive(Debug)]
struct Counted {
    inner: Arc<dyn ObjectStore>,
    requests: Arc<Requests>,
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counted({})", self.inner)
    }
}

impl Counted {
    fn new(inner: Arc<dyn ObjectStore>, requests: Arc<Requests>) -> Self {
        Self { inner, requests }
    }
    async fn put_counted(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> slatedb::object_store::Result<PutResult> {
        let (started, bytes) = (Instant::now(), payload.content_length() as u64);
        let result = self.inner.put_opts(location, payload, opts).await;
        self.track(WRITE, |_| bytes, started, result)
    }
    fn track<T>(
        &self,
        kind: usize,
        bytes: impl Fn(&T) -> u64,
        started: Instant,
        result: slatedb::object_store::Result<T>,
    ) -> slatedb::object_store::Result<T> {
        self.requests.record(
            kind,
            result.as_ref().map_or(0, &bytes),
            started,
            result.is_ok(),
        );
        result
    }
}

#[derive(Debug)]
struct CountedUpload {
    inner: Box<dyn MultipartUpload>,
    requests: Arc<Requests>,
}

#[async_trait]
impl MultipartUpload for CountedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let (requests, bytes, part) = (
            self.requests.clone(),
            data.content_length() as u64,
            self.inner.put_part(data),
        );
        let started = Instant::now();
        Box::pin(async move {
            let result = part.await;
            requests.record(
                WRITE,
                if result.is_ok() { bytes } else { 0 },
                started,
                result.is_ok(),
            );
            result
        })
    }
    async fn complete(&mut self) -> slatedb::object_store::Result<PutResult> {
        let started = Instant::now();
        let result = self.inner.complete().await;
        self.requests.record(WRITE, 0, started, result.is_ok());
        result
    }
    async fn abort(&mut self) -> slatedb::object_store::Result<()> {
        let started = Instant::now();
        let result = self.inner.abort().await;
        self.requests.record(DELETE, 0, started, result.is_ok());
        result
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> slatedb::object_store::Result<PutResult> {
        self.put_counted(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> slatedb::object_store::Result<Box<dyn MultipartUpload>> {
        let started = Instant::now();
        let result = self.inner.put_multipart_opts(location, opts).await;
        let upload = self.track(WRITE, |_| 0, started, result)?;
        Ok(Box::new(CountedUpload {
            inner: upload,
            requests: self.requests.clone(),
        }))
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> slatedb::object_store::Result<GetResult> {
        let (started, head) = (Instant::now(), options.head);
        let result = self.inner.get_opts(location, options).await;
        if head || result.is_err() {
            return self.track(if head { INFO } else { READ }, |_| 0, started, result);
        }
        let response = result?;
        // Preserve metadata and lazy consumption. Completion, actual delivered bytes and late errors
        // belong to the body stream, not receipt of the response headers.
        Ok(GetResult {
            meta: response.meta.clone(),
            range: response.range.clone(),
            attributes: response.attributes.clone(),
            extensions: response.extensions.clone(),
            payload: GetResultPayload::Stream(observed_stream::ObservedStream::new(
                response.into_stream(), self.requests.clone(), READ, Some(started), |bytes| bytes.len() as u64,
            ).boxed()),
        })
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, slatedb::object_store::Result<Path>>,
    ) -> BoxStream<'static, slatedb::object_store::Result<Path>> {
        // One delete-stream operation, potentially many objects/HTTP batches. Do not manufacture
        // per-object network latency from the time each result is delivered.
        observed_stream::ObservedStream::new(self.inner.delete_stream(locations),
            self.requests.clone(), DELETE, None, |_| 0).boxed()
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
        observed_stream::ObservedStream::new(self.inner.list(prefix),
            self.requests.clone(), LIST, None, |_| 0).boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> slatedb::object_store::Result<ListResult> {
        let started = Instant::now();
        let result = self.inner.list_with_delimiter(prefix).await;
        self.track(LIST, |_| 0, started, result)
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> slatedb::object_store::Result<()> {
        let started = Instant::now();
        let result = self.inner.copy_opts(from, to, options).await;
        self.track(COPY, |_| 0, started, result)
    }
}

struct Cursor {
    store: Arc<Store>,
    snapshot: Arc<DbSnapshot>,
    lower: Option<Bytes>,
    upper: Option<Bytes>,
    iterator: Option<DbIterator>,
    current: Option<(Bytes, Bytes)>,
    reverse: bool,
}

fn stores() -> &'static RwLock<HashMap<i64, Arc<Store>>> {
    STORES.get_or_init(Default::default)
}
fn cursors(id: i64) -> &'static Mutex<HashMap<i64, Arc<Mutex<Cursor>>>> {
    &CURSORS.get_or_init(|| std::array::from_fn(|_| Mutex::default()))[id as usize % CURSOR_SHARDS]
}
fn lock<T>(value: &Mutex<T>) -> Result<std::sync::MutexGuard<'_, T>> {
    value
        .lock()
        .map_err(|_| "Native state lock poisoned".into())
}
fn store(id: i64) -> Result<Arc<Store>> {
    stores()
        .read()
        .map_err(|_| "Native state lock poisoned")?
        .get(&id)
        .cloned()
        .ok_or("SlateDB store is closed".into())
}
fn cursor(id: i64) -> Result<Arc<Mutex<Cursor>>> {
    lock(cursors(id))?
        .get(&id)
        .cloned()
        .ok_or("SlateDB cursor is closed".into())
}
fn error(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn bytes(env: &JNIEnv, value: &JByteArray) -> Result<Vec<u8>> {
    env.convert_byte_array(value).map_err(error)
}
fn optional_bytes(env: &JNIEnv, value: &JByteArray) -> Result<Option<Bytes>> {
    if value.is_null() {
        Ok(None)
    } else {
        Ok(Some(bytes(env, value)?.into()))
    }
}
fn string(env: &mut JNIEnv, value: &JString) -> Result<String> {
    env.get_string(value).map(|v| v.into()).map_err(error)
}

/// object_store expects an explicit virtual-hosted endpoint to include the bucket name.
fn s3_endpoint(endpoint: &str, bucket: &str, virtual_hosted: bool) -> String {
    match endpoint.split_once("://") {
        Some((scheme, host)) if virtual_hosted && !host.starts_with(&format!("{bucket}.")) => {
            format!("{scheme}://{bucket}.{host}")
        }
        _ => endpoint.to_string(),
    }
}

// Never unwind Rust through the JVM. Registry handles also prevent use-after-free on close races.
fn call<T: Default>(mut env: JNIEnv, body: impl FnOnce(&mut JNIEnv) -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(|| body(&mut env))) {
        Ok(Ok(value)) => value,
        outcome => {
            let message = match outcome {
                Ok(Err(message)) => message,
                _ => "SlateDB native panic".into(),
            };
            let _ = env.throw_new("java/io/IOException", message);
            T::default()
        }
    }
}

#[derive(Clone, Copy)]
struct EngineOptions {
    block_cache_bytes: u64,
    metadata_cache_bytes: u64,
    block_size: SstBlockSize,
    flush_interval_millis: u64,
    l0_sst_size_bytes: usize,
    max_unflushed_bytes: usize,
    max_concurrent_compactions: usize,
    runtime_worker_threads: usize,
    object_store_max_retries: u32,
    compression: Option<CompressionCodec>,
    cache_scan_blocks: bool,
}

impl EngineOptions {
    fn from_java(block_cache_bytes: jlong, metadata_cache_bytes: jlong, block_size_bytes: jint,
        flush_interval_millis: jlong, l0_sst_size_bytes: jlong, max_unflushed_bytes: jlong,
        max_concurrent_compactions: jint, runtime_worker_threads: jint, object_store_max_retries: jint, compression: &str, cache_scan_blocks: bool) -> Result<Self> {
        if block_cache_bytes <= 0 || metadata_cache_bytes <= 0 || flush_interval_millis <= 0
            || l0_sst_size_bytes <= 0 || max_unflushed_bytes <= l0_sst_size_bytes
            || max_concurrent_compactions <= 0 || runtime_worker_threads == 0 || runtime_worker_threads < -1
            || object_store_max_retries < 0 {
            return Err("Invalid SlateDB engine budgets".into());
        }
        let block_size = match block_size_bytes {
            1024 => SstBlockSize::Block1Kib,
            2048 => SstBlockSize::Block2Kib,
            4096 => SstBlockSize::Block4Kib,
            8192 => SstBlockSize::Block8Kib,
            16384 => SstBlockSize::Block16Kib,
            32768 => SstBlockSize::Block32Kib,
            65536 => SstBlockSize::Block64Kib,
            _ => return Err("Invalid SlateDB block size".into()),
        };
        Ok(Self {
            block_cache_bytes: block_cache_bytes as u64,
            metadata_cache_bytes: metadata_cache_bytes as u64,
            block_size,
            flush_interval_millis: flush_interval_millis as u64,
            l0_sst_size_bytes: usize::try_from(l0_sst_size_bytes).map_err(error)?,
            max_unflushed_bytes: usize::try_from(max_unflushed_bytes).map_err(error)?,
            max_concurrent_compactions: max_concurrent_compactions as usize,
            // -1 selects every core visible to the process (cgroup-aware), as tokio's own default does.
            runtime_worker_threads: if runtime_worker_threads == -1 {
                std::thread::available_parallelism().map_or(4, |n| n.get())
            } else {
                runtime_worker_threads as usize
            },
            object_store_max_retries: object_store_max_retries as u32,
            compression: match compression {
                "none" => None,
                "lz4" => Some(CompressionCodec::Lz4),
                _ => return Err("Invalid SlateDB compression".into()),
            },
            cache_scan_blocks,
        })
    }

    fn settings(self, wal: bool) -> Settings {
        Settings {
            object_store_max_retries: Some(self.object_store_max_retries),
            wal_enabled: wal,
            compression_codec: self.compression,
            flush_interval: Some(std::time::Duration::from_millis(self.flush_interval_millis)),
            l0_sst_size_bytes: self.l0_sst_size_bytes,
            max_unflushed_bytes: self.max_unflushed_bytes,
            compactor_options: Some(CompactorOptions {
                max_concurrent_compactions: self.max_concurrent_compactions,
                worker: Some(CompactionWorkerOptions {
                    max_concurrent_compactions: self.max_concurrent_compactions,
                    ..CompactionWorkerOptions::default()
                }),
                ..CompactorOptions::default()
            }),
            ..Settings::default()
        }
    }
}

impl Store {
    /// WAL, SSTs and manifests use object storage without a local disk mirror.
    /// Without `wal`, writes go straight to the memtable and become durable only when it is flushed.
    fn open(
        objects: Arc<dyn ObjectStore>,
        prefix: &str,
        create: bool,
        wal: bool,
        options: EngineOptions,
    ) -> Result<Self> {
        install_log();
        let requests = Arc::new(Requests::default());
        let metrics = Arc::new(DefaultMetricsRecorder::new());
        let objects: Arc<dyn ObjectStore> = Arc::new(Counted::new(objects, requests.clone()));
        // SlateDB is an async library with no threads of its own: WAL, flush, compaction and scan block
        // fetches all run on these workers, so the count is an explicit budget (`runtime_worker_threads`).
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(options.runtime_worker_threads)
            .enable_all()
            .build()
            .map_err(error)?;
        let db = runtime.block_on(async {
            let prefix = Path::from(prefix);
            let owner = prefix.clone().join("sibench-owner");
            if create {
                if objects
                    .list(Some(&prefix))
                    .try_next()
                    .await
                    .map_err(error)?
                    .is_some()
                {
                    return Err("SlateDB object prefix already exists".into());
                }
                conditional::verify_native(objects.as_ref(), &prefix).await?;
                objects
                    .put_opts(
                        &owner,
                        Bytes::from_static(OWNER).into(),
                        PutOptions {
                            mode: PutMode::Create,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(error)?;
            } else {
                let existing = objects
                    .get(&owner)
                    .await
                    .map_err(error)?
                    .bytes()
                    .await
                    .map_err(error)?;
                if existing.as_ref() != OWNER {
                    return Err("Invalid SlateDB object-prefix owner".into());
                }
                conditional::verify_native(objects.as_ref(), &prefix).await?;
            }
            let block_cache: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
                max_capacity: options.block_cache_bytes,
                ..Default::default()
            }));
            let meta_cache: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
                max_capacity: options.metadata_cache_bytes,
                ..Default::default()
            }));
            let cache = SplitCache::new()
                .with_block_cache(Some(block_cache))
                .with_meta_cache(Some(meta_cache))
                .build();
            Db::builder(prefix, objects)
                .with_settings(options.settings(wal))
                .with_sst_block_size(options.block_size)
                .with_db_cache(Arc::new(cache), 0)
                .with_metrics_recorder(metrics.clone())
                .build()
                .await
                .map_err(error)
        })?;
        Ok(Self {
            cache_scan_blocks: options.cache_scan_blocks,
            runtime,
            db,
            wal,
            requests,
            metrics,
        })
    }

    /// SlateDB's registered metrics, one `name{labels} value` line each; histograms give count, sum and max.
    fn metrics_text(&self) -> String {
        let mut out = String::new();
        for metric in self.metrics.snapshot().all() {
            let labels: Vec<String> = metric.labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
            let value = match &metric.value {
                MetricValue::Counter(v) => v.to_string(),
                MetricValue::Gauge(v) | MetricValue::UpDownCounter(v) => v.to_string(),
                MetricValue::Histogram { count, sum, max, .. } => format!("count={count} sum={sum} max={max}"),
            };
            out.push_str(&format!("{}{{{}}} {}\n", metric.name, labels.join(","), value));
        }
        out
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.runtime
            .block_on(async {
                let write = self.db.put(key, value).await?;
                if self.wal {
                    write.await_durable().await?;
                }
                Ok::<(), slatedb::Error>(())
            })
            .map_err(error)
    }
    fn put_all(&self, entries: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        let mut batch = WriteBatch::new();
        for (key, value) in entries {
            batch.put(key, value);
        }
        self.runtime
            .block_on(async {
                let write = self.db.write(batch).await?;
                if self.wal {
                    write.await_durable().await?;
                }
                Ok::<(), slatedb::Error>(())
            })
            .map_err(error)
    }
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.runtime.block_on(self.db.get(key)).map_err(error)
    }
    fn flush(&self) -> Result<()> {
        self.runtime.block_on(self.db.flush()).map_err(error)
    }
    fn close(&self) -> Result<()> {
        self.runtime.block_on(self.db.close()).map_err(error)
    }
}

impl Cursor {
    fn new(store: Arc<Store>, lower: Option<Bytes>, upper: Option<Bytes>) -> Result<Self> {
        let snapshot = store.db.snapshot().map_err(error)?;
        Ok(Self {
            store,
            snapshot,
            lower,
            upper,
            iterator: None,
            current: None,
            reverse: false,
        })
    }

    fn advance(&mut self) -> Result<()> {
        self.current = match self.iterator.as_mut() {
            Some(iter) => self
                .store
                .runtime
                .block_on(iter.next())
                .map_err(error)?
                .map(|kv| (kv.key, kv.value)),
            None => None,
        };
        Ok(())
    }

    fn position(&mut self, target: Option<Bytes>, reverse: bool, inclusive: bool) -> Result<()> {
        self.current = None;
        self.iterator = None;
        self.reverse = reverse;
        let mut lower = self
            .lower
            .clone()
            .map(Bound::Included)
            .unwrap_or(Bound::Unbounded);
        let mut upper = self
            .upper
            .clone()
            .map(Bound::Excluded)
            .unwrap_or(Bound::Unbounded);
        if let Some(target) = target {
            if reverse {
                if self
                    .lower
                    .as_ref()
                    .is_some_and(|v| target < *v || (!inclusive && target == *v))
                {
                    return Ok(());
                }
                if self.upper.as_ref().is_none_or(|v| target < *v) {
                    upper = if inclusive {
                        Bound::Included(target)
                    } else {
                        Bound::Excluded(target)
                    };
                }
            } else {
                if self.upper.as_ref().is_some_and(|v| target >= *v) {
                    return Ok(());
                }
                if self.lower.as_ref().is_none_or(|v| target >= *v) {
                    lower = if inclusive {
                        Bound::Included(target)
                    } else {
                        Bound::Excluded(target)
                    };
                }
            }
        }
        if self
            .lower
            .as_ref()
            .zip(self.upper.as_ref())
            .is_some_and(|(lo, hi)| lo >= hi)
        {
            return Ok(());
        }
        // Cache admission is an explicit native scan option.
        let options = ScanOptions::default()
            .with_cache_blocks(self.store.cache_scan_blocks)
            .with_order(if reverse {
                IterationOrder::Descending
            } else {
                IterationOrder::Ascending
            });
        self.iterator = Some(
            self.store
                .runtime
                .block_on(self.snapshot.scan_with_options((lower, upper), &options))
                .map_err(error)?,
        );
        self.advance()
    }

    fn seek(&mut self, target: Bytes) -> Result<()> {
        if !self.reverse
            && self.current.as_ref().is_some_and(|(key, _)| *key < target)
            && self.upper.as_ref().is_none_or(|upper| target < *upper)
        {
            let iter = self.iterator.as_mut().ok_or("Missing SlateDB iterator")?;
            self.store
                .runtime
                .block_on(iter.seek(&target))
                .map_err(error)?;
            return self.advance();
        }
        self.position(Some(target), false, true)
    }

    fn step(&mut self, reverse: bool) -> Result<()> {
        let Some((key, _)) = self.current.clone() else {
            return Ok(());
        };
        if self.reverse == reverse {
            self.advance()
        } else {
            self.position(Some(key), reverse, false)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeVersion(
    env: JNIEnv,
    _: JClass,
) -> jstring {
    call(env, |env| {
        env.new_string(concat!(
            "slatedb-",
            env!("SIBENCH_SLATE_VERSION"),
            "@",
            env!("SIBENCH_SLATE_SOURCE")
        ))
        .map(|s| s.into_raw())
        .map_err(error)
    })
}

#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeOpenS3Configured(
    env: JNIEnv,
    _: JClass,
    bucket: JString,
    prefix: JString,
    region: JString,
    endpoint: JString,
    virtual_hosted: jboolean,
    access: JString,
    secret: JString,
    token: JString,
    create: jboolean,
    wal: jboolean,
    block_cache_bytes: jlong,
    metadata_cache_bytes: jlong,
    block_size_bytes: jint,
    flush_interval_millis: jlong,
    l0_sst_size_bytes: jlong,
    max_unflushed_bytes: jlong,
    max_concurrent_compactions: jint,
    runtime_worker_threads: jint,
    object_store_max_retries: jint,
    compression: JString,
    cache_scan_blocks: jboolean,
) -> jlong {
    call(env, |env| {
        let options = EngineOptions::from_java(block_cache_bytes, metadata_cache_bytes, block_size_bytes,
            flush_interval_millis, l0_sst_size_bytes, max_unflushed_bytes, max_concurrent_compactions,
            runtime_worker_threads, object_store_max_retries, &string(env, &compression)?, cache_scan_blocks != 0)?;
        let bucket = string(env, &bucket)?;
        let endpoint = s3_endpoint(&string(env, &endpoint)?, &bucket, virtual_hosted != 0);
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(string(env, &region)?)
            .with_endpoint(&endpoint)
            .with_allow_http(endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(virtual_hosted != 0)
            .with_access_key_id(string(env, &access)?)
            .with_secret_access_key(string(env, &secret)?);
        let token = string(env, &token)?;
        if !token.is_empty() {
            builder = builder.with_token(token);
        }
        let db = Store::open(
            Arc::new(builder.build().map_err(error)?),
            &string(env, &prefix)?,
            create != 0,
            wal != 0,
            options,
        )?;
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        stores()
            .write()
            .map_err(|_| "Native state lock poisoned")?
            .insert(id, Arc::new(db));
        Ok(id)
    })
}

#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativePut(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    key: JByteArray,
    value: JByteArray,
) {
    call(env, |env| {
        store(id)?.put(&bytes(env, &key)?, &bytes(env, &value)?)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativePutAll(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    keys: JObjectArray,
    values: JObjectArray,
) {
    call(env, |env| {
        let count = env.get_array_length(&keys).map_err(error)?;
        if env.get_array_length(&values).map_err(error)? != count {
            return Err("Baseline keys and values differ in length".into());
        }
        let mut entries = Vec::with_capacity(count as usize);
        for i in 0..count {
            let key = JByteArray::from(env.get_object_array_element(&keys, i).map_err(error)?);
            let value = JByteArray::from(env.get_object_array_element(&values, i).map_err(error)?);
            entries.push((bytes(env, &key)?, bytes(env, &value)?));
            env.delete_local_ref(key).map_err(error)?;
            env.delete_local_ref(value).map_err(error)?;
        }
        store(id)?.put_all(entries)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeGet(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    key: JByteArray,
) -> jbyteArray {
    call(env, |env| match store(id)?.get(&bytes(env, &key)?)? {
        Some(v) => env
            .byte_array_from_slice(&v)
            .map(|v| v.into_raw())
            .map_err(error),
        None => Ok(std::ptr::null_mut()),
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeFlush(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) {
    call(env, |_| store(id)?.flush())
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeMetrics(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) -> jstring {
    call(env, |env| {
        env.new_string(store(id)?.metrics_text())
            .map(|s| s.into_raw())
            .map_err(error)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeRequests(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) -> jstring {
    call(env, |env| {
        env.new_string(store(id)?.requests.text())
            .map(|s| s.into_raw())
            .map_err(error)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeCloseAndReport(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) -> jstring {
    call(env, |env| {
        let value = stores()
            .write()
            .map_err(|_| "Native state lock poisoned")?
            .remove(&id).ok_or("Unknown native store")?;
        value.close()?;
        env.new_string(value.requests.text()).map(|s| s.into_raw()).map_err(error)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeCursor(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    lower: JByteArray,
    upper: JByteArray,
) -> jlong {
    call(env, |env| {
        let cursor = Cursor::new(
            store(id)?,
            optional_bytes(env, &lower)?,
            optional_bytes(env, &upper)?,
        )?;
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        lock(cursors(id))?.insert(id, Arc::new(Mutex::new(cursor)));
        Ok(id)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeMove(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    operation: jint,
    key: JByteArray,
) {
    call(env, |env| {
        let cursor = cursor(id)?;
        let mut value = lock(&cursor)?;
        match operation {
            0 => value.seek(Bytes::from(bytes(env, &key)?)),
            1 => value.position(Some(Bytes::from(bytes(env, &key)?)), true, true),
            3 => value.step(false),
            4 => value.step(true),
            _ => Err("Unknown cursor operation".into()),
        }
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeValid(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) -> jboolean {
    call(env, |_| {
        let cursor = cursor(id)?;
        let value = lock(&cursor)?;
        Ok(u8::from(value.current.is_some()))
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeEntry(
    env: JNIEnv,
    _: JClass,
    id: jlong,
    key: jboolean,
) -> jbyteArray {
    call(env, |env| {
        let cursor = cursor(id)?;
        let value = lock(&cursor)?;
        let pair = value.current.as_ref().ok_or("Cursor is not on an entry")?;
        env.byte_array_from_slice(if key != 0 { &pair.0 } else { &pair.1 })
            .map(|v| v.into_raw())
            .map_err(error)
    })
}
#[no_mangle]
pub extern "system" fn Java_org_sibench_adapters_SlateDbStore_nativeCloseCursor(
    env: JNIEnv,
    _: JClass,
    id: jlong,
) {
    call(env, |_| {
        lock(cursors(id))?.remove(&id);
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    fn options() -> super::EngineOptions {
        super::EngineOptions::from_java(1 << 30, 128 << 20, 4096, 100,
            64 << 20, 1 << 30, 4, 8, 3, "lz4", true).unwrap()
    }

    use super::*;
    use slatedb::config::{FlushOptions, FlushType};
    use slatedb::object_store::memory::InMemory;

    #[test]
    fn native_compression_and_scan_cache_are_explicit() {
        let configured = EngineOptions::from_java(1 << 20, 1 << 20, 4096, 20,
            16 << 10, 1 << 20, 1, 2, 0, "none", false).unwrap();
        assert!(configured.settings(true).compression_codec.is_none());
        let store = Store::open(Arc::new(InMemory::new()), "cache-policy", true, true, configured).unwrap();
        assert!(!store.cache_scan_blocks);
        store.runtime.block_on(store.db.close()).unwrap();
        assert!(EngineOptions::from_java(1 << 20, 1 << 20, 4096, 20,
            16 << 10, 1 << 20, 1, 2, 0, "unknown", false).is_err());
    }

    #[test]
    fn runtime_worker_threads_are_explicit_or_all_cores() {
        let build = |threads| EngineOptions::from_java(1 << 20, 1 << 20, 4096, 20, 16 << 10, 1 << 20, 1,
            threads, 0, "none", false);
        assert_eq!(build(3).unwrap().runtime_worker_threads, 3);
        assert_eq!(build(-1).unwrap().runtime_worker_threads,
            std::thread::available_parallelism().map_or(4, |n| n.get()));
        assert!(build(0).is_err() && build(-2).is_err());
    }

    #[test]
    fn configured_l0_budget_flushes_before_the_default_threshold() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let small = EngineOptions::from_java(1 << 20, 1 << 20, 1024, 20,
            16 << 10, 1 << 20, 1, 2, 0, "none", false).unwrap();
        let store = Store::open(objects.clone(), "configured-budget", true, true, small).unwrap();
        store.put_all((0u32..128).map(|n| (n.to_be_bytes().to_vec(), vec![7; 1024])).collect()).unwrap();
        // No explicit flush: 128 KiB must cross the configured 16 KiB threshold,
        // but would remain in memory with the old hardcoded 64 MiB setting.
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let mut published = false;
        while Instant::now() < deadline {
            published = store.runtime.block_on(async {
                objects.list(Some(&Path::from("configured-budget/compacted")))
                    .try_next().await.unwrap().is_some()
            });
            if published { break; }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        store.close().unwrap();
        assert!(published, "configured L0 threshold was not applied");
        let reopened = Store::open(objects, "configured-budget", false, true, small).unwrap();
        assert_eq!(reopened.get(&0u32.to_be_bytes()).unwrap(), Some(Bytes::from(vec![7; 1024])));
        reopened.close().unwrap();
    }

    /// Backpressure warns per waiting write; each site prints once per interval and then reports its repeats.
    #[test]
    fn server_log_throttles_each_call_site() {
        let log = ServerLog { sites: Mutex::default() };
        let (start, site, other) = (Instant::now(), ("db.rs", 341), ("flush.rs", 20));
        assert_eq!(log.admit(site, start), Some(0));
        assert_eq!(log.admit(site, start + std::time::Duration::from_secs(1)), None);
        assert_eq!(log.admit(site, start + std::time::Duration::from_secs(2)), None);
        assert_eq!(log.admit(other, start + std::time::Duration::from_secs(2)), Some(0));
        assert_eq!(log.admit(site, start + LOG_INTERVAL), Some(2));
        assert_eq!(log.admit(site, start + LOG_INTERVAL), None);
    }

    /// Counts remote GETs of compacted SSTs only; background manifest and WAL reads are not lookups.
    /// Fault injection can silently ignore conditions to test startup rejection.
    #[derive(Debug)]
    struct SstGets {
        inner: Arc<dyn ObjectStore>,
        count: AtomicU64,
        ignore_conditions: bool,
        ignore_updates: bool,
        wal_fault: Option<Arc<WalFault>>,
        wal_gate: Option<Arc<WalGate>>,
    }

    #[derive(Debug)]
    struct WalFault {
        failures: AtomicU64,
        attempts: AtomicU64,
    }

    #[derive(Debug)]
    struct WalGate {
        enabled: std::sync::atomic::AtomicBool,
        entered: AtomicU64,
        permits: tokio::sync::Semaphore,
    }

    impl std::fmt::Display for SstGets {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("SstGets")
        }
    }

    #[async_trait]
    impl ObjectStore for SstGets {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            mut opts: PutOptions,
        ) -> slatedb::object_store::Result<PutResult> {
            if let Some(gate) = &self.wal_gate {
                if location.as_ref().contains("/wal/") && gate.enabled.load(Ordering::SeqCst) {
                    gate.entered.fetch_add(1, Ordering::SeqCst);
                    gate.permits.acquire().await.unwrap().forget();
                }
            }
            if location.as_ref().contains("/wal/") {
                if let Some(fault) = &self.wal_fault {
                    fault.attempts.fetch_add(1, Ordering::SeqCst);
                    if fault.failures.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
                        return Err(slatedb::object_store::Error::Generic {
                            store: "injected WAL upload failure", source: "transient failure".into(),
                        });
                    }
                }
            }
            if self.ignore_conditions || (self.ignore_updates && matches!(opts.mode, PutMode::Update(_))) {
                opts.mode = PutMode::Overwrite;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> slatedb::object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> slatedb::object_store::Result<GetResult> {
            if !options.head && location.as_ref().contains("/compacted/") {
                self.count.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, slatedb::object_store::Result<Path>>,
        ) -> BoxStream<'static, slatedb::object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> slatedb::object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> slatedb::object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn sst_store() -> Arc<SstGets> {
        Arc::new(SstGets {
            inner: Arc::new(InMemory::new()),
            count: AtomicU64::new(0),
            ignore_conditions: false, ignore_updates: false, wal_fault: None,
            wal_gate: None,
        })
    }

    #[test]
    fn ignored_conditions_are_rejected_before_creating_database_state() {
        for (ignore_conditions, ignore_updates, expected) in [(true, false, "conditional create"), (false, true, "conditional update")] {
            let objects = Arc::new(SstGets { inner: Arc::new(InMemory::new()), count: AtomicU64::new(0),
                ignore_conditions, ignore_updates, wal_fault: None, wal_gate: None });
            let error = Store::open(objects.clone(), "rejected-native", true, true, options()).err().unwrap();
            assert!(error.contains(expected), "{error}");
            let rt = Runtime::new().unwrap();
            assert!(rt.block_on(objects.list(None).try_collect::<Vec<_>>()).unwrap().is_empty(),
                "the probe is removed and no owner/manifest/WAL is created");
        }
    }

    #[test]
    fn request_counting_preserves_native_conditions_without_extra_head_requests() {
        let rt = Runtime::new().unwrap();
        rt.block_on(async {
            let requests = Arc::new(Requests::default());
            let objects = Counted::new(Arc::new(InMemory::new()), requests.clone());
            let key = Path::from("native-requests");
            let create = || PutOptions { mode: PutMode::Create, ..Default::default() };
            assert!(objects.put_opts(&key, "one".into(), create()).await.is_ok());
            assert!(matches!(objects.put_opts(&key, "two".into(), create()).await,
                Err(slatedb::object_store::Error::AlreadyExists { .. })));
            assert_eq!(requests.counters[INFO][0].load(Ordering::Relaxed), 0);
            assert_eq!(requests.counters[WRITE][0].load(Ordering::Relaxed), 2);
            assert_eq!(requests.counters[WRITE][1].load(Ordering::Relaxed), 1);
        });
    }

    #[test]
    fn configured_retry_limit_controls_transient_wal_failures() {
        for retries in [0, 2] {
            let fault = Arc::new(WalFault { failures: AtomicU64::new(0), attempts: AtomicU64::new(0) });
            let objects = Arc::new(SstGets { inner: Arc::new(InMemory::new()), count: AtomicU64::new(0),
                ignore_conditions: false, ignore_updates: false, wal_fault: Some(fault.clone()), wal_gate: None });
            let mut configured = options();
            configured.object_store_max_retries = retries;
            let store = Store::open(objects, &format!("retry-{retries}"), true, true, configured).unwrap();
            fault.attempts.store(0, Ordering::SeqCst);
            fault.failures.store(2, Ordering::SeqCst);
            let outcome = store.runtime.block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    store.db.put(b"key", b"value").await?.await_durable().await
                }).await
            }).expect("configured retry limit must finish within the test budget");
            assert_eq!(outcome.is_ok(), retries == 2);
            assert_eq!(fault.attempts.load(Ordering::SeqCst), if retries == 0 { 1 } else { 3 });
            if retries == 2 { store.close().unwrap(); } else { let _ = store.close(); }
        }
    }

    fn reads(objects: &SstGets) -> u64 {
        objects.count.load(Ordering::Relaxed)
    }

    #[test]
    fn wal_writes_wait_for_remote_upload_for_single_and_batch() {
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;
        let gate = Arc::new(WalGate {
            enabled: AtomicBool::new(false),
            entered: AtomicU64::new(0),
            permits: tokio::sync::Semaphore::new(0),
        });
        let objects = Arc::new(SstGets {
            inner: Arc::new(InMemory::new()), count: AtomicU64::new(0), ignore_conditions: false, ignore_updates: false, wal_fault: None,
            wal_gate: Some(gate.clone()),
        });
        let store = Arc::new(Store::open(objects, "durable-ack", true, true, options()).unwrap());
        gate.enabled.store(true, Ordering::SeqCst);
        for batch in [false, true] {
            let entered = gate.entered.load(Ordering::SeqCst);
            let writer = store.clone();
            let (send, receive) = std::sync::mpsc::channel();
            let thread = std::thread::spawn(move || {
                send.send(if batch {
                    writer.put_all(vec![(b"batch".to_vec(), b"value".to_vec())])
                } else {
                    writer.put(b"single", b"value")
                }).unwrap();
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while gate.entered.load(Ordering::SeqCst) == entered && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            let upload_started = gate.entered.load(Ordering::SeqCst) > entered;
            let early = receive.recv_timeout(Duration::from_millis(20));
            gate.permits.add_permits(1);
            if early.is_err() {
                receive.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
            }
            thread.join().unwrap();
            assert!(upload_started, "the remote WAL upload must be reached");
            assert!(matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout)),
                "write returned while its remote WAL upload was blocked (batch={batch})");
        }
        gate.enabled.store(false, Ordering::SeqCst);
        store.close().unwrap();
    }

    #[test]
    fn cold_reopen_reads_ssts_from_object_storage_and_counts_remote_requests() {
        let gets = sst_store();
        let objects: Arc<dyn ObjectStore> = gets.clone();
        let store = Store::open(objects.clone(), "remote-sst-test", true, true, options()).unwrap();
        store.put(b"key", b"value").unwrap();
        store
            .runtime
            .block_on(store.db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            }))
            .unwrap();
        let text = store.requests.text();
        let write: Vec<u64> = text
            .lines()
            .find(|l| l.starts_with("write "))
            .unwrap()
            .split(' ')
            .skip(1)
            .map(|v| v.parse().unwrap())
            .collect();
        assert_eq!(write.len(), 36);
        assert!(
            write[0] > 0 && write[2] > 0,
            "Remote uploads must be counted with their bytes"
        );
        store.close().unwrap();
        drop(store);
        let reopened = Store::open(objects, "remote-sst-test", false, true, options()).unwrap();
        let opened = reads(&gets);
        let mut cursor = Cursor::new(Arc::new(reopened), None, None).unwrap();
        cursor.seek(Bytes::from_static(b"key")).unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().1.as_ref(), b"value");
        assert!(
            reads(&gets) > opened,
            "A cold SST read must fetch data from object storage"
        );
        cursor.store.close().unwrap();
    }

    #[test]
    fn writes_without_a_wal_survive_flush_and_clean_reopen() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = Store::open(objects.clone(), "no-wal-test", true, false, options()).unwrap();
        store.put(b"a", b"A").unwrap();
        store.flush().unwrap();
        store.put(b"b", b"B").unwrap();
        // Clean close flushes the memtable even without a WAL.
        store.close().unwrap();
        drop(store);
        let reopened = Store::open(objects, "no-wal-test", false, false, options()).unwrap();
        assert_eq!(reopened.get(b"a").unwrap().unwrap().as_ref(), b"A");
        assert_eq!(reopened.get(b"b").unwrap().unwrap().as_ref(), b"B");
        reopened.close().unwrap();
    }

    #[test]
    fn a_baseline_batch_is_one_visible_write() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = Store::open(objects, "batch-test", true, true, options()).unwrap();
        store
            .put_all(vec![
                (b"a".to_vec(), b"A".to_vec()),
                (b"b".to_vec(), b"B".to_vec()),
            ])
            .unwrap();
        assert_eq!(store.get(b"a").unwrap().unwrap().as_ref(), b"A");
        assert_eq!(store.get(b"b").unwrap().unwrap().as_ref(), b"B");
        store.close().unwrap();
    }

    #[test]
    fn virtual_hosted_endpoints_name_the_bucket_once() {
        assert_eq!(
            s3_endpoint("https://s3.us-east-1.amazonaws.com", "b-1", true),
            "https://b-1.s3.us-east-1.amazonaws.com"
        );
        assert_eq!(
            s3_endpoint("https://b-1.s3.us-east-1.amazonaws.com", "b-1", true),
            "https://b-1.s3.us-east-1.amazonaws.com"
        );
        assert_eq!(
            s3_endpoint("http://127.0.0.1:8333", "b-1", false),
            "http://127.0.0.1:8333"
        );
    }

    #[test]
    fn metrics_text_reports_engine_counters() {
        let store = Store::open(Arc::new(InMemory::new()), "metrics-test", true, false, options()).unwrap();
        store.put(b"k", b"v").unwrap();
        store.flush().unwrap();
        let text = store.metrics_text();
        assert!(text.lines().any(|l| l.starts_with("slatedb.db.write_ops{} ") && !l.ends_with(" 0")), "{text}");
        assert!(text.contains("slatedb.db.l0_sst_count{} "), "{text}");
        store.close().unwrap();
    }

    #[test]
    fn repeated_cursor_seeks_reuse_cached_blocks() {
        let gets = sst_store();
        let objects: Arc<dyn ObjectStore> = gets.clone();
        let store = Store::open(objects.clone(), "cache-test", true, true, options()).unwrap();
        // This test measures read-cache reuse; seed the same keys with one durable batch.
        store.put_all((0..20_000u32)
            .map(|key| (key.to_be_bytes().to_vec(), vec![7; 64]))
            .collect()).unwrap();
        store
            .runtime
            .block_on(store.db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            }))
            .unwrap();
        store.close().unwrap();
        drop(store);
        let store = Arc::new(Store::open(objects, "cache-test", false, true, options()).unwrap());
        let seek = |key: u32| {
            let mut cursor = Cursor::new(store.clone(), None, None).unwrap();
            cursor
                .seek(Bytes::copy_from_slice(&key.to_be_bytes()))
                .unwrap();
            assert_eq!(
                cursor.current.as_ref().unwrap().0.as_ref(),
                key.to_be_bytes()
            );
        };
        seek(10_000);
        let first = reads(&gets);
        assert!(first > 0, "The first seek fetches its block");
        seek(10_000);
        // SlateDB's scan default (cache_blocks = false) fetches this data block again.
        assert_eq!(
            reads(&gets),
            first,
            "A repeated seek must hit the block cache"
        );
        store.close().unwrap();
    }

    #[test]
    fn exact_bytes_bounds_directions_and_snapshot_are_independent_of_later_writes() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store =
            Arc::new(Store::open(objects.clone(), "native-test", true, true, options()).unwrap());
        for (key, value) in [
            (b"a".as_slice(), b"old".as_slice()),
            (b"b", b"B"),
            (b"d", b"D"),
            (b"\x80", b"high"),
            (b"\xff", b"last"),
        ] {
            store.put(key, value).unwrap();
        }
        assert_eq!(store.get(b"a").unwrap().unwrap().as_ref(), b"old");
        let mut cursor = Cursor::new(
            store.clone(),
            Some(Bytes::from_static(b"b")),
            Some(Bytes::from_static(b"\xff")),
        )
        .unwrap();
        store.put(b"b", b"replaced").unwrap();
        cursor.seek(Bytes::from_static(b"a")).unwrap();
        assert_eq!(
            cursor.current.as_ref().unwrap(),
            &(Bytes::from_static(b"b"), Bytes::from_static(b"B"))
        );
        cursor.seek(Bytes::from_static(b"c")).unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().0.as_ref(), b"d");
        cursor.step(true).unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().0.as_ref(), b"b");
        cursor.position(None, true, true).unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().0.as_ref(), b"\x80");
        cursor.step(true).unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().0.as_ref(), b"d");
        cursor
            .position(Some(Bytes::from_static(b"c")), true, true)
            .unwrap();
        assert_eq!(cursor.current.as_ref().unwrap().0.as_ref(), b"b");
        cursor.seek(Bytes::from_static(b"\xff")).unwrap();
        assert!(cursor.current.is_none());
        cursor
            .position(Some(Bytes::from_static(b"a")), true, true)
            .unwrap();
        assert!(cursor.current.is_none());
        drop(cursor);
        assert!(Store::open(
            objects.clone(),
            "native-test",
            true,
            true,
            options()
        )
        .is_err());
        store.flush().unwrap();
        store.close().unwrap();
        drop(store);
        let reopened = Store::open(objects, "native-test", false, true, options()).unwrap();
        assert_eq!(reopened.get(b"b").unwrap().unwrap().as_ref(), b"replaced");
        reopened.close().unwrap();
    }
}
