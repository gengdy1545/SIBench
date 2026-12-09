use super::*;
use slatedb::object_store::{memory::InMemory, Error};
use std::time::Duration;

/// Return real lazy payloads with failures after headers/first results, not at method entry.
#[derive(Debug)]
struct StreamingStore {
    inner: Arc<InMemory>,
    fail: bool,
}
impl std::fmt::Display for StreamingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("StreamingStore") }
}
fn injected() -> Error { Error::Generic { store: "stream fixture", source: "late stream error".into() } }

#[async_trait]
impl ObjectStore for StreamingStore {
    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions)
        -> slatedb::object_store::Result<PutResult> { self.inner.put_opts(path, payload, opts).await }
    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions)
        -> slatedb::object_store::Result<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(path, opts).await }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> slatedb::object_store::Result<GetResult> {
        let head = opts.head;
        let mut result = self.inner.get_opts(path, opts).await?;
        if !head {
            let fail = self.fail;
            result.payload = GetResultPayload::Stream(futures::stream::once(async { Ok(Bytes::from_static(b"ab")) })
                .chain(futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    if fail { Err(injected()) } else { Ok(Bytes::from_static(b"cd")) }
                })).boxed());
        }
        Ok(result)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, slatedb::object_store::Result<ObjectMeta>> {
        let inner = self.inner.list(prefix);
        if self.fail {
            inner.chain(futures::stream::once(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err(injected())
            })).boxed()
        } else { inner }
    }
    fn delete_stream(&self, paths: BoxStream<'static, slatedb::object_store::Result<Path>>)
        -> BoxStream<'static, slatedb::object_store::Result<Path>> {
        let (inner, fail) = (self.inner.clone(), self.fail);
        paths.then(move |path| {
            let inner = inner.clone();
            async move {
                let path = path?;
                tokio::time::sleep(Duration::from_millis(20)).await;
                if fail && path.as_ref() == "bad" { return Err(injected()); }
                inner.delete(&path).await?;
                Ok(path)
            }
        }).boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> slatedb::object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> slatedb::object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

async fn fixture(fail: bool) -> (Counted, Arc<Requests>) {
    let inner = Arc::new(InMemory::new());
    inner.put(&Path::from("data"), "abcd".into()).await.unwrap();
    inner.put(&Path::from("bad"), "abcd".into()).await.unwrap();
    let requests = Arc::new(Requests::default());
    (Counted::new(Arc::new(StreamingStore { inner, fail }), requests.clone()), requests)
}
fn counter(requests: &Requests, kind: usize, column: usize) -> u64 {
    requests.counters[kind][column].load(Ordering::Relaxed)
}

#[test]
fn get_metrics_wait_for_body_and_count_late_failure_and_delivered_bytes() {
    Runtime::new().unwrap().block_on(async {
        for fail in [false, true] {
            let (objects, requests) = fixture(fail).await;
            let response = objects.get(&Path::from("data")).await.unwrap();
            assert_eq!(response.range, 0..4);
            assert_eq!(counter(&requests, READ, 0), 0, "headers do not complete a GET");
            let body = response.bytes().await;
            assert_eq!(body.is_err(), fail);
            if !fail { assert_eq!(body.unwrap().as_ref(), b"abcd"); }
            assert_eq!(counter(&requests, READ, 0), 1);
            assert_eq!(counter(&requests, READ, 1), u64::from(fail));
            assert_eq!(counter(&requests, READ, 2), if fail { 2 } else { 4 });
            assert!(counter(&requests, READ, 3) >= 15_000, "body wait belongs to GET duration");
            assert!(objects.get(&Path::from("missing")).await.is_err());
            assert_eq!(counter(&requests, READ, 0), 2);
            assert_eq!(counter(&requests, READ, 1), 1 + u64::from(fail));
            objects.head(&Path::from("data")).await.unwrap();
            assert_eq!(counter(&requests, INFO, 0), 1);
        }
    });
}

#[test]
fn list_and_delete_streams_count_logical_completion_and_late_errors_once() {
    Runtime::new().unwrap().block_on(async {
        for fail in [false, true] {
            let (objects, requests) = fixture(fail).await;
            let listing = objects.list(None);
            assert_eq!(counter(&requests, LIST, 0), 0, "listing is lazy");
            let values = listing.collect::<Vec<_>>().await;
            assert_eq!(values.iter().filter(|item| item.is_ok()).count(), 2);
            assert_eq!(values.iter().any(|item| item.is_err()), fail);
            assert_eq!(counter(&requests, LIST, 0), 1);
            assert_eq!(counter(&requests, LIST, 1), u64::from(fail));
            if fail { assert!(counter(&requests, LIST, 3) >= 15_000); }
            let paths = futures::stream::iter([Ok(Path::from("data")), Ok(Path::from("bad"))]).boxed();
            let deletion = objects.delete_stream(paths);
            assert_eq!(counter(&requests, DELETE, 0), 0);
            let results = deletion.collect::<Vec<_>>().await;
            assert_eq!(results.len(), 2, "preserve every per-object result");
            assert!(results[0].is_ok());
            assert_eq!(results[1].is_err(), fail);
            assert_eq!(counter(&requests, DELETE, 0), 1, "a batch stream is not two network requests");
            assert_eq!(counter(&requests, DELETE, 1), u64::from(fail));
            assert!(counter(&requests, DELETE, 3) >= 30_000);
        }
    });
}

#[test]
fn abandoned_streams_are_not_successes_and_unpolled_lazy_operations_are_not_counted() {
    Runtime::new().unwrap().block_on(async {
        let (objects, requests) = fixture(false).await;
        drop(objects.list(None));
        drop(objects.delete_stream(futures::stream::empty().boxed()));
        assert_eq!(counter(&requests, LIST, 0), 0);
        assert_eq!(counter(&requests, DELETE, 0), 0);
        drop(objects.get(&Path::from("data")).await.unwrap());
        let mut body = objects.get(&Path::from("data")).await.unwrap().into_stream();
        assert_eq!(body.next().await.unwrap().unwrap().as_ref(), b"ab");
        drop(body);
        assert_eq!(counter(&requests, READ, 0), 2);
        assert_eq!(counter(&requests, READ, 1), 2);
        assert_eq!(counter(&requests, READ, 2), 2);
        let mut listing = objects.list(None);
        assert!(listing.next().await.unwrap().is_ok());
        drop(listing);
        assert_eq!(counter(&requests, LIST, 1), 1);
        let mut deletion = objects.delete_stream(futures::stream::iter([
            Ok(Path::from("data")), Ok(Path::from("bad")),
        ]).boxed());
        assert!(deletion.next().await.unwrap().is_ok());
        drop(deletion);
        assert_eq!(counter(&requests, DELETE, 1), 1);
    });
}

#[test]
fn compaction_limit_reaches_coordinator_and_embedded_worker() {
    for limit in [1, 8] {
        let settings = EngineOptions::from_java(1 << 20, 1 << 20, 4096, 100,
            64 << 20, 1 << 30, limit, 8, 3, "lz4", false).unwrap().settings(true);
        let coordinator = settings.compactor_options.unwrap();
        assert_eq!(coordinator.max_concurrent_compactions, limit as usize);
        assert_eq!(coordinator.worker.unwrap().max_concurrent_compactions, limit as usize);
    }
}
