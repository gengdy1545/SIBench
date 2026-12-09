//! Observe lazy object-store streams without buffering, prefetching or changing their results.
use super::Requests;
use futures::{stream::BoxStream, Stream};
use std::{pin::Pin, sync::Arc, task::{Context, Poll}, time::Instant};

pub(crate) struct ObservedStream<T> {
    inner: BoxStream<'static, slatedb::object_store::Result<T>>,
    requests: Arc<Requests>,
    kind: usize,
    started: Option<Instant>,
    bytes: u64,
    size: fn(&T) -> u64,
    failed: bool,
    finished: bool,
}

impl<T> ObservedStream<T> {
    pub(crate) fn new(inner: BoxStream<'static, slatedb::object_store::Result<T>>,
        requests: Arc<Requests>, kind: usize, started: Option<Instant>, size: fn(&T) -> u64) -> Self {
        Self { inner, requests, kind, started, bytes: 0, size, failed: false, finished: false }
    }

    fn finish(&mut self, consumed: bool) {
        if !self.finished {
            if let Some(started) = self.started {
                self.requests.record(self.kind, self.bytes, started, consumed && !self.failed);
            }
            self.finished = true;
        }
    }
}

impl<T> Stream for ObservedStream<T> {
    type Item = slatedb::object_store::Result<T>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished { return Poll::Ready(None); }
        // LIST and DELETE are lazy. Creating a stream without polling it issues no operation.
        this.started.get_or_insert_with(Instant::now);
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(result)) => {
                match &result {
                    Ok(value) => this.bytes += (this.size)(value),
                    Err(_) => this.failed = true,
                }
                Poll::Ready(Some(result))
            }
            Poll::Ready(None) => { this.finish(true); Poll::Ready(None) }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T> Drop for ObservedStream<T> {
    fn drop(&mut self) {
        // An abandoned operation is incomplete, not a successful full transfer/list/delete.
        self.finish(false);
    }
}
