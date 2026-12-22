use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

use super::concurrency_probe::ConcurrencyProbe;

/// What a test observes about, or answers for, each read of a local store.
#[async_trait]
pub trait ReadHook: std::fmt::Debug + Send + Sync + 'static {
    async fn get_opts(
        &self,
        inner: &LocalFileSystem,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult>;
}

#[derive(Debug)]
struct HookedStore<H> {
    inner: LocalFileSystem,
    hook: H,
}

pub fn hooked_store(hook: impl ReadHook) -> Arc<dyn ObjectStore> {
    Arc::new(HookedStore {
        inner: LocalFileSystem::new(),
        hook,
    })
}

impl<H: ReadHook> std::fmt::Display for HookedStore<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HookedStore({:?})", self.hook)
    }
}

#[async_trait]
impl<H: ReadHook> ObjectStore for HookedStore<H> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.hook.get_opts(&self.inner, location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The location of every non-HEAD read.
pub type Gets = Arc<Mutex<Vec<Path>>>;

#[derive(Debug)]
struct TrackedReads {
    gets: Gets,
    concurrency: Option<ConcurrencyProbe>,
}

#[async_trait]
impl ReadHook for TrackedReads {
    async fn get_opts(
        &self,
        inner: &LocalFileSystem,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult> {
        if !options.head {
            self.gets.lock().unwrap().push(location.clone());
        }
        // For data-file needles the peak is only meaningful when the plan is built but never
        // executed: execution re-reads data files without holding a permit.
        if !options.head
            && let Some(probe) = &self.concurrency
            && probe.is_probed_read(location)
        {
            let _in_flight = probe.enter().await;
            return inner.get_opts(location, options).await;
        }
        inner.get_opts(location, options).await
    }
}

pub fn tracking_store() -> (Arc<dyn ObjectStore>, Gets) {
    let gets = Gets::default();
    let store = hooked_store(TrackedReads {
        gets: Arc::clone(&gets),
        concurrency: None,
    });
    (store, gets)
}

/// A store with the peak of its concurrent reads that match `needles`. `expected_peak` is the peak
/// the test asserts; probed reads wait until that many are in flight.
pub fn probed_store(
    needles: Vec<String>,
    expected_peak: usize,
) -> (Arc<dyn ObjectStore>, Arc<AtomicUsize>) {
    let (probe, peak) = ConcurrencyProbe::new(needles, expected_peak);
    let store = hooked_store(TrackedReads {
        gets: Gets::default(),
        concurrency: Some(probe),
    });
    (store, peak)
}

pub fn count_gets_matching(gets: &Gets, needle: &str) -> usize {
    gets.lock()
        .unwrap()
        .iter()
        .filter(|p| p.as_ref().contains(needle))
        .count()
}
