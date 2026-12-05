//! Startup verification of native object-store conditions; no write emulation.
use super::*;

/// Refuse an endpoint that silently accepts conflicting creates or stale updates.
/// Runs before opening the engine and uses only an isolated probe key.
/// A successful probe does not establish cross-process fencing or remote durability.
pub(crate) async fn verify_native(objects: &dyn ObjectStore, prefix: &Path) -> Result<()> {
    use slatedb::object_store::{Error, UpdateVersion};
    let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(error)?.as_nanos();
    let probe = prefix.clone().join(format!("sibench-condition-check-{}-{nonce}-{}",
        std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    let create = || PutOptions { mode: PutMode::Create, ..Default::default() };
    let update = |put: &PutResult| PutOptions {
        mode: PutMode::Update(UpdateVersion { e_tag: put.e_tag.clone(), version: put.version.clone() }),
        ..Default::default()
    };
    let check: Result<()> = async {
        let first = objects.put_opts(&probe, "first".into(), create()).await.map_err(error)?;
        match objects.put_opts(&probe, "conflict".into(), create()).await {
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => (),
            Err(failure) => return Err(format!("Native conditional create check failed: {failure}")),
            Ok(_) => return Err("Native conditional create was not enforced".into()),
        }
        if first.e_tag.is_none() && first.version.is_none() {
            return Err("Native conditional update has no version token".into());
        }
        if objects.get(&probe).await.map_err(error)?.bytes().await.map_err(error)?.as_ref() != b"first" {
            return Err("Conflicting create changed the probe object".into());
        }
        objects.put_opts(&probe, "second".into(), update(&first)).await.map_err(error)?;
        match objects.put_opts(&probe, "stale".into(), update(&first)).await {
            Err(Error::Precondition { .. }) => (),
            Err(failure) => return Err(format!("Native conditional update check failed: {failure}")),
            Ok(_) => return Err("Native conditional update was not enforced".into()),
        }
        if objects.get(&probe).await.map_err(error)?.bytes().await.map_err(error)?.as_ref() != b"second" {
            return Err("Stale update changed the probe object".into());
        }
        Ok(())
    }.await;
    let cleanup = objects.delete(&probe).await.map_err(error);
    match (check, cleanup) {
        (Err(first), Err(cleanup)) => Err(format!("{first}; probe cleanup failed: {cleanup}")),
        (Err(first), _) => Err(first),
        (Ok(()), result) => result,
    }
}
