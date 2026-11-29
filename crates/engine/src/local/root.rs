use std::path::{Path, PathBuf};

use rfsync_protocol::{DeviceId, ShareId};

use super::snapshot::create_initial_snapshot;
use crate::error::EngineError;

/// 폴더를 루트로 등록하고 초기 스냅샷을 만든다. 스냅샷의 파일은 내가 처음 본 것이므로 `me`의 카운터가 1이다.
pub fn register_root(root: &Path, db_path: &Path, me: DeviceId) -> Result<i64, EngineError> {
    add_root(root, db_path, me, ShareId::generate(), false)
}

/// 폴더를 동기화 폴더로 추가한다
pub fn join_share_root(
    root: &Path,
    db_path: &Path,
    me: DeviceId,
    share_id: ShareId,
) -> Result<i64, EngineError> {
    add_root(root, db_path, me, share_id, true)
}

fn add_root(
    root: &Path,
    db_path: &Path,
    me: DeviceId,
    share_id: ShareId,
    join: bool,
) -> Result<i64, EngineError> {
    let mut conn = rfsync_storage::open(db_path)?;

    let absolute_root = root.canonicalize()?;
    let local_path = absolute_root
        .to_str()
        .ok_or_else(|| EngineError::InvalidRootPath(absolute_root.clone()))?;

    if join && !rfsync_fs::is_empty_dir(&absolute_root)? {
        return Err(EngineError::IsNotEmptyDir(absolute_root));
    }

    if rfsync_storage::exists_root_by_share_id(&conn, share_id.as_bytes())? {
        return Err(EngineError::RootAlreadyExists(share_id));
    }

    let entries = rfsync_fs::scan(Path::new(local_path))?;

    let root_id = create_initial_snapshot(&mut conn, me, local_path, share_id, &entries)?;
    Ok(root_id)
}

#[derive(Clone)]
pub(crate) struct LocalRoot {
    pub id: i64,
    pub path: PathBuf,
    pub share_id: ShareId,
}

/// DB에 등록된 루트들
pub(crate) fn all_roots(db_path: &Path) -> Result<Vec<LocalRoot>, EngineError> {
    let conn = rfsync_storage::open(db_path)?;
    let roots = rfsync_storage::list_roots(&conn)?;

    Ok(roots
        .into_iter()
        .map(|root| LocalRoot {
            id: root.id,
            path: PathBuf::from(&root.local_path),
            share_id: ShareId::from_bytes(root.share_id),
        })
        .collect())
}
