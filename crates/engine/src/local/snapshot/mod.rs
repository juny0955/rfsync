use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use rfsync_fs::FsEntry;
use rfsync_protocol::{DeviceId, ShareId};
use rfsync_storage::{DbConnection, Root, error::StorageError};

use self::{
    apply::{apply_diff, remove_path, sync_directory, sync_file},
    diff::calc_diff,
};
use crate::error::EngineError;

use self::entry::{portable_path, to_local_storage_file};

mod apply;
mod diff;
mod entry;
mod version;

/// 쓰기 트랜잭션을 시작한다. 처음부터 쓰기 잠금을 잡아, 읽고 나서 쓰려는 사이에 다른 연결(받는 쪽의
/// `sync_pending` 기록 등)이 먼저 써서 `database is locked`로 바로 실패하는 일을 막는다. 잠겨 있으면 기다린다.
fn begin_write(conn: &mut DbConnection) -> Result<rfsync_storage::Transaction<'_>, EngineError> {
    Ok(conn
        .transaction_with_behavior(rfsync_storage::TransactionBehavior::Immediate)
        .map_err(StorageError::from)?)
}

pub fn create_initial_snapshot(
    conn: &mut DbConnection,
    me: DeviceId,
    local_path: &str,
    share_id: ShareId,
    entries: &[FsEntry],
) -> Result<i64, EngineError> {
    let tx = begin_write(conn)?;

    let root_id = rfsync_storage::insert_root(&tx, local_path, share_id.as_bytes())?;

    let mut folder_ids = HashMap::<PathBuf, i64>::new();
    let root_folder_id = rfsync_storage::insert_folder(&tx, root_id, "")?;
    folder_ids.insert(PathBuf::new(), root_folder_id);

    for entry in entries {
        if entry.is_dir() {
            let relative_path = portable_path(&entry.path)?;
            let folder_id = rfsync_storage::insert_folder(&tx, root_id, &relative_path)?;
            folder_ids.insert(entry.path.clone(), folder_id);
        }
    }

    for entry in entries.iter().filter(|entry| !entry.is_dir()) {
        let file = to_local_storage_file(entry, 0, &folder_ids, None, None, me)?;
        rfsync_storage::insert_file(&tx, &file)?;
    }

    tx.commit().map_err(StorageError::from)?;

    Ok(root_id)
}

/// root 전체 동기화
/// 1. 파일 삭제
/// 2. 폴더 삭제
/// 3. 폴더 추가
/// 4. 파일 추가
/// 5. 파일 수정
pub fn sync_root(conn: &mut DbConnection, root: &Root, me: DeviceId) -> Result<(), EngineError> {
    let entries = rfsync_fs::scan(Path::new(&root.local_path))?;

    let tx = begin_write(conn)?;
    let folders = rfsync_storage::get_folders_by_root_id(&tx, root.id)?;
    let files = rfsync_storage::get_files_by_root_id(&tx, root.id)?;

    let diff = calc_diff(&entries, &folders, &files)?;
    apply_diff(&tx, root.id, &folders, &files, diff, me)?;
    tx.commit().map_err(StorageError::from)?;

    Ok(())
}

pub fn sync_path(
    conn: &mut DbConnection,
    root: &Root,
    target: &Path,
    me: DeviceId,
) -> Result<(), EngineError> {
    let root_path = Path::new(&root.local_path);
    let entry = rfsync_fs::scan_path(root_path, target)?;

    let target_path = portable_path(target)?;
    let tx = begin_write(conn)?;

    match entry {
        Some(entry) if entry.is_dir() => {
            sync_directory(&tx, root.id, root_path, target, &target_path, entry, me)?
        }
        Some(entry) => sync_file(&tx, root.id, target, &target_path, entry, me)?,
        None => remove_path(&tx, root.id, &target_path, me)?,
    }

    tx.commit().map_err(StorageError::from)?;

    Ok(())
}

#[cfg(test)]
mod tests;
