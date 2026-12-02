//! 상대에게서 받은 변경을 디스크에 적용하기 전에 남기는 기록(`sync_pending`).
//! 감시자가 그 변경을 보고 내가 고친 것으로 오해하지 않게 하는 표시다.
//! 넣기(`record_pending`), 꺼내기(`take_matching_pending`), 지우기(`clear_pending`)를 모두 여기서 한다.

use std::path::Path;

use rfsync_protocol::Entry;
use rfsync_storage::SyncPending;

use crate::{error::EngineError, local::db::hex_from_hash};

/// 받아 적용할 변경을 기록한다. 디스크를 바꾸기 **전에** 불러야, 감시자가 변경을 볼 때 기록이 이미 있다.
///
/// `deleted`가 참이면 상대가 지운 파일을 지우려는 것이다.
pub(crate) fn record_pending(
    db_path: &Path,
    root_id: i64,
    entry: &Entry,
    deleted: bool,
) -> Result<(), EngineError> {
    let conn = rfsync_storage::open(db_path)?;

    let pending = SyncPending {
        path: entry.path.clone(),
        hash: hex_from_hash(entry.hash),
        deleted,
        version: entry.version.to_bytes()?,
    };
    rfsync_storage::put_sync_pending(&conn, root_id, &pending)?;
    Ok(())
}

/// 적용하지 못했을 때 남은 기록을 지운다. 지우지 않으면 나중에 내가 같은 파일을 고쳤을 때 잘못 쓰인다.
pub(crate) fn clear_pending(db_path: &Path, root_id: i64, path: &str) -> Result<(), EngineError> {
    let conn = rfsync_storage::open(db_path)?;
    rfsync_storage::delete_sync_pending(&conn, root_id, path)?;
    Ok(())
}

/// 경로의 `sync_pending` 기록이 지금 관측한 상태(`hash`, `deleted`)와 같을 때만 꺼낸다.
///
/// 받는 도중에 같은 경로의 다른 이벤트(받기 전 옛 파일, 내가 지우거나 고친 것)가 먼저 처리되면 기록은
/// 아직 쓰일 때가 아니다. 그때 꺼내 버리면 정작 받은 파일의 이벤트에서 상대의 version을 잃고 내 수정으로 기록된다.
/// 맞지 않으면 기록을 그대로 두고 `None`을 돌려준다. 받기에 실패하면 받는 쪽이 지운다.
pub(super) fn take_matching_pending(
    tx: &rfsync_storage::Transaction<'_>,
    root_id: i64,
    path: &str,
    hash: &str,
    deleted: bool,
) -> Result<Option<SyncPending>, EngineError> {
    let Some(pending) = rfsync_storage::take_sync_pending(tx, root_id, path)? else {
        return Ok(None);
    };
    if pending.hash == hash && pending.deleted == deleted {
        return Ok(Some(pending));
    }
    rfsync_storage::put_sync_pending(tx, root_id, &pending)?;
    Ok(None)
}
