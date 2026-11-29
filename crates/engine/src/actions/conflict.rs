//! 동시 수정 충돌 처리: 내가 진 파일을 골라(`lost_conflicts`), 내 내용을 `.sync-conflict-*`로 남기고(`preserve_file`)
//! 이긴 상대 파일을 받는다(`resolve_conflicts`).

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};

use rfsync_protocol::{DeviceId, Entry};
use tracing::{debug, info, warn};

use super::{
    blocking,
    path::resolve_in_root,
    receive::{FetchOutcome, OnExisting, fetch_file},
};
use crate::{
    error::EngineError,
    local::LocalRoot,
    peer::PeerHandle,
    sync::conflict::{Winner, conflict_path, decide_winner},
};

/// 충돌에서 내가 진 파일. 내 파일과 이긴 상대 파일의 짝이다.
pub(crate) struct LostConflict {
    mine: Entry,
    theirs: Entry,
}

/// 동시에 고친 파일 중 내가 진 것만 골라낸다. 이긴 쪽은 아무것도 하지 않는다. 진 쪽이 내용을 남기고
/// 이긴 쪽 파일을 받아 가면 양쪽이 같아진다. 상대 장치를 알 수 없으면 승자를 가릴 수 없어 건드리지 않는다.
pub(crate) fn lost_conflicts(
    mine: &[Entry],
    conflicts: &[Entry],
    me: DeviceId,
    peer_id: Option<DeviceId>,
) -> Vec<LostConflict> {
    let Some(peer_id) = peer_id else {
        if !conflicts.is_empty() {
            warn!("상대 장치를 알 수 없어 동시에 고친 파일을 처리하지 않습니다");
        }
        return Vec::new();
    };

    let mut lost = Vec::new();
    for theirs in conflicts {
        let Some(mine) = mine.iter().find(|entry| entry.path == theirs.path) else {
            continue;
        };
        match decide_winner(mine, theirs, me, peer_id) {
            Winner::Mine => info!(
                "동시에 고친 파일이 내 것이 이겨 유지합니다: {}",
                theirs.path
            ),
            Winner::Theirs => lost.push(LostConflict {
                mine: mine.clone(),
                theirs: theirs.clone(),
            }),
        }
    }
    lost
}

/// 내가 진 파일을 하나씩 처리한다. 내 내용을 `.sync-conflict-*` 이름으로 남긴 뒤, 이긴 상대 파일을 받아 덮어쓴다.
///
/// 남기는 데 실패하면 상대 파일로 덮어쓰지 않는다(내용을 잃지 않는 것이 먼저다). 받은 파일의 버전은
/// 두 쪽의 버전을 합친 것이라 양쪽을 모두 앞서, 이후 상대가 같은 내용으로 보고 버전만 합친다.
pub(crate) async fn resolve_conflicts(
    peer: PeerHandle,
    root: LocalRoot,
    db_path: PathBuf,
    me: DeviceId,
    lost: Vec<LostConflict>,
) {
    for LostConflict { mine, theirs } in lost {
        let Some((preserved, outcome)) = preserve_loser(&root.path, &mine, me).await else {
            continue;
        };
        match outcome {
            PreserveOutcome::Preserved(_) => {
                info!("동시에 고쳐 내가 져서 내 파일을 남겼습니다: {preserved}")
            }
            PreserveOutcome::SourceMissing => debug!("남길 파일이 이미 없습니다: {}", mine.path),
            // `AlreadyExists`는 `preserve_loser`가 이름을 바꿔 다시 시도하므로 여기까지 오지 않는다.
            PreserveOutcome::NotRegularFile | PreserveOutcome::AlreadyExists => {
                warn!(
                    "진 파일을 남길 수 없어 덮어쓰지 않습니다: {} ({outcome:?})",
                    mine.path
                );
                continue;
            }
        }

        let mut incoming = theirs;
        incoming.version.merge(&mine.version);
        // 남긴 내용 그대로일 때만 덮어쓴다. 남긴 뒤 받는 동안 또 고쳤다면 그 수정을 잃지 않도록 멈춘다.
        let on_existing = match outcome {
            PreserveOutcome::Preserved(hash) => OnExisting::ReplaceIfHash(hash),
            _ => OnExisting::Fail,
        };
        match fetch_file(&peer, &root, &db_path, &incoming, on_existing).await {
            Ok(FetchOutcome::Saved) => {
                info!("충돌에서 이긴 상대의 파일로 바꿨습니다: {}", incoming.path)
            }
            Ok(FetchOutcome::MissingOnPeer) => {
                warn!("상대에게 파일이 없습니다: {}", incoming.path)
            }
            Ok(FetchOutcome::ChangedOnPeer) => warn!(
                "목록을 받은 뒤 상대의 파일이 바뀌어 받지 않습니다: {}",
                incoming.path
            ),
            Ok(FetchOutcome::ChangedLocally) => info!(
                "남긴 뒤 내 파일이 또 바뀌어 덮어쓰지 않았습니다: {}",
                incoming.path
            ),
            Err(e) => warn!(
                "충돌에서 이긴 파일을 받지 못했습니다: {}: {e}",
                incoming.path
            ),
        }
    }
}

/// 같은 이름에 다른 내용이 이미 있을 때 이름을 바꿔 가며 시도하는 최대 횟수.
const MAX_PRESERVE_ATTEMPTS: u32 = 10;

/// 내가 진 파일을 남긴다. 이름에 다른 내용이 이미 있으면 번호를 붙여 다른 이름으로 다시 시도한다.
/// 남긴 이름과 결과를 돌려주며, 실패하면 이유를 로그에 남기고 `None`이다.
async fn preserve_loser(
    root: &Path,
    mine: &Entry,
    me: DeviceId,
) -> Option<(String, PreserveOutcome)> {
    for attempt in 0..MAX_PRESERVE_ATTEMPTS {
        let preserved = conflict_path(&mine.path, mine.modified_secs, me, attempt);
        let (root, path, name) = (root.to_path_buf(), mine.path.clone(), preserved.clone());
        match blocking(move || preserve_file(&root, &path, &name)).await {
            Ok(PreserveOutcome::AlreadyExists) => continue,
            Ok(outcome) => return Some((preserved, outcome)),
            Err(e) => {
                warn!(
                    "진 파일을 남기지 못해 덮어쓰지 않습니다: {}: {e}",
                    mine.path
                );
                return None;
            }
        }
    }
    warn!(
        "진 파일을 남길 이름을 찾지 못해 덮어쓰지 않습니다: {}",
        mine.path
    );
    None
}

/// `preserve_file`의 결과.
#[derive(Debug, PartialEq)]
pub(crate) enum PreserveOutcome {
    /// 남겼다. 값은 남긴 시점 내용의 해시다. 이어서 이 파일을 새 내용으로 바꿀 때 그 사이에 또 바뀌었는지 확인하는 데 쓴다.
    Preserved([u8; 32]),
    /// 보존할 파일이 이미 없다. 지킬 내용이 없으니 할 일이 없다.
    SourceMissing,
    /// 일반 파일이 아니다(폴더, 심볼릭 링크 등). 보존하지 않는다.
    NotRegularFile,
    /// 보존할 이름에 다른 내용의 파일이 이미 있다. 덮어쓰지 않는다.
    AlreadyExists,
}

/// 충돌에서 질 내 파일(`requested`)을 같은 폴더의 `preserved` 이름으로 남겨 둔다.
///
/// 두 이름이 같은 폴더에 있어야 한다. 하드 링크로 만들어서 같은 순간의 내용이 그대로 남고,
/// 이어서 원래 이름이 새 파일로 바뀌어도(이름 바꾸기로 덮어쓰기) 보존한 쪽은 옛 내용을 유지한다.
/// 하드 링크를 지원하지 않는 곳에서는 내용을 복사한다(`copy_exclusive`).
///
/// 하드 링크는 독립된 복사본이 아니다. 링크를 만든 뒤 누가 원본을 제자리에서 고치거나 줄이면(에디터의 교체 저장은
/// 새 파일을 만들어 해당하지 않는다) 남긴 파일에도 그대로 반영된다. 그래도 내용이 사라지지는 않고 그 최신 내용이 남는다.
/// 복사본으로 만들면 원본이 쓰이는 중에 읽어 내용이 섞일 수 있어 하드 링크를 택했다.
/// 반환값의 해시는 남긴 시점 내용이므로, 호출한 쪽이 그 뒤 바뀌었는지 확인할 수 있다.
///
/// 보존할 이름에 내용이 같은 파일이 이미 있으면 이전 시도에서 남긴 것이므로 그대로 쓰고 `Preserved`다.
/// 받기가 실패해 같은 충돌을 다시 처리할 때 멈추지 않게 하기 위해서다. 내용이 다르면 `AlreadyExists`다.
///
/// 경로는 `save_received_file`과 같은 수준으로 검증한다. 글자 검증 뒤에, 부모 폴더의 실제 경로(심볼릭 링크를 푼 것)가
/// 루트 안인지 확인하고, 파일 자체가 심볼릭 링크이면 링크가 가리키는 파일을 건드리지 않도록 보존하지 않는다.
pub(crate) fn preserve_file(
    root: &Path,
    requested: &str,
    preserved: &str,
) -> Result<PreserveOutcome, EngineError> {
    let outside = || EngineError::InvalidEntryPath(PathBuf::from(requested));

    let source = resolve_in_root(root, requested)?;
    let target = resolve_in_root(root, preserved)?;
    if source.parent() != target.parent() {
        return Err(outside());
    }

    let real_root = root.canonicalize()?;
    let parent = source.parent().ok_or_else(outside)?;
    let real_parent = match parent.canonicalize() {
        Ok(real) => real,
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(PreserveOutcome::SourceMissing);
        }
        Err(e) => return Err(e.into()),
    };
    if !real_parent.starts_with(&real_root) {
        return Err(outside());
    }
    let source = real_parent.join(source.file_name().ok_or_else(outside)?);
    let target = real_parent.join(target.file_name().ok_or_else(outside)?);

    let metadata = match source.symlink_metadata() {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(PreserveOutcome::SourceMissing),
        Err(e) => return Err(e.into()),
    };
    if !metadata.is_file() {
        return Ok(PreserveOutcome::NotRegularFile);
    }
    let hash = match hash_file(&source) {
        Ok(hash) => hash,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(PreserveOutcome::SourceMissing),
        Err(e) => return Err(e.into()),
    };
    if let Ok(existing) = target.symlink_metadata() {
        let same = existing.is_file() && hash_file(&target)? == hash;
        return Ok(if same {
            PreserveOutcome::Preserved(hash)
        } else {
            PreserveOutcome::AlreadyExists
        });
    }

    link_or_copy(&source, &target, hash)
}

/// 하드 링크로 `target`을 만들고, 안 되면 복사한다. 결과를 `PreserveOutcome`으로 옮긴다.
fn link_or_copy(
    source: &Path,
    target: &Path,
    hash: [u8; 32],
) -> Result<PreserveOutcome, EngineError> {
    match std::fs::hard_link(source, target) {
        Ok(()) => Ok(PreserveOutcome::Preserved(hash)),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(PreserveOutcome::AlreadyExists),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(PreserveOutcome::SourceMissing),
        Err(_) => match copy_exclusive(source, target) {
            Ok(()) => Ok(PreserveOutcome::Preserved(hash)),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(PreserveOutcome::AlreadyExists),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(PreserveOutcome::SourceMissing),
            Err(e) => Err(e.into()),
        },
    }
}

/// `source`의 내용을 새 파일 `target`로 복사한다. `target`이 이미 있으면(다른 작업이 그 사이에 만든 파일이나
/// 심볼릭 링크 포함) 건드리지 않고 `AlreadyExists`다. 복사 중 실패하면 반쯤 쓴 `target`을 지운다.
fn copy_exclusive(source: &Path, target: &Path) -> std::io::Result<()> {
    let mut from = std::fs::File::open(source)?;
    // `create_new`는 존재 확인과 생성이 한 번에 일어나고, 있는 심볼릭 링크를 따라가지 않는다.
    let mut to = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)?;
    let copied = std::io::copy(&mut from, &mut to).and_then(|_| to.sync_all());
    if copied.is_err() {
        drop(to);
        let _ = std::fs::remove_file(target);
    }
    copied
}

/// 파일 내용의 해시.
fn hash_file(path: &Path) -> std::io::Result<[u8; 32]> {
    let hash = blake3::Hasher::new()
        .update_reader(&mut std::fs::File::open(path)?)?
        .finalize();
    Ok(*hash.as_bytes())
}

#[cfg(test)]
mod tests;
