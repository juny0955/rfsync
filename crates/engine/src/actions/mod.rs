//! 상대와 맞추기 위해 실제로 하는 일: 받기, 지우기, 충돌 보존, 보내 주기, 버전 합치기.
//! 일 하나가 파일 하나다. 디스크·DB 작업과 그것을 비동기로 감싸 차례로 처리하는 코드를 같은 파일에 둔다.
//! `local`(내 폴더)과 `peer`(상대 연결)를 함께 쓰는 곳이며, 무엇을 할지는 정하지 않는다(그건 coordinator가 정한다).

mod conflict;
mod delete;
mod merge;
mod path;
mod pending;
mod receive;
mod serve;

use crate::error::EngineError;

pub(crate) use conflict::{LostConflict, lost_conflicts, resolve_conflicts};
pub(crate) use delete::delete_files;
pub(crate) use merge::merge_versions;
pub(crate) use receive::fetch_entries;
pub(crate) use serve::serve_file;

/// 파일을 읽거나 DB를 여는 블로킹 작업을 전용 스레드에서 돌린다.
/// 작업이 패닉 등으로 끝나지 못한 경우도 작업의 오류와 같은 `EngineError`로 돌려준다.
pub(crate) async fn blocking<T, F>(work: F) -> Result<T, EngineError>
where
    F: FnOnce() -> Result<T, EngineError> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(std::io::Error::other)?
}
