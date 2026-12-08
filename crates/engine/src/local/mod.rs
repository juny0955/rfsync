//! 내 폴더를 다루는 쪽: 루트 등록, 스냅샷(디스크→DB), 파일 감시, 내 파일 목록(index) 읽기,
//! 받은 변경 기록(`sync_pending`), 같은 내용의 버전 합치기. 엔진에서 DB(`rfsync_storage`)를 만지는 곳은 여기와 `peer`(페어링한 장치 저장·조회)뿐이다.
//! 상대 장치(`peer`)를 알지 못한다. 둘을 함께 쓰는 일은 `actions`와 coordinator가 맡는다.

mod db;
mod index;
mod merge;
mod pending;
mod root;
mod snapshot;
mod watcher;

pub(crate) use index::{IndexRead, load_index};
pub(crate) use merge::merge_versions;
pub(crate) use pending::{clear_pending, record_pending};
pub(crate) use root::{LocalRoot, all_roots};
pub use root::{join_share_root, register_root};
pub(crate) use watcher::spawn_watcher;
pub use watcher::watch_root;
