//! 내 폴더를 다루는 쪽: 루트 등록, 스냅샷(디스크→DB), 파일 감시, 내 파일 목록(index) 읽기.
//! 상대 장치(`peer`)를 알지 못한다. 둘을 함께 쓰는 일은 `actions`와 coordinator가 맡는다.

mod index;
mod root;
mod snapshot;
mod watcher;

pub(crate) use index::load_index;
pub(crate) use root::{LocalRoot, all_roots};
pub use root::{join_share_root, register_root};
pub(crate) use watcher::spawn_watcher;
pub use watcher::watch_root;
