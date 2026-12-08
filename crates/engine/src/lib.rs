//! rfsync 엔진: 내 폴더를 감시하고, 페어링된 장치와 share 단위로 파일을 맞춘다.
//!
//! # 구조
//!
//! 폴더 하나가 층 하나다. 위 층은 아래 층만 쓰고, 아래 층은 위 층을 모른다.
//!
//! ```text
//! daemon        데몬 조립: IPC, 감시자, coordinator, 세션을 띄워 잇는다 (run)
//!   │
//!   ├─ ipc        CLI 요청 처리: 루트 등록·합류, 페어링, 목록 조회
//!   │
//!   └─ coordinator  이벤트를 차례로 처리한다 (세션 이벤트, 내 폴더 변화, 루트 추가)
//!        │            state: share별 상태(내 루트, 내 목록, 연결된 상대)
//!        │
//!        ├─ plan      무엇을 할지 정하는 순수 계산 (목록 비교, 충돌 승자). I/O 없음
//!        │
//!        └─ actions   정한 일을 실제로 한다. 일 하나 = 파일 하나
//!             │         receive · delete · conflict · serve
//!             │
//!             ├─ local  내 폴더: 루트 등록, 스냅샷(디스크→DB), 감시, 내 목록 읽기,
//!             │           받은 변경 기록(sync_pending), 버전 합치기. DB 접근은 여기서만 한다
//!             └─ peer   상대 장치: 신원, 페어링, 세션(QUIC 연결·제어 스트림), 손잡이
//! ```
//!
//! # 의존 규칙
//!
//! - `local`과 `peer`는 서로를 모른다. 둘을 함께 쓰는 곳은 `actions`, `coordinator`, `ipc`, `daemon`이다.
//! - `plan`은 엔진의 다른 모듈을 쓰지 않고 `rfsync_protocol` 타입만 다룬다. 디스크·DB·네트워크를 건드리면 `actions`로 간다.
//! - `actions`는 무엇을 할지 정하지 않는다. 결정은 `plan`이, 순서는 `coordinator`가 맡는다.
//! - 하위 크레이트: `local` → `rfsync_fs`·`rfsync_storage`, `peer` → `rfsync_network`·`rfsync_storage`,
//!   `ipc` → `rfsync_ipc`. 모두 `rfsync_protocol` 타입을 쓴다.
//!
//! # 흐름 예: 상대가 파일을 고쳤을 때
//!
//! `peer::session`이 `IndexUpdate`를 받아 `PeerEvent::IndexUpdated`로 올린다 → `coordinator`가
//! `plan::SyncPlan`으로 받을 것을 정한다 → `actions::spawn_transfers`가 `actions::receive`로 받아
//! 내 폴더에 쓴다 → `local::watcher`가 변화를 DB에 반영하고 coordinator에 알린다.

mod actions;
mod config;
mod coordinator;
mod daemon;
pub mod error;
#[cfg(unix)]
mod ipc;
mod local;
mod peer;
mod plan;

pub use config::{DEFAULT_PORT, db_path, socket_path};
pub use daemon::run;
pub use local::{join_share_root, register_root, watch_root};
pub use peer::{Identity, connect, listen, load_or_create_identity};
pub use rfsync_protocol::{DeviceId, ShareId};
