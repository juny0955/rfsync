//! 상대 장치와 통신하는 쪽: 장치 신원, 페어링, 세션.
//! 내 폴더(`local`)를 알지 못한다. 둘을 함께 쓰는 일은 `actions`와 coordinator가 맡는다.

mod event;
mod handle;
mod identity;
mod pairing;
mod session;

pub use event::{FileOffer, PeerEvent};
pub use handle::PeerHandle;
#[cfg(test)]
pub(crate) use handle::{ControlMessage, TestPeer};
pub use identity::{Identity, load_or_create_identity};
pub(crate) use pairing::{bind_pair_listener, pair_connect, pair_listen};
pub use pairing::{connect, listen};
pub(crate) use session::SharedIndex;
pub(crate) use session::run;
