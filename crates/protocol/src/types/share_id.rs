use serde::{Deserialize, Serialize};

/// 같은 공유 폴더를 가진 모든 장치에서 같은 값
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShareId([u8; 16]);

impl ShareId {
    pub fn from(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> [u8; 16] {
        self.0
    }
}
