use std::{fmt::Display, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// 같은 공유 폴더를 가진 모든 장치에서 같은 값
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShareId([u8; 16]);

impl ShareId {
    pub fn generate() -> Self {
        Self(*Uuid::new_v4().as_bytes())
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> [u8; 16] {
        self.0
    }
}

impl Display for ShareId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let uuid = Uuid::from_bytes(self.0);
        write!(f, "{}", uuid)
    }
}

impl FromStr for ShareId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let uuid = Uuid::from_str(s)?;
        Ok(Self(*uuid.as_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 표시한_문자열을_다시_읽으면_같은_share_id다() {
        let share = ShareId::generate();

        let parsed: ShareId = share.to_string().parse().unwrap();

        assert_eq!(parsed, share);
    }

    #[test]
    fn uuid_형식이_아니면_거부한다() {
        assert!("not-a-uuid".parse::<ShareId>().is_err());
        assert!("".parse::<ShareId>().is_err());
    }
}
