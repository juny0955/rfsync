//! 엔진의 값을 `rfsync_storage`의 저장 형식에 맞추는 도우미: 쓰기 트랜잭션 시작, 해시의 hex 변환, 경로 나누기.
//! 저장 형식이 바뀌면 이 파일만 고치면 되도록, `local` 안에서 DB 형식을 다루는 일은 여기를 거친다.

use rfsync_storage::{DbConnection, error::StorageError};

use crate::error::EngineError;

/// 쓰기 트랜잭션을 시작한다. 처음부터 쓰기 잠금을 잡아, 읽고 나서 쓰려는 사이에 다른 연결(받는 쪽의
/// `sync_pending` 기록 등)이 먼저 써서 `database is locked`로 바로 실패하는 일을 막는다. 잠겨 있으면 기다린다.
pub(super) fn begin_write(
    conn: &mut DbConnection,
) -> Result<rfsync_storage::Transaction<'_>, EngineError> {
    Ok(conn
        .transaction_with_behavior(rfsync_storage::TransactionBehavior::Immediate)
        .map_err(StorageError::from)?)
}

/// DB에 hex 문자열로 저장된 해시를 32바이트로 바꾼다. 길이가 틀리거나 hex가 아니면 `InvalidHash`다.
pub(super) fn hash_from_hex(hex: &str) -> Result<[u8; 32], EngineError> {
    let hash =
        blake3::Hash::from_hex(hex).map_err(|_| EngineError::InvalidHash(hex.to_string()))?;

    Ok(*hash.as_bytes())
}

/// 32바이트 해시를 DB에 저장하는 hex 문자열(소문자 64글자)로 바꾼다. 스캐너가 저장하는 형식과 같다.
pub(super) fn hex_from_hash(hash: [u8; 32]) -> String {
    blake3::Hash::from_bytes(hash).to_hex().to_string()
}

/// `a/b/c.txt` 같은 경로를 폴더 경로(`a/b`)와 이름(`c.txt`)으로 나눈다. 루트 바로 아래 파일이면 폴더 경로는 빈 문자열이다.
pub(super) fn split_parent_and_name(target_path: &str) -> (&str, &str) {
    target_path.rsplit_once('/').unwrap_or(("", target_path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 올바른_hex는_32바이트로_바뀐다() {
        let hex = "00".repeat(31) + "ff"; // 00 31번 + ff
        let bytes = hash_from_hex(&hex).unwrap();
        assert_eq!(bytes[0], 0);
        assert_eq!(bytes[31], 255);
    }

    #[test]
    fn 길이가_틀리거나_hex가_아니면_에러() {
        assert!(hash_from_hex("abc").is_err()); // 너무 짧음
        assert!(hash_from_hex(&"zz".repeat(32)).is_err()); // 64글자지만 hex가 아님
    }

    #[test]
    fn 해시를_hex로_바꿨다가_되돌리면_같다() {
        let hash = *blake3::hash(b"hello").as_bytes();

        let hex = hex_from_hash(hash);

        assert_eq!(hex.len(), 64);
        assert_eq!(hex, hex.to_lowercase());
        assert_eq!(hash_from_hex(&hex).unwrap(), hash);
    }

    #[test]
    fn 경로를_폴더와_이름으로_나눈다() {
        assert_eq!(split_parent_and_name("a/b/c.txt"), ("a/b", "c.txt"));
        assert_eq!(split_parent_and_name("c.txt"), ("", "c.txt"));
    }
}
