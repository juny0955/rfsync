use std::{io, num::TryFromIntError, path::PathBuf, time::SystemTimeError};

use rfsync_fs::error::FsError;
use rfsync_ipc::IpcError;
use rfsync_network::NetworkError;
use rfsync_protocol::{ProtocolError, ShareId};
use rfsync_storage::error::StorageError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("root 경로를 UTF-8 문자열로 표현할 수 없습니다: {}", .0.display())]
    InvalidRootPath(PathBuf),

    #[error("지원하지 않는 항목 경로입니다: {}", .0.display())]
    InvalidEntryPath(PathBuf),

    #[error("부모 폴더를 찾을 수 없습니다: {}", .0.display())]
    ParentFolderNotFound(PathBuf),

    #[error("저장된 파일을 찾을 수 없습니다: {}", .0.display())]
    FileNotFound(PathBuf),

    #[error("저장된 폴더를 찾을 수 없습니다: {}", .0.display())]
    FolderNotFound(PathBuf),

    #[error("비어있지 않은 폴더입니다: {}", .0.display())]
    IsNotEmptyDir(PathBuf),

    #[error("등록되지 않은 root입니다: {0}")]
    RootNotFound(i64),

    #[error("이미 존재하는 root 입니다: {0}")]
    RootAlreadyExists(ShareId),

    #[error("입출력 오류: {0}")]
    Io(#[from] io::Error),

    #[error("파일 시스템 오류: {0}")]
    Fs(#[from] FsError),

    #[error("저장소 오류: {0}")]
    Storage(#[from] StorageError),

    #[error("네트워크 오류: {0}")]
    Network(#[from] NetworkError),

    #[error("프로토콜 오류: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("파일 시간 오류: {0}")]
    Time(#[from] SystemTimeError),

    #[error("정수 변환 오류: {0}")]
    IntegerConversion(#[from] TryFromIntError),

    #[error("올바르지 않은 해시입니다: {0}")]
    InvalidHash(String),

    #[error("받은 파일의 해시가 맞지 않습니다: {0}")]
    HashMismatch(String),

    #[error("받는 동안 내 파일이 바뀌어 덮어쓰지 않았습니다: {0}")]
    LocalChanged(String),

    #[error("상대와의 연결이 끝나 보낼 수 없습니다")]
    PeerDisconnected,

    #[error("예상하지 못한 메시지입니다: {0}가 와야 합니다")]
    UnexpectedMessage(&'static str),

    #[error("IPC 오류: {0}")]
    Ipc(#[from] IpcError),

    #[error("이미 다른 데몬이 실행 중입니다: {}", .0.display())]
    DaemonAlreadyRunning(PathBuf),

    #[error("소켓 경로에 소켓이 아닌 파일이 있습니다: {}", .0.display())]
    NotASocket(PathBuf),
}
