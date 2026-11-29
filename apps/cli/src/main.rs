use std::{error::Error, net::SocketAddr, path::PathBuf, process::ExitCode};

use clap::{Parser, Subcommand};
use rfsync_engine::{ShareId, db_path, socket_path};
use rfsync_ipc::{
    Request,
    Response::{self},
};

#[derive(Parser)]
#[command(name = "rfsync", version, about = "파일 동기화 도구")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 동기화 폴더를 등록합니다.
    Add {
        /// 동기화할 폴더 경로
        path: PathBuf,
    },
    /// 페어링을 시작합니다. 코드를 출력하고 상대가 접속할 때까지 기다립니다.
    PairListen,
    /// 주소와 코드를 입력하여 페어링합니다.
    PairConnect {
        /// peer 주소
        addr: SocketAddr,
        /// 페어링 코드
        code: String,
    },
    /// 내 장치에 등록된 루트 목록 출력
    Roots,
    /// 동기화 진행
    JoinRoot { share_id: ShareId, path: PathBuf },
}

impl Command {
    pub fn request(self) -> Result<Request, Box<dyn Error>> {
        let request = match self {
            Command::Add { path } => {
                // 데몬과 현재 폴더가 다를 수 있으므로 절대 경로로 바꿔 보낸다.
                Request::AddRoot {
                    path: path
                        .canonicalize()
                        .map_err(|e| format!("{}: {e}", path.display()))?,
                }
            }
            Command::PairListen => Request::PairListen,
            Command::PairConnect { addr, code } => Request::PairConnect { addr, code },
            Command::Roots => Request::Roots,
            Command::JoinRoot { share_id, path } => Request::JoinRoot {
                share_id: share_id.as_bytes(),
                path: path
                    .canonicalize()
                    .map_err(|e| format!("{}: {e}", path.display()))?,
            },
        };

        Ok(request)
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let socket = socket_path(db_path());

    let request = match cli.command.request() {
        Ok(req) => req,
        Err(e) => {
            eprintln!("오류: {e}");
            return ExitCode::FAILURE;
        }
    };

    // 요청을 마쳤을 때 알릴 말. 목록처럼 출력 자체가 결과인 요청은 따로 알리지 않는다.
    // 새 요청이 생기면 여기서 빠뜨리지 않도록 `_`로 묶지 않는다.
    let success = match &request {
        Request::AddRoot { .. } => Some("root 등록 및 초기 스냅샷 생성 완료"),
        Request::PairListen | Request::PairConnect { .. } => Some("페어링 성공"),
        Request::JoinRoot { .. } => Some("동기화 폴더 지정 성공"),
        Request::Ping | Request::Roots => None,
    };

    let result = rfsync_ipc::request_streaming(&socket, &request, |response| {
        if let Response::PairingCode(code) = response {
            println!("code: {code}");
        }

        if let Response::Roots(roots) = response {
            if roots.is_empty() {
                println!("등록된 루트가 없습니다");
            } else {
                for (idx, root) in roots.iter().enumerate() {
                    println!("{}. {root}", idx + 1);
                }
            }
        }
    });

    match result {
        Ok(Response::Ok) => {
            if let Some(message) = success {
                println!("{message}");
            }
        }
        Ok(Response::Error(message)) => {
            eprintln!("오류: {message}");
            return ExitCode::FAILURE;
        }
        Ok(other) => {
            eprintln!("오류: 예상하지 못한 응답입니다: {other:?}");
            return ExitCode::FAILURE;
        }
        Err(error) => {
            eprintln!("오류: 데몬에 연결하지 못했습니다. 데몬이 실행 중인지 확인하세요: {error}");
            return ExitCode::FAILURE;
        }
    }

    ExitCode::SUCCESS
}
