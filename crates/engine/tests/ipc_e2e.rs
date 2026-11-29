//! 아무것도 등록되지 않은 데몬 둘을 띄우고, CLI가 하듯 소켓으로 루트 등록·합류(join)와 페어링을 시킨 뒤
//! 파일이 건너가는지 확인하는 e2e 테스트. 데몬을 다시 시작하지 않고 모두 실행 중에 이루어진다.
#![cfg(unix)]

use std::{
    error::Error,
    fs,
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU16, Ordering},
    time::Duration,
};

use rfsync_engine::{Identity, ShareId, run, socket_path};
use rfsync_ipc::{Request, Response, request, request_streaming};
use tempfile::TempDir;
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_blocking,
    time::{sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(20);

static NEXT_PORT: AtomicU16 = AtomicU16::new(45_000);

struct Daemon {
    dir: TempDir,
    root: PathBuf,
    db_path: PathBuf,
    identity: Identity,
    port: u16,
}

impl Daemon {
    fn new(files: &[(&str, &[u8])]) -> Result<Self, Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().join("root");
        fs::create_dir_all(&root)?;
        for (name, content) in files {
            fs::write(root.join(name), content)?;
        }
        let (cert, key) = rfsync_network::generate_certificate("rfsync")?;
        // 같은 프로세스의 데몬끼리 같은 포트를 받지 않도록 번호를 하나씩 올려가며 UDP·TCP 모두 비어 있는 포트를 고른다.
        let port = loop {
            let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
            if UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)).is_ok()
                && std::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).is_ok()
            {
                break port;
            }
        };
        Ok(Self {
            db_path: dir.path().join("daemon.db"),
            dir,
            root,
            identity: Identity { cert, key },
            port,
        })
    }

    fn socket(&self) -> PathBuf {
        socket_path(&self.db_path)
    }

    /// 이 데몬의 임시 폴더 안에 빈 폴더를 하나 더 만든다. 다른 share에 합류할 자리로 쓴다.
    fn empty_dir(&self, name: &str) -> Result<PathBuf, Box<dyn Error>> {
        let path = self.dir.path().join(name);
        fs::create_dir_all(&path)?;
        Ok(path)
    }
}

/// 소켓으로 요청 하나를 보내고 마지막 응답을 받는다. CLI와 같은 동기 클라이언트를 쓴다.
async fn ask(socket: PathBuf, req: Request) -> Response {
    spawn_blocking(move || request(&socket, &req).unwrap())
        .await
        .unwrap()
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let result = timeout(WAIT, async {
        while !condition() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(result.is_ok(), "시간 안에 이루어지지 않았다: {what}");
}

/// 루트를 등록하고 `Ok`를 확인한다.
async fn add_root(daemon: &Daemon, path: &Path) {
    let response = ask(
        daemon.socket(),
        Request::AddRoot {
            path: path.to_path_buf(),
        },
    )
    .await;
    assert_eq!(response, Response::Ok, "루트 등록: {}", path.display());
}

/// `share`에 빈 폴더로 합류하고 `Ok`를 확인한다.
async fn join_root(daemon: &Daemon, share: ShareId, path: &Path) {
    let response = ask(
        daemon.socket(),
        Request::JoinRoot {
            share_id: share.as_bytes(),
            path: path.to_path_buf(),
        },
    )
    .await;
    assert_eq!(response, Response::Ok, "루트 합류: {}", path.display());
}

/// `rfsync roots`처럼 루트 목록을 받아, `path`에 등록된 루트의 share id를 찾는다.
async fn share_of(daemon: &Daemon, path: &Path) -> ShareId {
    let socket = daemon.socket();
    let expected = path.canonicalize().unwrap().to_string_lossy().to_string();
    spawn_blocking(move || {
        let mut found = None;
        let last = request_streaming(&socket, &Request::Roots, |response| {
            if let Response::Roots(roots) = response {
                found = roots
                    .iter()
                    .find(|root| root.path == expected)
                    .map(|root| root.share.parse::<ShareId>().unwrap());
            }
        })
        .unwrap();
        assert_eq!(last, Response::Ok);
        found.unwrap_or_else(|| panic!("등록된 루트가 아니다: {expected}"))
    })
    .await
    .unwrap()
}

/// a가 코드를 내고 b가 그 코드로 접속해 페어링한다.
async fn pair(a: &Daemon, b: &Daemon) {
    let (code_tx, mut code_rx) = mpsc::unbounded_channel();
    let socket = a.socket();
    let listening = spawn_blocking(move || {
        request_streaming(&socket, &Request::PairListen, |response| {
            if let Response::PairingCode(code) = response {
                let _ = code_tx.send(code.clone());
            }
        })
        .unwrap()
    });
    let code = timeout(WAIT, code_rx.recv()).await.unwrap().unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, a.port));
    assert_eq!(
        ask(b.socket(), Request::PairConnect { addr, code }).await,
        Response::Ok
    );
    assert_eq!(listening.await.unwrap(), Response::Ok);
}

fn read(root: &Path, name: &str) -> Option<Vec<u8>> {
    fs::read(root.join(name)).ok()
}

#[tokio::test]
async fn 페어링_전에_합류한_루트는_연결되면_동기화된다() -> Result<(), Box<dyn Error>> {
    let a = Daemon::new(&[("a.txt", b"from a")])?;
    let b = Daemon::new(&[])?;
    let (stop_a, a_stopped) = oneshot::channel::<()>();
    let (stop_b, b_stopped) = oneshot::channel::<()>();

    let scenario = async {
        wait_until("데몬 소켓", || {
            a.socket().exists() && b.socket().exists()
        })
        .await;

        // 루트 등록과 합류: 데몬이 이미 떠 있는 상태에서 이루어진다. b는 a의 share id로 빈 폴더를 등록한다.
        add_root(&a, &a.root).await;
        let share = share_of(&a, &a.root).await;
        join_root(&b, share, &b.root).await;

        pair(&a, &b).await;

        // 데몬을 다시 시작하지 않아도 b가 a에 연결해 파일을 받는다.
        wait_until("b가 a.txt를 받음", || {
            read(&b.root, "a.txt").as_deref() == Some(b"from a".as_slice())
        })
        .await;

        // 연결된 뒤 만든 파일도 건너간다.
        fs::write(b.root.join("b.txt"), b"from b")?;
        wait_until("a가 b.txt를 받음", || {
            read(&a.root, "b.txt").as_deref() == Some(b"from b".as_slice())
        })
        .await;

        let _ = stop_a.send(());
        let _ = stop_b.send(());
        Ok::<(), Box<dyn Error>>(())
    };

    let (a_result, b_result, scenario) = timeout(WAIT * 3, async {
        tokio::join!(
            run(&a.identity, a.port, &a.db_path, async {
                let _ = a_stopped.await;
            }),
            run(&b.identity, b.port, &b.db_path, async {
                let _ = b_stopped.await;
            }),
            scenario
        )
    })
    .await?;

    a_result?;
    b_result?;
    scenario?;
    // 정상 종료하면 소켓 파일이 남지 않는다.
    assert!(!a.socket().exists() && !b.socket().exists());
    Ok(())
}

#[tokio::test]
async fn 연결된_뒤에_합류한_루트도_상대의_목록을_받아_동기화된다() -> Result<(), Box<dyn Error>> {
    let a = Daemon::new(&[("first.txt", b"first")])?;
    let b = Daemon::new(&[])?;
    let (stop_a, a_stopped) = oneshot::channel::<()>();
    let (stop_b, b_stopped) = oneshot::channel::<()>();

    let scenario = async {
        wait_until("데몬 소켓", || {
            a.socket().exists() && b.socket().exists()
        })
        .await;

        // 첫 share로 연결이 맺어졌음을 확인한다. 파일이 건너오면 세션이 살아 있다.
        add_root(&a, &a.root).await;
        let first = share_of(&a, &a.root).await;
        join_root(&b, first, &b.root).await;
        pair(&a, &b).await;
        wait_until("b가 first.txt를 받음", || {
            read(&b.root, "first.txt").as_deref() == Some(b"first".as_slice())
        })
        .await;

        // 연결된 상태에서 a가 새 share를 만들고 b가 합류한다. 핸드셰이크가 다시 일어나지 않으므로
        // b는 IndexRequest로 a의 목록을 받아야 파일을 가져올 수 있다.
        let a_second = a.empty_dir("second")?;
        fs::write(a_second.join("second.txt"), b"second")?;
        add_root(&a, &a_second).await;
        let second = share_of(&a, &a_second).await;
        let b_second = b.empty_dir("second")?;
        join_root(&b, second, &b_second).await;

        wait_until("b가 second.txt를 받음", || {
            read(&b_second, "second.txt").as_deref() == Some(b"second".as_slice())
        })
        .await;

        // 합류 뒤 a의 변경도 b에 전달된다(a의 peers에 b가 들어갔다).
        fs::write(a_second.join("later.txt"), b"later")?;
        wait_until("b가 later.txt를 받음", || {
            read(&b_second, "later.txt").as_deref() == Some(b"later".as_slice())
        })
        .await;

        // b의 변경도 a에 전달된다(b의 peers에 a가 들어갔다).
        fs::write(b_second.join("from_b.txt"), b"from b")?;
        wait_until("a가 from_b.txt를 받음", || {
            read(&a_second, "from_b.txt").as_deref() == Some(b"from b".as_slice())
        })
        .await;

        let _ = stop_a.send(());
        let _ = stop_b.send(());
        Ok::<(), Box<dyn Error>>(())
    };

    let (a_result, b_result, scenario) = timeout(WAIT * 3, async {
        tokio::join!(
            run(&a.identity, a.port, &a.db_path, async {
                let _ = a_stopped.await;
            }),
            run(&b.identity, b.port, &b.db_path, async {
                let _ = b_stopped.await;
            }),
            scenario
        )
    })
    .await?;

    a_result?;
    b_result?;
    scenario?;
    Ok(())
}
