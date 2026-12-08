use rfsync_protocol::Message;
use tokio::sync::mpsc;

use super::*;
use crate::{
    local::{IndexRead, LocalRoot},
    peer::FileOffer,
};

/// 테스트에서 등록하는 루트의 share.
fn share() -> ShareId {
    ShareId::from_bytes([1; 16])
}

/// `root`가 있으면 `share()`의 루트로 등록한 coordinator를 띄우고, `requested`의 파일 하나를 요청해 답을 받아 온다.
async fn request(root: Option<PathBuf>, requested: ShareId, path: &str) -> Option<FileOffer> {
    let (events, receiver) = mpsc::channel(8);
    let (local_signal, local_changed) = mpsc::unbounded_channel();
    let (_root_added, root_added) = mpsc::channel(1);
    let (index_tx, _index_rx) = watch::channel(Arc::new(HashMap::new()));
    let roots = root
        .map(|path| {
            let root = LocalRoot {
                id: 1,
                path,
                share_id: share(),
            };
            HashMap::from([(share(), RootState::new(root, Vec::new(), 0))])
        })
        .unwrap_or_default();
    let coordinator = Coordinator::new(
        DeviceId::from_cert(b"test"),
        roots,
        PathBuf::new(),
        index_tx,
        local_signal,
    );
    tokio::spawn(coordinator.run(Inbox {
        events: receiver,
        local_changed,
        root_added,
    }));

    let (reply, answer) = tokio::sync::oneshot::channel();
    events
        .send(PeerEvent::FileRequested {
            share: requested,
            path: path.to_owned(),
            reply,
        })
        .await
        .unwrap();
    // 모르는 share면 coordinator는 답하지 않고 `reply`를 버린다. 세션처럼 없는 파일로 본다.
    answer.await.ok().flatten()
}

#[tokio::test]
async fn 요청한_파일의_크기와_해시와_내용을_돌려준다() {
    use tokio::io::AsyncReadExt;

    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("sub")).unwrap();
    std::fs::write(root.path().join("sub/a.txt"), "hello").unwrap();

    let mut offer = request(Some(root.path().to_owned()), share(), "sub/a.txt")
        .await
        .unwrap();

    assert_eq!(offer.size, 5);
    assert_eq!(offer.hash, *blake3::hash(b"hello").as_bytes());
    let mut content = String::new();
    offer.file.read_to_string(&mut content).await.unwrap();
    assert_eq!(content, "hello");
}

#[tokio::test]
async fn 없는_파일과_규칙을_어긴_경로는_none으로_답한다() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("a.txt"), "x").unwrap();
    let root = Some(root.path().to_owned());

    assert!(
        request(root.clone(), share(), "missing.txt")
            .await
            .is_none()
    );
    assert!(request(root.clone(), share(), "../a.txt").await.is_none());
    assert!(request(root, share(), "/etc/passwd").await.is_none());
}

#[tokio::test]
async fn 루트가_없으면_none으로_답한다() {
    assert!(request(None, share(), "a.txt").await.is_none());
}

#[tokio::test]
async fn 모르는_share의_요청은_파일이_있어도_none으로_답한다() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("a.txt"), "x").unwrap();

    let other = ShareId::from_bytes([2; 16]);

    assert!(
        request(Some(root.path().to_owned()), other, "a.txt")
            .await
            .is_none()
    );
}

/// `share()`의 루트를 `index` 목록으로 가진, 띄우지 않은 coordinator.
fn coordinator_with(index: Vec<Entry>) -> Coordinator {
    let (local_signal, _) = mpsc::unbounded_channel();
    let (index_tx, _) = watch::channel(Arc::new(HashMap::new()));
    let root = LocalRoot {
        id: 1,
        path: PathBuf::new(),
        share_id: share(),
    };
    Coordinator::new(
        DeviceId::from_cert(b"test"),
        HashMap::from([(share(), RootState::new(root, index, 0))]),
        PathBuf::new(),
        index_tx,
        local_signal,
    )
}

fn entry(path: &str) -> Entry {
    Entry {
        path: path.to_owned(),
        size: 1,
        hash: [9; 32],
        modified_secs: 1,
        modified_nanos: 0,
        deleted: false,
        version: rfsync_protocol::VersionVector::default(),
    }
}

#[tokio::test]
async fn 아는_share의_목록_요청에는_목록을_보내고_요청한_상대를_peers에_넣는다() {
    let mut coordinator = coordinator_with(vec![entry("a.txt")]);
    let mut peer = crate::peer::TestPeer::connect().await;

    coordinator
        .on_index_requested(share(), peer.handle.clone())
        .await;

    let sent = peer.control.try_recv().unwrap();
    assert!(matches!(
        sent,
        Message::IndexResponse { share: s, entries: Some(entries) }
            if s == share() && entries == vec![entry("a.txt")]
    ));
    assert_eq!(coordinator.roots[&share()].peers.len(), 1);
}

#[tokio::test]
async fn 비어_있는_share의_목록_요청에는_빈_목록을_보낸다() {
    let mut coordinator = coordinator_with(Vec::new());
    let mut peer = crate::peer::TestPeer::connect().await;

    coordinator
        .on_index_requested(share(), peer.handle.clone())
        .await;

    // 모르는 share(`None`)와 구분되어야 요청한 쪽이 이 상대를 peers에 넣는다.
    let sent = peer.control.try_recv().unwrap();
    assert!(matches!(
        sent,
        Message::IndexResponse { entries: Some(entries), .. } if entries.is_empty()
    ));
    assert_eq!(coordinator.roots[&share()].peers.len(), 1);
}

#[tokio::test]
async fn 모르는_share의_목록_요청에는_none으로_답하고_peers는_그대로다() {
    let mut coordinator = coordinator_with(vec![entry("a.txt")]);
    let mut peer = crate::peer::TestPeer::connect().await;
    let other = ShareId::from_bytes([2; 16]);

    coordinator
        .on_index_requested(other, peer.handle.clone())
        .await;

    let sent = peer.control.try_recv().unwrap();
    assert!(matches!(
        sent,
        Message::IndexResponse { share: s, entries: None } if s == other
    ));
    assert!(coordinator.roots[&share()].peers.is_empty());
}

#[tokio::test]
async fn 응답을_보내지_못한_상대는_peers에_넣지_않는다() {
    let mut coordinator = coordinator_with(vec![entry("a.txt")]);
    let peer = crate::peer::TestPeer::connect().await;
    let handle = peer.handle.clone();
    // 제어 스트림 쓰기 쪽이 사라진 상태: 연결이 끝난 세션과 같다.
    drop(peer);

    coordinator.on_index_requested(share(), handle).await;

    assert!(coordinator.roots[&share()].peers.is_empty());
}

#[tokio::test]
async fn 같은_장치가_다시_등록되면_새_손잡이로_바꾼다() {
    let mut coordinator = coordinator_with(Vec::new());
    let (cert, key) = rfsync_network::generate_certificate("rfsync").unwrap();
    let mut old = crate::peer::TestPeer::connect_as(&cert, &key).await;
    let mut new = crate::peer::TestPeer::connect_as(&cert, &key).await;
    let state = coordinator.roots.get_mut(&share()).unwrap();

    state.add_peer(old.handle.clone());
    state.add_peer(new.handle.clone());

    // 같은 장치는 하나만 남고, 알림은 나중에 등록한 연결로 간다.
    assert_eq!(state.peers.len(), 1);
    state.peers[0]
        .send_update(share(), vec![entry("a.txt")])
        .await
        .unwrap();
    assert!(matches!(
        new.control.try_recv(),
        Ok(Message::IndexUpdate { .. })
    ));
    assert!(old.control.try_recv().is_err());
}

#[tokio::test]
async fn 다른_장치는_각각_등록한다() {
    let mut coordinator = coordinator_with(Vec::new());
    let first = crate::peer::TestPeer::connect().await;
    let second = crate::peer::TestPeer::connect().await;
    let state = coordinator.roots.get_mut(&share()).unwrap();

    state.add_peer(first.handle.clone());
    state.add_peer(second.handle.clone());

    assert_eq!(state.peers.len(), 2);
}

#[tokio::test]
async fn 이미_등록된_상대가_목록을_다시_요청해도_peers는_하나다() {
    let mut coordinator = coordinator_with(vec![entry("a.txt")]);
    let mut peer = crate::peer::TestPeer::connect().await;

    coordinator
        .on_index_requested(share(), peer.handle.clone())
        .await;
    coordinator
        .on_index_requested(share(), peer.handle.clone())
        .await;

    assert_eq!(coordinator.roots[&share()].peers.len(), 1);
    // 응답은 요청마다 보낸다.
    assert!(peer.control.try_recv().is_ok());
    assert!(peer.control.try_recv().is_ok());
}

/// 상대가 받은 다음 제어 메시지가 `share`의 `IndexUpdate`이고, 그 항목 경로가 `paths`인지 확인한다.
async fn expect_update(peer: &mut crate::peer::TestPeer, share: ShareId, paths: &[&str]) {
    let message = tokio::time::timeout(std::time::Duration::from_secs(5), peer.control.recv())
        .await
        .expect("변경 알림을 기다리다 시간이 지났다")
        .unwrap();
    let Message::IndexUpdate {
        share: sent,
        entries,
    } = message
    else {
        panic!("IndexUpdate가 와야 한다: {message:?}");
    };
    assert_eq!(sent, share);
    let sent_paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(sent_paths, paths);
}

#[tokio::test]
async fn 쌓인_신호를_합쳐도_다른_share의_변경을_빠뜨리지_않고_한_번씩만_알린다() {
    // 루트 두 개(share A, B)를 같은 DB에 등록한다. DB는 두 루트 밖에 둔다.
    let dir = tempfile::tempdir().unwrap();
    let (root_a, root_b) = (dir.path().join("a"), dir.path().join("b"));
    std::fs::create_dir_all(&root_a).unwrap();
    std::fs::create_dir_all(&root_b).unwrap();
    std::fs::write(root_a.join("a.txt"), "a").unwrap();
    std::fs::write(root_b.join("b.txt"), "b").unwrap();
    let db = dir.path().join("test.db");
    let me = DeviceId::from_cert(b"test");
    crate::register_root(&root_a, &db, me).unwrap();
    crate::register_root(&root_b, &db, me).unwrap();

    // coordinator가 아는 목록은 비워 둔다. DB에는 파일이 있으므로 다시 읽으면 바뀐 것으로 본다.
    let mut peer_a = crate::peer::TestPeer::connect().await;
    let mut peer_b = crate::peer::TestPeer::connect().await;
    let mut roots = HashMap::new();
    let (mut share_a, mut share_b) = (None, None);
    for root in crate::local::all_roots(&db).unwrap() {
        let (peer, slot) = if root.path == root_a.canonicalize().unwrap() {
            (&peer_a, &mut share_a)
        } else {
            (&peer_b, &mut share_b)
        };
        *slot = Some(root.share_id);
        let mut state = RootState::new(root.clone(), Vec::new(), 0);
        state.add_peer(peer.handle.clone());
        roots.insert(root.share_id, state);
    }
    let (share_a, share_b) = (share_a.unwrap(), share_b.unwrap());

    // 띄우기 전에 신호를 쌓아 둔다: A가 여러 번, 그 사이에 B가 한 번.
    let (local_signal, local_changed) = mpsc::unbounded_channel();
    for share in [share_a, share_a, share_b, share_a] {
        local_signal.send(share).unwrap();
    }
    // 이벤트 송신구를 쥐고 있어야 coordinator가 끝나지 않는다.
    let (_events, events) = mpsc::channel(8);
    let (_root_added, root_added) = mpsc::channel(1);
    let (index_tx, _index_rx) = watch::channel(Arc::new(HashMap::new()));
    let coordinator = Coordinator::new(me, roots, db, index_tx, local_signal);
    tokio::spawn(coordinator.run(Inbox {
        events,
        local_changed,
        root_added,
    }));

    expect_update(&mut peer_a, share_a, &["a.txt"]).await;
    expect_update(&mut peer_b, share_b, &["b.txt"]).await;

    // 같은 변경을 두 번 알리지 않는다.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(peer_a.control.try_recv().is_err());
    assert!(peer_b.control.try_recv().is_err());
}

/// `share()`의 루트를 `index` 목록과 `last_seq` 책갈피로 가진 상태.
fn root_state(index: Vec<Entry>, last_seq: i64) -> RootState {
    let root = LocalRoot {
        id: 1,
        path: PathBuf::new(),
        share_id: share(),
    };
    RootState::new(root, index, last_seq)
}

fn paths(entries: &[Entry]) -> Vec<&str> {
    entries.iter().map(|entry| entry.path.as_str()).collect()
}

#[test]
fn 내용이_바뀐_파일은_그_자리만_바꾸고_보낼_목록에_넣는다() {
    let mut state = root_state(vec![entry("a.txt"), entry("b.txt"), entry("c.txt")], 3);
    let mut changed = entry("b.txt");
    changed.hash = [1; 32];

    let send = state.apply_changes(IndexRead {
        entries: vec![changed.clone()],
        last_seq: 7,
    });

    assert_eq!(send, [changed.clone()]);
    assert_eq!(state.index, [entry("a.txt"), changed, entry("c.txt")]);
    assert_eq!(state.last_seq, 7);
}

#[test]
fn 삭제_표시가_바뀐_파일도_보낼_목록에_넣는다() {
    let mut state = root_state(vec![entry("a.txt")], 1);
    let mut gone = entry("a.txt");
    gone.deleted = true;

    let send = state.apply_changes(IndexRead {
        entries: vec![gone.clone()],
        last_seq: 2,
    });

    assert_eq!(send, [gone.clone()]);
    assert_eq!(state.index, [gone]);
}

#[test]
fn 새_파일은_경로순_자리에_넣고_보낼_목록에_넣는다() {
    let mut state = root_state(vec![entry("a.txt"), entry("c.txt")], 2);

    let send = state.apply_changes(IndexRead {
        entries: vec![entry("b.txt"), entry("d.txt")],
        last_seq: 4,
    });

    assert_eq!(paths(&send), ["b.txt", "d.txt"]);
    assert_eq!(paths(&state.index), ["a.txt", "b.txt", "c.txt", "d.txt"]);
}

#[test]
fn 버전만_바뀐_파일은_목록에만_반영하고_보내지_않는다() {
    let mut state = root_state(vec![entry("a.txt")], 1);
    let mut merged = entry("a.txt");
    merged.version.bump(DeviceId::from_cert(b"other"));

    let send = state.apply_changes(IndexRead {
        entries: vec![merged.clone()],
        last_seq: 2,
    });

    assert!(send.is_empty());
    assert_eq!(state.index, [merged]);
}

#[test]
fn 바뀐_것이_없으면_목록은_그대로이고_책갈피는_뒤로_가지_않는다() {
    let mut state = root_state(vec![entry("a.txt")], 5);

    let send = state.apply_changes(IndexRead {
        entries: Vec::new(),
        last_seq: 5,
    });
    assert!(send.is_empty());
    assert_eq!(state.index, [entry("a.txt")]);

    state.apply_changes(IndexRead {
        entries: Vec::new(),
        last_seq: 3,
    });
    assert_eq!(state.last_seq, 5);
}
