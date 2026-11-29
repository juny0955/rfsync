use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use rfsync_protocol::{DeviceId, Entry, ShareId};
use tokio::sync::{
    mpsc::{Receiver, UnboundedReceiver, UnboundedSender},
    oneshot, watch,
};
use tracing::{info, warn};

use crate::{
    actions::{blocking, merge_versions, serve_file, spawn_transfers},
    local::{LocalRoot, all_roots, load_index, spawn_watcher},
    peer::{FileOffer, PeerEvent, PeerHandle},
    plan::{SyncPlan, changed_entries},
};

pub(super) struct RootState {
    pub root: LocalRoot,
    pub index: Vec<Entry>,
    pub peers: Vec<PeerHandle>,
}

impl RootState {
    pub fn new(root: LocalRoot, index: Vec<Entry>) -> Self {
        Self {
            root,
            index,
            peers: Vec::new(),
        }
    }

    /// 상대의 목록(또는 변경 목록)을 내 목록과 비교해, 받아 오기·지우기·충돌 해결 작업을 띄우고
    /// 내용이 같아 버전만 합치면 되는 항목은 바로 합친다.
    async fn on_peer_entries(
        &mut self,
        db_path: &Path,
        me: DeviceId,
        theirs: &[Entry],
        peer: PeerHandle,
    ) -> bool {
        let plan = SyncPlan::new(&self.index, theirs, me, peer.device_id());

        spawn_transfers(plan.transfers, peer, &self.root, db_path, me);
        self.merge_and_reload(db_path, plan.merge).await
    }

    /// 내용이 같은 파일의 버전을 합쳐 DB에 저장하고 바뀌으면 true return
    /// 상대에게는 알리지 않는다. 내용이 그대로여서 상대가 알아야 할 변경이 아니고, 상대도 같은 비교로 스스로 합친다.
    async fn merge_and_reload(&mut self, db_path: &Path, merge: Vec<Entry>) -> bool {
        if merge.is_empty() {
            return false;
        }

        let path = db_path.to_path_buf();
        let root_id = self.root.id;
        let result = blocking(move || {
            let merged = merge_versions(&path, root_id, &merge)?;
            let index = if merged > 0 {
                Some(load_index(&path, root_id)?)
            } else {
                None
            };

            Ok((merged, index))
        })
        .await;

        match result {
            Ok((merged, Some(new_index))) => {
                info!("내용이 같은 파일 {merged}개의 버전을 합쳤습니다");
                self.index = new_index;
                true
            }
            Ok((_, None)) => false,
            Err(e) => {
                warn!("파일 버전을 합치지 못했습니다: {e}");
                false
            }
        }
    }

    /// peer handle 추가
    /// 중복 되는 경우 기존 핸들과 새로운 핸들 교체
    pub fn add_peer(&mut self, peer: PeerHandle) {
        if let Some(device_id) = peer.device_id() {
            self.peers
                .retain(|exists| exists.device_id() != Some(device_id));
        }

        self.peers.push(peer);
    }
}

/// 세션 이벤트와 내 폴더의 변화를 받아 내 파일 목록을 상대와 맞추는 상태.
pub(super) struct Coordinator {
    pub me: DeviceId,
    pub roots: HashMap<ShareId, RootState>,
    pub db_path: PathBuf,
    /// 바뀐 내 파일 목록을 세션에 알린다.
    pub index_tx: watch::Sender<Arc<HashMap<ShareId, Vec<Entry>>>>,
    /// 감시를 새로 띄울 때 넘겨 줄 "내 폴더가 바뀌었다" 신호의 송신구.
    pub local_signal: UnboundedSender<ShareId>,
}

/// coordinator가 기다리는 신호들.
pub(super) struct Inbox {
    pub events: Receiver<PeerEvent>,
    pub local_changed: UnboundedReceiver<ShareId>,
    pub root_added: Receiver<()>,
}

impl Coordinator {
    pub(super) fn new(
        me: DeviceId,
        roots: HashMap<ShareId, RootState>,
        db_path: PathBuf,
        index_tx: watch::Sender<Arc<HashMap<ShareId, Vec<Entry>>>>,
        local_signal: UnboundedSender<ShareId>,
    ) -> Self {
        Self {
            me,
            roots,
            db_path,
            index_tx,
            local_signal,
        }
    }

    pub(super) async fn run(mut self, mut inbox: Inbox) {
        loop {
            tokio::select! {
                event = inbox.events.recv() => {
                    let Some(event) = event else { break };
                    match event {
                        PeerEvent::IndexReceived { share, index, peer } => self.on_index_received(share, index, peer).await,
                        PeerEvent::IndexUpdated { share, entries, peer } => self.on_index_updated(share, entries, peer).await,
                        PeerEvent::IndexRequested { share, peer } => self.on_index_requested(share, peer).await,
                        PeerEvent::FileRequested { share, path, reply } => self.on_file_requested(share, path, reply).await,
                    }
                }
                Some(share_id) = inbox.local_changed.recv() => {
                    // 신호 올때마다 DB Read
                    let changed = self.on_local_changed(share_id).await;

                    if changed {
                        self.publish_index();
                    }
                }
                Some(()) = inbox.root_added.recv() => {
                    let changed = self.on_root_added().await;

                    if changed {
                        self.publish_index();
                    }
                }
            }
        }
    }

    async fn on_index_received(&mut self, share_id: ShareId, index: Vec<Entry>, peer: PeerHandle) {
        let changed = if let Some(state) = self.roots.get_mut(&share_id) {
            state.add_peer(peer.clone());
            state
                .on_peer_entries(&self.db_path, self.me, &index, peer)
                .await
        } else {
            false
        };

        if changed {
            self.publish_index();
        }
    }

    async fn on_index_updated(&mut self, share_id: ShareId, entries: Vec<Entry>, peer: PeerHandle) {
        let changed = if let Some(state) = self.roots.get_mut(&share_id) {
            state
                .on_peer_entries(&self.db_path, self.me, &entries, peer)
                .await
        } else {
            false
        };

        if changed {
            self.publish_index();
        }
    }

    async fn on_index_requested(&mut self, share_id: ShareId, peer: PeerHandle) {
        if let Some(state) = self.roots.get_mut(&share_id) {
            if peer
                .send_response(share_id, Some(state.index.clone()))
                .await
                .is_ok()
            {
                state.add_peer(peer);
            }
        } else {
            let _ = peer.send_response(share_id, None).await;
        };
    }

    async fn on_file_requested(
        &self,
        share_id: ShareId,
        path: String,
        reply: oneshot::Sender<Option<FileOffer>>,
    ) {
        // 큰 파일의 해시 계산이 다른 이벤트 처리를 막지 않도록 요청마다 따로 처리한다.
        if let Some(state) = self.roots.get(&share_id) {
            let root_path = state.root.path.clone();

            tokio::spawn(async move {
                let offer = serve_file(root_path, path).await;
                // 요청한 세션이 이미 끝났으면 받는 쪽이 없다. 버려도 된다.
                let _ = reply.send(offer);
            });
        }
    }

    /// 데몬이 도는 중에 루트가 등록되었다.
    async fn on_root_added(&mut self) -> bool {
        let db_path = self.db_path.clone();
        let share_ids: HashSet<ShareId> = self.roots.keys().copied().collect();

        let result = blocking(move || {
            let local_roots = all_roots(&db_path)?;

            let mut new_roots = Vec::new();
            for local in local_roots {
                if !share_ids.contains(&local.share_id) {
                    let index = match load_index(&db_path, local.id) {
                        Ok(index) => index,
                        Err(e) => {
                            warn!("새로운 루트 추가 실패: {} {e}", local.id);
                            continue;
                        }
                    };

                    new_roots.push((local, index));
                }
            }

            Ok(new_roots)
        })
        .await;

        match result {
            Ok(new_roots) => {
                let mut added = false;
                for (new_root, new_index) in new_roots {
                    match spawn_watcher(
                        &self.db_path,
                        &new_root,
                        self.local_signal.clone(),
                        self.me,
                    ) {
                        Ok(()) => {
                            info!("새 루트를 감시합니다: {}", new_root.path.display());
                            self.roots
                                .insert(new_root.share_id, RootState::new(new_root, new_index));
                            added = true;
                        }
                        Err(e) => warn!("새 루트의 감시를 시작하지 못했습니다: {e}"),
                    }
                }

                added
            }
            Err(e) => {
                warn!("새 루트를 읽지 못했습니다: {e}");
                false
            }
        }
    }

    /// 내 폴더가 바뀌었다. DB에서 목록을 다시 읽어 직전 목록과 비교하고, 바뀐 항목을 연결된 상대 모두에게 보낸다.
    async fn on_local_changed(&mut self, share_id: ShareId) -> bool {
        let db_path: PathBuf = self.db_path.clone();

        let state = match self.roots.get_mut(&share_id) {
            Some(state) => state,
            None => return false,
        };

        let root_id = state.root.id;
        let new_index = match blocking(move || load_index(&db_path, root_id)).await {
            Ok(new_index) => new_index,
            Err(e) => {
                warn!("바뀐 파일 목록을 읽지 못했습니다: {e}");
                return false;
            }
        };

        let changed = changed_entries(&state.index, &new_index);
        state.index = new_index;
        if changed.is_empty() {
            return false;
        }
        info!("내 파일 {}개가 바뀌어 상대에게 알립니다", changed.len());

        // 보내지 못한 상대는 연결이 끝난 것이므로 목록에서 뺀다.
        let mut alive = Vec::with_capacity(state.peers.len());
        for peer in state.peers.drain(..) {
            if peer.send_update(share_id, changed.clone()).await.is_ok() {
                alive.push(peer);
            }
        }
        state.peers = alive;

        true
    }

    fn publish_index(&self) {
        self.index_tx
            .send_replace(Arc::new(indexes_by_share(&self.roots)));
    }
}

pub(super) fn indexes_by_share(
    roots: &HashMap<ShareId, RootState>,
) -> HashMap<ShareId, Vec<Entry>> {
    roots
        .iter()
        .map(|(share_id, state)| (*share_id, state.index.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::*;
    use crate::peer::{ControlMessage, FileOffer};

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
                HashMap::from([(share(), RootState::new(root, Vec::new()))])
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
            HashMap::from([(share(), RootState::new(root, index))]),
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
            ControlMessage::Response { share: s, entries: Some(entries) }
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
            ControlMessage::Response { entries: Some(entries), .. } if entries.is_empty()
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
            ControlMessage::Response { share: s, entries: None } if s == other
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
            Ok(ControlMessage::Update { .. })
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
}
