//! `local`과 `peer`를 잇는 coordinator: 세션 이벤트와 내 폴더의 변화를 한 곳에서 차례로 처리한다.
//! 무엇을 할지는 `plan`에 묻고, 실제 일은 `actions`에 맡긴다.

mod state;
#[cfg(test)]
mod tests;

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
    actions::{blocking, serve_file},
    error::EngineError,
    local::{IndexRead, LocalRoot, all_roots, load_index, spawn_watcher},
    peer::{FileOffer, PeerEvent, PeerHandle, SharedIndex},
    plan::changed_entries,
};

pub(crate) use self::state::RootState;

const LOCAL_CHANGED_BUF_LEN: usize = 1024;

/// 세션 이벤트와 내 폴더의 변화를 받아 내 파일 목록을 상대와 맞추는 상태.
pub(crate) struct Coordinator {
    pub me: DeviceId,
    pub roots: HashMap<ShareId, RootState>,
    pub db_path: PathBuf,
    /// 바뀐 내 파일 목록을 세션에 알린다.
    pub index_tx: watch::Sender<SharedIndex>,
    /// 감시를 새로 띄울 때 넘겨 줄 "내 폴더가 바뀌었다" 신호의 송신구.
    pub local_signal: UnboundedSender<ShareId>,
}

/// coordinator가 기다리는 신호들.
pub(crate) struct Inbox {
    pub events: Receiver<PeerEvent>,
    pub local_changed: UnboundedReceiver<ShareId>,
    pub root_added: Receiver<()>,
}

impl Coordinator {
    pub(crate) fn new(
        me: DeviceId,
        roots: HashMap<ShareId, RootState>,
        db_path: PathBuf,
        index_tx: watch::Sender<SharedIndex>,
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

    pub(crate) async fn run(mut self, mut inbox: Inbox) {
        let mut local_changed_buf = Vec::with_capacity(LOCAL_CHANGED_BUF_LEN);

        loop {
            let changed = tokio::select! {
                event = inbox.events.recv() => {
                    let Some(event) = event else { break };
                    match event {
                        PeerEvent::IndexReceived { share, index, peer } => self.on_index_received(share, index, peer).await,
                        PeerEvent::IndexUpdated { share, entries, peer } => self.on_index_updated(share, entries, peer).await,
                        PeerEvent::IndexRequested { share, peer } => {
                            self.on_index_requested(share, peer).await;
                            false
                        },
                        PeerEvent::FileRequested { share, path, reply } => {
                            self.on_file_requested(share, path, reply);
                            false
                        },
                    }
                }
                1.. = inbox.local_changed.recv_many(&mut local_changed_buf, LOCAL_CHANGED_BUF_LEN) => {
                    let share_set = local_changed_buf.drain(..).collect::<HashSet<_>>();

                    let mut changed = false;
                    for share in share_set {
                        changed |= self.on_local_changed(share).await
                    }

                    changed
                }
                Some(()) = inbox.root_added.recv() => self.on_root_added().await
            };

            if changed {
                self.publish_index();
            }
        }
    }

    async fn on_index_received(
        &mut self,
        share_id: ShareId,
        index: Vec<Entry>,
        peer: PeerHandle,
    ) -> bool {
        let Some(state) = self.roots.get_mut(&share_id) else {
            return false;
        };

        state.add_peer(peer.clone());
        state
            .on_peer_entries(&self.db_path, self.me, &index, peer)
            .await
    }

    async fn on_index_updated(
        &mut self,
        share_id: ShareId,
        entries: Vec<Entry>,
        peer: PeerHandle,
    ) -> bool {
        let Some(state) = self.roots.get_mut(&share_id) else {
            return false;
        };

        state
            .on_peer_entries(&self.db_path, self.me, &entries, peer)
            .await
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

    fn on_file_requested(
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

        let known: HashSet<ShareId> = self.roots.keys().copied().collect();
        let new_roots = match blocking(move || load_new_roots(&db_path, &known)).await {
            Ok(new_roots) => new_roots,
            Err(e) => {
                warn!("새 루트를 읽지 못했습니다: {e}");
                return false;
            }
        };

        let mut added = false;
        for (root, index) in new_roots {
            added |= self.start_root(root, index);
        }

        added
    }

    /// 새 루트의 watcher를 띄우고 등록한다
    fn start_root(&mut self, root: LocalRoot, index: IndexRead) -> bool {
        match spawn_watcher(&self.db_path, &root, self.local_signal.clone(), self.me) {
            Ok(()) => {
                info!("새로운 루트를 감시합니다: {}", root.path.display());
                self.roots.insert(
                    root.share_id,
                    RootState::new(root, index.entries, index.last_seq),
                );
                true
            }
            Err(e) => {
                warn!("새로운 루트의 감시를 시작하지 못하였습니다: {e}");
                false
            }
        }
    }

    /// 내 폴더가 바뀌었다. DB에서 목록을 다시 읽어 직전 목록과 비교하고, 바뀐 항목을 연결된 상대 모두에게 보낸다.
    async fn on_local_changed(&mut self, share_id: ShareId) -> bool {
        let state = match self.roots.get_mut(&share_id) {
            Some(state) => state,
            None => return false,
        };

        let db_path = self.db_path.clone();
        let root_id = state.root.id;
        let _last_seq = state.last_seq;
        let index = match blocking(move || load_index(&db_path, root_id, 0)).await {
            Ok(new) => new,
            Err(e) => {
                warn!("바뀐 파일 목록을 읽지 못했습니다: {e}");
                return false;
            }
        };
        state.last_seq = index.last_seq;

        let changed = changed_entries(&state.index, &index.entries);
        state.index = index.entries;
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

pub(crate) fn indexes_by_share(
    roots: &HashMap<ShareId, RootState>,
) -> HashMap<ShareId, Vec<Entry>> {
    roots
        .iter()
        .map(|(share_id, state)| (*share_id, state.index.clone()))
        .collect()
}

/// 등록된 루트중 새로운 루트를 반환한다
fn load_new_roots(
    db_path: &Path,
    known: &HashSet<ShareId>,
) -> Result<Vec<(LocalRoot, IndexRead)>, EngineError> {
    let local_roots = all_roots(db_path)?;

    let mut new_roots = Vec::new();
    for local in local_roots {
        if known.contains(&local.share_id) {
            continue;
        }

        let index = match load_index(db_path, local.id, 0) {
            Ok(new) => new,
            Err(e) => {
                warn!("새로운 루트 추가 실패: {} {e}", local.id);
                continue;
            }
        };

        new_roots.push((local, index));
    }

    Ok(new_roots)
}
