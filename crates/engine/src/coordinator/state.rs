//! share 하나의 상태: 내 루트, 내 목록, 이 share로 연결된 상대들.

use std::path::Path;

use rfsync_protocol::{DeviceId, Entry};
use tracing::{info, warn};

use crate::{
    actions::{blocking, spawn_transfers},
    local::{IndexRead, LocalRoot, load_index, merge_versions},
    peer::PeerHandle,
    plan::SyncPlan,
};

pub(crate) struct RootState {
    pub root: LocalRoot,
    pub index: Vec<Entry>,
    pub peers: Vec<PeerHandle>,
    pub last_seq: i64,
}

impl RootState {
    pub fn new(root: LocalRoot, index: Vec<Entry>, last_seq: i64) -> Self {
        Self {
            root,
            index,
            last_seq,
            peers: Vec::new(),
        }
    }

    /// 상대의 목록(또는 변경 목록)을 내 목록과 비교해, 받아 오기·지우기·충돌 해결 작업을 띄우고
    /// 내용이 같아 버전만 합치면 되는 항목은 바로 합친다.
    pub(super) async fn on_peer_entries(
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

    /// 내용이 같은 파일의 버전을 합쳐 DB에 저장하고 바뀌면 true return
    pub(super) async fn merge_and_reload(&mut self, db_path: &Path, merge: Vec<Entry>) -> bool {
        if merge.is_empty() {
            return false;
        }

        let path = db_path.to_path_buf();
        let root_id = self.root.id;
        let last_seq = self.last_seq;
        let result = blocking(move || {
            let merged = merge_versions(&path, root_id, &merge)?;
            let index = if merged > 0 {
                Some(load_index(&path, root_id, last_seq)?)
            } else {
                None
            };

            Ok((merged, index))
        })
        .await;

        match result {
            Ok((merged, Some(index))) => {
                info!("내용이 같은 파일 {merged}개의 버전을 합쳤습니다");
                let changes = self.apply_changes(index);
                self.send_changes_peers(changes).await;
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

    /// 현재 index 목록을 교체하고
    /// hash와 deleted 상태를 비교하여 변경된 목록 반환
    pub(super) fn apply_changes(&mut self, read: IndexRead) -> Vec<Entry> {
        if self.last_seq < read.last_seq {
            self.last_seq = read.last_seq;
        }

        let mut changes = Vec::new();
        for read_entry in read.entries {
            match self
                .index
                .binary_search_by_key(&read_entry.path.as_str(), |entry| entry.path.as_str())
            {
                Ok(idx) => {
                    let entry = &self.index[idx];
                    if (entry.hash != read_entry.hash) || (entry.deleted != read_entry.deleted) {
                        changes.push(read_entry.clone());
                    }
                    self.index[idx] = read_entry;
                }
                Err(idx) => {
                    self.index.insert(idx, read_entry.to_owned());
                    changes.push(read_entry);
                }
            }
        }

        changes
    }

    /// 변경 목록을 전체 상대에게 전송
    /// 보내지 못한 상대는 연결이 끝난 것이므로 목록에서 뺀다
    pub(super) async fn send_changes_peers(&mut self, changes: Vec<Entry>) {
        if changes.is_empty() {
            return;
        }
        info!("내 파일 {}개가 바뀌어 상대에게 알립니다", changes.len());

        let mut alive = Vec::with_capacity(self.peers.len());
        for peer in self.peers.drain(..) {
            if peer
                .send_update(self.root.share_id, changes.clone())
                .await
                .is_ok()
            {
                alive.push(peer);
            }
        }
        self.peers = alive;
    }
}
