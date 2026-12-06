//! share 하나의 상태: 내 루트, 내 목록, 이 share로 연결된 상대들.

use std::path::Path;

use rfsync_protocol::{DeviceId, Entry};
use tracing::{info, warn};

use crate::{
    actions::{blocking, spawn_transfers},
    local::{LocalRoot, load_index, merge_versions},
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

    /// 내용이 같은 파일의 버전을 합쳐 DB에 저장하고 바뀌으면 true return
    /// 상대에게는 알리지 않는다. 내용이 그대로여서 상대가 알아야 할 변경이 아니고, 상대도 같은 비교로 스스로 합친다.
    pub(super) async fn merge_and_reload(&mut self, db_path: &Path, merge: Vec<Entry>) -> bool {
        if merge.is_empty() {
            return false;
        }

        let path = db_path.to_path_buf();
        let root_id = self.root.id;
        let _last_seq = self.last_seq;
        let result = blocking(move || {
            let merged = merge_versions(&path, root_id, &merge)?;
            let index = if merged > 0 {
                Some(load_index(&path, root_id, 0)?)
            } else {
                None
            };

            Ok((merged, index))
        })
        .await;

        match result {
            Ok((merged, Some((last_seq, new_index)))) => {
                info!("내용이 같은 파일 {merged}개의 버전을 합쳤습니다");
                self.index = new_index;
                self.last_seq = last_seq;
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
