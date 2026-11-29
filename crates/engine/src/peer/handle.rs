use rfsync_network::{QuicConnection, QuicRecvStream, open_stream, peer_certificate};
use rfsync_protocol::{DeviceId, Entry, Message, ShareId, read_frame, write_frame};
use tokio::sync::mpsc::Sender;

use crate::error::EngineError;

/// 상대가 주기로 한 파일. `reader`에서 정확히 `size`바이트를 읽으면 파일 내용이 끝난다.
#[derive(Debug)]
pub struct FileDownload {
    /// 상대가 알려 준 크기. 목록의 값과 같은지는 받는 쪽이 확인한다.
    pub size: u64,
    /// 상대가 알려 준 내용의 해시. 받은 내용으로 다시 계산해서 비교해야 한다.
    pub hash: [u8; 32],
    pub reader: QuicRecvStream,
}

/// 제어 스트림에서 주고받는 메세지
#[derive(Debug)]
pub enum ControlMessage {
    /// 인덱스 변경 알림
    Update { share: ShareId, entries: Vec<Entry> },
    /// 인덱스 목록 요청
    Request { share: ShareId },
    /// 인덱스 목록 응답
    Response {
        share: ShareId,
        entries: Option<Vec<Entry>>,
    },
}

/// 상대와 맺은 연결을 가리키는 손잡이. 복제해서 다른 작업에 넘길 수 있다.
///
/// 파일을 받으려면 coordinator가 이 손잡이로 요청을 보낸다. 세션은 요청을 보내고 응답 헤더를 읽는
/// 데까지만 하고, 받은 내용을 어디에 저장할지는 정하지 않는다(내 폴더를 알지 못한다).
#[derive(Debug, Clone)]
pub struct PeerHandle {
    conn: QuicConnection,
    /// 세션의 제어 스트림 쓰기 작업으로 가는 통로. 보낼 항목을 여기에 넣으면 세션이 `IndexUpdate`로 보낸다.
    control_sender: Sender<ControlMessage>,
}

impl PeerHandle {
    pub(super) fn new(conn: QuicConnection, control_sender: Sender<ControlMessage>) -> Self {
        Self {
            conn,
            control_sender,
        }
    }

    /// 연결된 상대의 장치 ID. 상대의 인증서에서 계산하므로 상대가 나를 부르는 ID와 같다.
    /// 인증서를 알 수 없으면 `None`이다.
    pub fn device_id(&self) -> Option<DeviceId> {
        peer_certificate(&self.conn).map(|cert| DeviceId::from_cert(&cert))
    }

    /// 연결된 뒤에 바뀐 항목을 상대에게 알린다. 연결이 이미 끝났다면 에러다.
    pub async fn send_update(
        &self,
        share: ShareId,
        entries: Vec<Entry>,
    ) -> Result<(), EngineError> {
        self.control_sender
            .send(ControlMessage::Update { share, entries })
            .await
            .map_err(|_| EngineError::PeerDisconnected)
    }

    /// 상대에게 파일 목록을 요청한다
    pub async fn send_request(&self, share: ShareId) -> Result<(), EngineError> {
        self.control_sender
            .send(ControlMessage::Request { share })
            .await
            .map_err(|_| EngineError::PeerDisconnected)
    }

    /// 상대에게 파일 목록을 응답한다
    pub async fn send_response(
        &self,
        share: ShareId,
        entries: Option<Vec<Entry>>,
    ) -> Result<(), EngineError> {
        self.control_sender
            .send(ControlMessage::Response { share, entries })
            .await
            .map_err(|_| EngineError::PeerDisconnected)
    }

    /// 상대에게 파일 하나를 요청한다. `path`는 루트 기준 상대 경로(`Entry.path`)다.
    ///
    /// 요청마다 새 스트림을 열어, 다른 파일의 전송과 서로 기다리지 않는다.
    /// 상대에게 그 파일이 없으면 `Ok(None)`이다. 응답 헤더 뒤의 내용은 읽지 않고 `FileDownload`로 넘긴다.
    pub async fn request_file(
        &self,
        path: &str,
        share: ShareId,
    ) -> Result<Option<FileDownload>, EngineError> {
        let (mut send, mut recv) = open_stream(&self.conn).await?;
        write_frame(
            &mut send,
            &Message::FileRequest {
                share,
                path: path.to_owned(),
            },
        )
        .await?;
        // 보낼 것은 이 요청 하나뿐이다. 이미 닫혔다면 아래 읽기에서 에러로 드러난다.
        let _ = send.finish();

        match read_frame(&mut recv).await? {
            Message::FileFound { size, hash } => Ok(Some(FileDownload {
                size,
                hash,
                reader: recv,
            })),
            Message::FileNotFound => Ok(None),
            _ => Err(EngineError::UnexpectedMessage(
                "FileFound 또는 FileNotFound",
            )),
        }
    }
}

/// 테스트에서 쓰는, 실제 연결 위의 손잡이. 손잡이가 제어 스트림에 쓰려던 항목을 `control`로 받아 본다.
/// 연결을 유지하려면 이 값을 테스트가 끝날 때까지 쥐고 있어야 한다.
#[cfg(test)]
pub(crate) struct TestPeer {
    pub handle: PeerHandle,
    pub control: tokio::sync::mpsc::Receiver<ControlMessage>,
    _endpoints: (rfsync_network::Endpoint, rfsync_network::Endpoint),
    _accepted: QuicConnection,
}

#[cfg(test)]
impl TestPeer {
    /// 루프백으로 QUIC 연결을 하나 맺고 그 위에 손잡이를 만든다.
    pub(crate) async fn connect() -> Self {
        use std::net::{Ipv4Addr, SocketAddr};

        use rfsync_network::{
            accept_quic, bind_quic, client_config, connect_quic, generate_certificate,
            server_config,
        };

        use super::identity::SERVER_NAME;

        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let (server_cert, server_key) = generate_certificate(SERVER_NAME).unwrap();
        let (client_cert, client_key) = generate_certificate(SERVER_NAME).unwrap();
        let server = bind_quic(
            loopback,
            server_config(&server_cert, &server_key, &[&client_cert]).unwrap(),
        )
        .unwrap();
        let client = bind_quic(
            loopback,
            server_config(&client_cert, &client_key, &[&server_cert]).unwrap(),
        )
        .unwrap();
        let config = client_config(&client_cert, &client_key, &server_cert).unwrap();
        let (accepted, connected) = tokio::join!(
            accept_quic(&server),
            connect_quic(&client, server.local_addr().unwrap(), SERVER_NAME, config),
        );

        let (control_tx, control) = tokio::sync::mpsc::channel(8);
        Self {
            handle: PeerHandle::new(connected.unwrap(), control_tx),
            control,
            _endpoints: (server, client),
            _accepted: accepted.unwrap(),
        }
    }
}
