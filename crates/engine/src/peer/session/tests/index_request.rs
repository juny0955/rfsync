use super::*;

/// 상대가 제어 스트림으로 프레임 하나를 보내고, 데몬 세션이 올린 다음 이벤트를 받는다.
async fn next_event(received: &mut mpsc::Receiver<PeerEvent>) -> Result<PeerEvent, Box<dyn Error>> {
    Ok(timeout(TIMEOUT, received.recv())
        .await?
        .ok_or("이벤트 통로가 닫혔다")?)
}

#[tokio::test]
async fn 피어의_목록_요청을_이벤트로_전달한다() -> Result<(), Box<dyn Error>> {
    let fixture = Fixture::new()?;
    fixture.pair_peer()?;
    let (events, mut received) = mpsc::channel(8);

    fixture
        .with_daemon_events(events, || async {
            let mut peer = handshake_with_daemon(&fixture, &mut received).await?;

            write_frame(
                &mut peer.control.0,
                &Message::IndexRequest { share: share() },
            )
            .await?;

            let PeerEvent::IndexRequested {
                share: requested, ..
            } = next_event(&mut received).await?
            else {
                return Err("IndexRequested가 아니다".into());
            };
            assert_eq!(requested, share());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn 피어의_목록_응답은_index_received로_전달한다() -> Result<(), Box<dyn Error>> {
    let fixture = Fixture::new()?;
    fixture.pair_peer()?;
    let (events, mut received) = mpsc::channel(8);

    fixture
        .with_daemon_events(events, || async {
            let mut peer = handshake_with_daemon(&fixture, &mut received).await?;

            let response = Message::IndexResponse {
                share: share(),
                entries: Some(vec![entry("a.txt")]),
            };
            write_frame(&mut peer.control.0, &response).await?;

            // 핸드셰이크 목록과 같은 이벤트라야 coordinator가 이 상대를 peers에 넣는다.
            let PeerEvent::IndexReceived {
                share: got, index, ..
            } = next_event(&mut received).await?
            else {
                return Err("IndexReceived가 아니다".into());
            };
            assert_eq!(got, share());
            assert_eq!(index, vec![entry("a.txt")]);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn share가_없다는_응답은_전달하지_않고_제어_스트림을_계속_읽는다()
-> Result<(), Box<dyn Error>> {
    let fixture = Fixture::new()?;
    fixture.pair_peer()?;
    let (events, mut received) = mpsc::channel(8);

    fixture
        .with_daemon_events(events, || async {
            let mut peer = handshake_with_daemon(&fixture, &mut received).await?;

            let unknown = Message::IndexResponse {
                share: share(),
                entries: None,
            };
            write_frame(&mut peer.control.0, &unknown).await?;
            let update = Message::IndexUpdate {
                share: share(),
                entries: vec![entry("after.txt")],
            };
            write_frame(&mut peer.control.0, &update).await?;

            // `None` 응답은 건너뛰고, 뒤따른 변경은 그대로 전달된다.
            let PeerEvent::IndexUpdated { entries, .. } = next_event(&mut received).await? else {
                return Err("IndexUpdated가 아니다".into());
            };
            assert_eq!(entries, vec![entry("after.txt")]);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn 핸들로_목록_요청과_응답을_피어에게_보낸다() -> Result<(), Box<dyn Error>> {
    let fixture = Fixture::new()?;
    fixture.pair_peer()?;
    let (events, mut received) = mpsc::channel(8);

    fixture
        .with_daemon_events(events, || async {
            let mut peer = handshake_with_daemon(&fixture, &mut received).await?;

            peer.handle.send_request(share()).await?;
            peer.handle
                .send_response(share(), Some(vec![entry("a.txt")]))
                .await?;
            peer.handle.send_response(share(), None).await?;

            let recv = &mut peer.control.1;
            assert_eq!(
                timeout(TIMEOUT, read_frame(recv)).await??,
                Message::IndexRequest { share: share() }
            );
            assert_eq!(
                timeout(TIMEOUT, read_frame(recv)).await??,
                Message::IndexResponse {
                    share: share(),
                    entries: Some(vec![entry("a.txt")])
                }
            );
            assert_eq!(
                timeout(TIMEOUT, read_frame(recv)).await??,
                Message::IndexResponse {
                    share: share(),
                    entries: None
                }
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn 연결_뒤_새로_생긴_share만_상대에게_목록을_요청한다() -> Result<(), Box<dyn Error>> {
    let fixture = Fixture::new()?;
    fixture.pair_peer()?;
    let (events, mut received) = mpsc::channel(8);
    // 핸드셰이크 때 데몬은 `share()`를 이미 가지고 있다.
    let (index_tx, index_rx) = watch::channel(Arc::new(HashMap::from([(share(), Vec::new())])));
    let other = ShareId::from_bytes([8; 16]);

    fixture
        .with_daemon_index(events, index_rx, || async {
            let mut peer = handshake_with_daemon(&fixture, &mut received).await?;

            // 이미 보낸 share의 목록만 바뀌면 요청하지 않는다.
            index_tx.send_replace(Arc::new(HashMap::from([(share(), vec![entry("a.txt")])])));
            // 새 share가 생기면 그 share만 요청한다.
            index_tx.send_replace(Arc::new(HashMap::from([
                (share(), vec![entry("a.txt")]),
                (other, Vec::new()),
            ])));

            let first = timeout(TIMEOUT, read_frame(&mut peer.control.1)).await??;
            assert_eq!(first, Message::IndexRequest { share: other });

            // 같은 share는 다시 요청하지 않는다: 이후 바뀌어도 다음 프레임은 새 share의 요청뿐이다.
            let third = ShareId::from_bytes([9; 16]);
            index_tx.send_replace(Arc::new(HashMap::from([
                (share(), vec![entry("a.txt")]),
                (other, vec![entry("b.txt")]),
                (third, Vec::new()),
            ])));
            let second = timeout(TIMEOUT, read_frame(&mut peer.control.1)).await??;
            assert_eq!(second, Message::IndexRequest { share: third });
            Ok(())
        })
        .await
}
