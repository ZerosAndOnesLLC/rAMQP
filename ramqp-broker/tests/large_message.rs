//! Issue #57: a message that needs more transfer frames than the peer's whole
//! session incoming-window must stream across window replenishments instead
//! of never starting. Both directions run through the same `ramqp-core`
//! sender: client producer → broker, and broker dispatch → client consumer.

mod harness;

use std::time::Duration;

use ramqp::types::messaging::Body;
use ramqp::{Config, ConnectionBuilder, Message};
use ramqp_broker::{Broker, BrokerConfig};

/// Small frames and tiny windows on both sides: a 2 MiB body is ~512 frames
/// against a 4-frame window, i.e. about 128 window replenishments per hop.
const FRAME: u32 = 4096;
const WINDOW: u32 = 4;
const BODY_LEN: usize = 2 * 1024 * 1024;

#[tokio::test]
async fn message_larger_than_the_session_window_round_trips() {
    let mut broker_config = BrokerConfig::default();
    broker_config.session.incoming_window = WINDOW;
    let broker = harness::loopback_with(Broker::new(broker_config)).await;

    let mut client_config = Config::default();
    client_config.connection.max_frame_size = FRAME;
    client_config.session.incoming_window = WINDOW;
    let conn = ConnectionBuilder::new(broker.url())
        .config(client_config)
        .connect()
        .await
        .expect("connect");
    let session = conn.begin_session().await.expect("session");

    let body: Vec<u8> = (0..BODY_LEN).map(|i| (i % 251) as u8).collect();
    let producer = session
        .create_producer("/queues/large")
        .await
        .expect("producer");
    tokio::time::timeout(
        Duration::from_secs(30),
        producer.send(Message::data(body.clone())),
    )
    .await
    .expect("send must not stall on the broker's 4-frame window")
    .expect("broker accepts the message");

    let mut consumer = session
        .create_consumer("/queues/large")
        .await
        .expect("consumer");
    let delivery = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
        .await
        .expect("dispatch must not stall on the client's 4-frame window")
        .expect("delivery");
    let message = delivery.message().expect("decodable message");
    match &message.body {
        Body::Data(sections) => {
            let received: Vec<u8> = sections.iter().flat_map(|s| s.iter().copied()).collect();
            assert_eq!(received.len(), BODY_LEN);
            assert!(received == body, "body arrives byte-for-byte");
        }
        other => panic!("expected a data body, got {other:?}"),
    }
    consumer.accept(&delivery).await.expect("accept");

    conn.close().await.expect("close");
}
