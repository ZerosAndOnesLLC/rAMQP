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

/// One connection both produces and consumes multi-MiB messages at once. The
/// client and the broker each used to flush a whole window of frames with
/// reads suspended, so once both had more to send than the socket buffers
/// hold, neither read again and the connection hung for good (and with it
/// the heartbeat). 8 MiB is inside the broker's default 16 MiB message cap.
#[tokio::test]
async fn large_sends_and_receives_on_one_connection_do_not_deadlock() {
    const COUNT: usize = 16;
    const LEN: usize = 8 * 1024 * 1024;
    let broker = harness::loopback().await;
    let conn = harness::connect(&broker.url()).await;
    let session = conn.begin_session().await.expect("session");
    let producer = session
        .create_producer("/queues/both-ways")
        .await
        .expect("producer");
    let mut consumer = session
        .create_consumer("/queues/both-ways")
        .await
        .expect("consumer");

    let consume = async {
        for i in 0..COUNT {
            let delivery = consumer.recv().await.expect("delivery");
            let message = delivery.message().expect("decodable message");
            match &message.body {
                Body::Data(sections) => {
                    let len: usize = sections.iter().map(|s| s.len()).sum();
                    assert_eq!(len, LEN);
                    assert!(sections.iter().all(|s| s.iter().all(|&b| b == i as u8)));
                }
                other => panic!("expected a data body, got {other:?}"),
            }
            consumer.accept(&delivery).await.expect("accept");
        }
    };
    let produce = async {
        for i in 0..COUNT {
            producer
                .send(Message::data(vec![i as u8; LEN]))
                .await
                .expect("send");
        }
    };
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(produce, consume);
    })
    .await
    .expect("producing and consuming on one connection must not deadlock");

    conn.close().await.expect("close");
}
