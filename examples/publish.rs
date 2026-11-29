//! Publishes test messages to the default exchange, either a raw body with no
//! properties (to exercise malformed-message handling) or a body with the
//! same properties Spring's Jackson2JsonMessageConverter sets.
//!
//! cargo run --example publish -- <amqp-url> <queue> <count> <body> [--java-props]

use lapin::options::BasicPublishOptions;
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use lapin::{BasicProperties, Connection, ConnectionProperties};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [uri, queue, count, body, rest @ ..] = args.as_slice() else {
        anyhow::bail!("usage: publish <amqp-url> <queue> <count> <body> [--java-props]");
    };
    let count: usize = count.parse()?;
    let props = if rest.iter().any(|a| a == "--java-props") {
        let mut headers = FieldTable::default();
        headers.insert(
            ShortString::from("__TypeId__"),
            AMQPValue::LongString(LongString::from(
                "works.weave.socks.shipping.entities.Shipment",
            )),
        );
        BasicProperties::default()
            .with_content_type("application/json".into())
            .with_content_encoding("UTF-8".into())
            .with_delivery_mode(2)
            .with_priority(0)
            .with_headers(headers)
    } else {
        BasicProperties::default()
    };

    let conn = Connection::connect(uri, ConnectionProperties::default()).await?;
    let ch = conn.create_channel().await?;
    for _ in 0..count {
        ch.basic_publish(
            "".into(),
            queue.as_str().into(),
            BasicPublishOptions::default(),
            body.as_bytes(),
            props.clone(),
        )
        .await?;
    }
    conn.close(200, "bye".into()).await?;
    println!("published {count} message(s) to {queue}");
    Ok(())
}
