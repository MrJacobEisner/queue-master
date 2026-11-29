//! Fetches one message from a queue with basic.get and prints its AMQP
//! properties and body, so real producer output can be saved as a fixture.
//!
//! cargo run --example capture -- amqp://guest:guest@127.0.0.1:18115/%2f shipping-task [body-out-file]

use lapin::options::{BasicAckOptions, BasicGetOptions};
use lapin::{Connection, ConnectionProperties};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let uri = args
        .next()
        .unwrap_or_else(|| "amqp://guest:guest@127.0.0.1:5672/%2f".into());
    let queue = args.next().unwrap_or_else(|| "shipping-task".into());
    let out = args.next();

    let conn = Connection::connect(&uri, ConnectionProperties::default()).await?;
    let ch = conn.create_channel().await?;
    let Some(msg) = ch
        .basic_get(queue.as_str().into(), BasicGetOptions::default())
        .await?
    else {
        anyhow::bail!("queue {queue} is empty");
    };
    let d = &msg.delivery;
    println!("exchange: {:?}", d.exchange.as_str());
    println!("routing_key: {:?}", d.routing_key.as_str());
    println!("properties: {:#?}", d.properties);
    println!(
        "body ({} bytes): {}",
        d.data.len(),
        String::from_utf8_lossy(&d.data)
    );
    println!(
        "body hex: {}",
        d.data
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    );
    if let Some(path) = out {
        std::fs::write(&path, &d.data)?;
        println!("body written to {path}");
    }
    d.ack(BasicAckOptions::default()).await?;
    conn.close(200, "bye".into()).await?;
    Ok(())
}
