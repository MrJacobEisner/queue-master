//! Measures how fast a consumer drains a pre-loaded queue.
//!
//! Polls the ready-message count with a passive queue.declare every 5 ms.
//! The clock starts when the count first drops below its initial value and
//! stops when it reaches 0.
//!
//! cargo run --release --example drain_watch -- amqp://guest:guest@127.0.0.1:18115/%2f shipping-task [timeout_s]

use std::time::{Duration, Instant};

use lapin::options::QueueDeclareOptions;
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let uri = args
        .next()
        .unwrap_or_else(|| "amqp://guest:guest@127.0.0.1:5672/%2f".into());
    let queue = args.next().unwrap_or_else(|| "shipping-task".into());
    let timeout = Duration::from_secs(args.next().map_or(600, |s| s.parse().unwrap_or(600)));

    let conn = Connection::connect(&uri, ConnectionProperties::default()).await?;
    let ch = conn.create_channel().await?;
    let passive = QueueDeclareOptions {
        passive: true,
        ..Default::default()
    };
    let count = || async {
        ch.queue_declare(queue.as_str().into(), passive, FieldTable::default())
            .await
            .map(|q| q.message_count())
    };

    let initial = count().await?;
    println!("initial ready messages: {initial}");
    let deadline = Instant::now() + timeout;
    let mut started: Option<Instant> = None;
    loop {
        let n = count().await?;
        if started.is_none() && n < initial {
            started = Some(Instant::now());
            println!("consumption started");
        }
        if n == 0 {
            break;
        }
        if Instant::now() > deadline {
            anyhow::bail!("timed out with {n} messages left");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let elapsed = started.map_or(Duration::ZERO, |s| s.elapsed());
    let rate = if elapsed.is_zero() {
        f64::INFINITY
    } else {
        initial as f64 / elapsed.as_secs_f64()
    };
    println!(
        "drained {initial} messages in {:.3}s => {:.0} msg/s",
        elapsed.as_secs_f64(),
        rate
    );
    conn.close(200, "bye".into()).await?;
    Ok(())
}
