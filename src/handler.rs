use std::sync::Arc;

use tracing::{debug, info, warn};

use crate::metrics::Metrics;
use crate::shipment::{body_preview, decode, Shipment, JAVA_TYPE_ID};
use crate::spawner::WorkerSpawner;

/// Transport-independent view of one AMQP delivery.
#[derive(Debug, Clone, Default)]
pub struct IncomingMessage<'a> {
    pub body: &'a [u8],
    pub content_type: Option<&'a str>,
    pub type_id: Option<&'a str>,
    pub delivery_tag: u64,
    pub redelivered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Processed: acknowledge.
    Ack(Shipment),
    /// Undecodable: reject without requeue (Spring's
    /// `ConditionalRejectingErrorHandler` treats conversion errors as fatal).
    Reject,
}

/// Port of `ShippingTaskHandler`.
pub struct ShippingTaskHandler {
    metrics: Arc<Metrics>,
    spawner: Arc<dyn WorkerSpawner>,
}

impl ShippingTaskHandler {
    pub fn new(metrics: Arc<Metrics>, spawner: Arc<dyn WorkerSpawner>) -> Self {
        Self { metrics, spawner }
    }

    pub fn handle(&self, msg: &IncomingMessage<'_>) -> Outcome {
        if let Some(ct) = msg.content_type {
            if !ct.to_ascii_lowercase().contains("json") {
                debug!(
                    content_type = ct,
                    "unexpected content type, decoding as JSON anyway"
                );
            }
        }
        if let Some(t) = msg.type_id {
            if t != JAVA_TYPE_ID {
                debug!(
                    type_id = t,
                    "unexpected __TypeId__ header, decoding as Shipment anyway"
                );
            }
        }
        match decode(msg.body) {
            Ok(shipment) => {
                info!(
                    shipment_id = shipment.id.as_deref().unwrap_or(""),
                    delivery_tag = msg.delivery_tag,
                    redelivered = msg.redelivered,
                    "Received shipment task: {}",
                    shipment.name.as_deref().unwrap_or("null")
                );
                self.metrics.shipments_received.inc();
                self.spawner.request_spawn(&shipment);
                Outcome::Ack(shipment)
            }
            Err(e) => {
                warn!(
                    error = %e,
                    delivery_tag = msg.delivery_tag,
                    content_type = msg.content_type.unwrap_or(""),
                    type_id = msg.type_id.unwrap_or(""),
                    body = %body_preview(msg.body, 256),
                    "rejecting malformed shipping task (not requeued)"
                );
                self.metrics.messages_rejected.inc();
                Outcome::Reject
            }
        }
    }
}
