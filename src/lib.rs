//! queue-master: consumes `Shipment` tasks from the `shipping-task` RabbitMQ queue
//! (published by the shipping service) and exposes `/health`, `/metrics` and
//! `/prometheus` over HTTP, matching the original Spring Boot service.

pub mod amqp;
pub mod config;
pub mod http;
pub mod metrics;
pub mod shipment;
pub mod state;
