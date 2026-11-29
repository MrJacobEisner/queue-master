//! Sock Shop queue-master.
//!
//! Consumes `Shipment` tasks published by the shipping service to the
//! `shipping-task` RabbitMQ queue, and (optionally) spawns a short-lived
//! worker container per shipment through the Docker Engine API.

pub mod config;
pub mod consumer;
pub mod handler;
pub mod http;
pub mod metrics;
pub mod shipment;
pub mod spawner;
