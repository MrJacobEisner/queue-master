//! Worker container spawning (Rust port of the Java `DockerSpawner`).
//!
//! Java behaviour that is preserved:
//! * image `weaveworksdemos/worker:latest`, pulled once before the first spawn;
//! * container created with network mode `weavedemo_backoffice` and command
//!   `ping rabbitmq`, then started;
//! * after 40 seconds the container is stopped (errors ignored, it may have
//!   exited already) and removed;
//! * at most 50 workers are handled concurrently (fixed thread pool of 50);
//!   further spawns wait for a free slot.
//!
//! Differences: spawning is opt-in (`SPAWN_WORKERS=true`; the Java handler had
//! the call commented out), every failure is logged as a warning and never
//! affects message acknowledgement, containers are labelled, and containers
//! still alive at shutdown are force-removed.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bollard::Docker;
use bollard::models::{ContainerCreateBody, HostConfig};
use bollard::query_parameters::{
    CreateContainerOptionsBuilder, CreateImageOptionsBuilder, RemoveContainerOptionsBuilder,
    StopContainerOptionsBuilder,
};
use futures_util::TryStreamExt;
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::config::WorkerConfig;
use crate::metrics::Metrics;
use crate::shipment::Shipment;

/// Label put on every spawned worker container.
pub const WORKER_LABEL: &str = "works.weave.socks.queue-master.worker";
/// Label carrying the shipment id the worker was spawned for.
pub const SHIPMENT_LABEL: &str = "works.weave.socks.queue-master.shipment-id";

/// Minimum time between two image pull attempts after a failed pull.
const PULL_RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// Something that reacts to a received shipment. Implementations must not
/// block: the consumer acknowledges the message right after calling this.
pub trait Spawner: Send + Sync {
    fn spawn(&self, shipment: &Shipment);
}

/// Spawner used when `SPAWN_WORKERS=false` (the Java default).
pub struct NoopSpawner;

impl Spawner for NoopSpawner {
    fn spawn(&self, shipment: &Shipment) {
        debug!(
            shipment_id = shipment.display_id(),
            "worker spawning disabled"
        );
    }
}

#[derive(Default)]
struct PullState {
    pulled: bool,
    last_attempt: Option<Instant>,
}

pub struct DockerSpawner {
    cfg: WorkerConfig,
    docker: Result<Docker, String>,
    pool: Arc<Semaphore>,
    running: Arc<Mutex<HashSet<String>>>,
    pull: tokio::sync::Mutex<PullState>,
    metrics: Arc<Metrics>,
    seq: AtomicU64,
    /// Per-process tag (start time, base 36 millis) keeping names unique.
    instance: String,
}

impl DockerSpawner {
    /// Create the spawner. Never fails: if the Docker socket is unusable the
    /// error is logged and every spawn attempt logs a warning instead.
    pub fn new(cfg: WorkerConfig, metrics: Arc<Metrics>) -> Arc<Self> {
        let docker = Docker::connect_with_local_defaults().map_err(|e| e.to_string());
        if let Err(e) = &docker {
            warn!(error = %e, "cannot configure Docker client; workers will not be spawned");
        }
        Arc::new(DockerSpawner {
            pool: Arc::new(Semaphore::new(cfg.pool_size)),
            cfg,
            docker,
            running: Arc::new(Mutex::new(HashSet::new())),
            pull: tokio::sync::Mutex::new(PullState::default()),
            metrics,
            seq: AtomicU64::new(0),
            instance: {
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                format!("{ms:x}")
            },
        })
    }

    /// Check that the Docker daemon answers; logs the outcome.
    pub async fn probe(&self) {
        let Ok(d) = &self.docker else { return };
        match d.ping().await {
            Ok(_) => {
                info!(image = %self.cfg.image, network = %self.cfg.network, "Docker daemon reachable; worker spawning enabled")
            }
            Err(e) => {
                warn!(error = %e, "Docker daemon not reachable (is /var/run/docker.sock mounted?); shipments will still be consumed")
            }
        }
    }

    /// Ids of worker containers currently tracked as running.
    pub fn running_containers(&self) -> Vec<String> {
        self.running.lock().unwrap().iter().cloned().collect()
    }

    /// Force-remove every worker container still alive. Called on shutdown so
    /// no workers are left behind.
    pub async fn shutdown(&self) {
        let ids = self.running_containers();
        let Ok(docker) = &self.docker else { return };
        for id in ids {
            let opts = RemoveContainerOptionsBuilder::default().force(true).build();
            match docker.remove_container(&id, Some(opts)).await {
                Ok(()) => info!(container_id = %id, "Removed worker container on shutdown"),
                Err(e) => {
                    warn!(container_id = %id, error = %e, "failed to remove worker container on shutdown")
                }
            }
            self.untrack(&id);
        }
    }

    fn track(&self, id: &str) {
        self.running.lock().unwrap().insert(id.to_string());
        self.metrics.workers_running.inc();
    }

    fn untrack(&self, id: &str) {
        if self.running.lock().unwrap().remove(id) {
            self.metrics.workers_running.dec();
        }
    }

    /// Pull the worker image once per process (like Java's `init()`); after a
    /// failed pull, retry at most every [`PULL_RETRY_INTERVAL`]. A failed pull
    /// is not fatal: an image already present locally is used.
    async fn ensure_image(&self, docker: &Docker) {
        if !self.cfg.pull {
            return;
        }
        let mut st = self.pull.lock().await;
        if st.pulled {
            return;
        }
        if let Some(t) = st.last_attempt
            && t.elapsed() < PULL_RETRY_INTERVAL
        {
            return;
        }
        st.last_attempt = Some(Instant::now());
        let (repo, tag) = split_image(&self.cfg.image);
        info!(image = %self.cfg.image, "Pulling worker image");
        let opts = CreateImageOptionsBuilder::default()
            .from_image(repo)
            .tag(tag)
            .build();
        match docker
            .create_image(Some(opts), None, None)
            .try_collect::<Vec<_>>()
            .await
        {
            Ok(_) => {
                st.pulled = true;
                info!(image = %self.cfg.image, "Pulled worker image");
            }
            Err(e) => {
                warn!(image = %self.cfg.image, error = %e, "could not pull worker image; will try a local copy");
            }
        }
    }

    async fn run_worker(self: Arc<Self>, shipment: Shipment) {
        let docker = match &self.docker {
            Ok(d) => d.clone(),
            Err(e) => {
                self.metrics
                    .worker_spawn_failures
                    .with_label_values(&["docker"])
                    .inc();
                warn!(shipment_id = shipment.display_id(), error = %e, "Docker unavailable; not spawning worker");
                return;
            }
        };
        // Wait for a pool slot (Java: Executors.newFixedThreadPool(50)).
        let Ok(_permit) = self.pool.clone().acquire_owned().await else {
            return;
        };
        self.ensure_image(&docker).await;

        info!("Spawning new container");
        let mut labels = HashMap::new();
        labels.insert(WORKER_LABEL.to_string(), "true".to_string());
        labels.insert(
            SHIPMENT_LABEL.to_string(),
            shipment.display_id().to_string(),
        );
        let body = ContainerCreateBody {
            image: Some(self.cfg.image.clone()),
            cmd: Some(self.cfg.cmd.clone()),
            labels: Some(labels),
            host_config: Some(HostConfig {
                network_mode: (!self.cfg.network.is_empty()).then(|| self.cfg.network.clone()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let create_opts = (!self.cfg.name_prefix.is_empty()).then(|| {
            let seq = self.seq.fetch_add(1, Ordering::Relaxed);
            CreateContainerOptionsBuilder::default()
                .name(&format!(
                    "{}{}-{}",
                    self.cfg.name_prefix, self.instance, seq
                ))
                .build()
        });
        let id = match docker.create_container(create_opts, body).await {
            Ok(r) => r.id,
            Err(e) => {
                self.metrics
                    .worker_spawn_failures
                    .with_label_values(&["create"])
                    .inc();
                warn!(image = %self.cfg.image, error = %e, "Exception trying to launch worker container");
                return;
            }
        };
        self.track(&id);
        if let Err(e) = docker.start_container(&id, None).await {
            self.metrics
                .worker_spawn_failures
                .with_label_values(&["start"])
                .inc();
            warn!(container_id = %id, network = %self.cfg.network, error = %e, "Exception trying to start worker container");
            self.remove(&docker, &id).await;
            return;
        }
        self.metrics.workers_spawned.inc();
        info!(container_id = %id, network = %self.cfg.network, shipment_id = shipment.display_id(),
            "Spawned container with id: {} on network: {}", id, self.cfg.network);

        tokio::time::sleep(self.cfg.lifetime).await;

        if !self.running.lock().unwrap().contains(&id) {
            return; // already removed by shutdown()
        }
        let stop = StopContainerOptionsBuilder::default().t(5).build();
        if docker.stop_container(&id, Some(stop)).await.is_err() {
            info!("Container already stopped. (This is expected).");
        }
        self.remove(&docker, &id).await;
    }

    async fn remove(&self, docker: &Docker, id: &str) {
        let opts = RemoveContainerOptionsBuilder::default().force(true).build();
        match docker.remove_container(id, Some(opts)).await {
            Ok(()) => info!(container_id = %id, "Removed Container:{}", id),
            Err(e) => {
                warn!(container_id = %id, error = %e, "Exception trying to remove worker container")
            }
        }
        self.untrack(id);
    }
}

/// Spawner handle that schedules a worker on the Tokio runtime.
pub struct DockerSpawnerHandle(pub Arc<DockerSpawner>);

impl Spawner for DockerSpawnerHandle {
    fn spawn(&self, shipment: &Shipment) {
        let s = self.0.clone();
        tokio::spawn(s.run_worker(shipment.clone()));
    }
}

/// Split `repo[:tag]` into repository and tag (default `latest`), handling
/// registry hosts with ports (`host:5000/repo:tag`) and digests.
pub fn split_image(image: &str) -> (&str, &str) {
    if image.contains('@') {
        return (image, "");
    }
    let last_slash = image.rfind('/').map_or(0, |i| i + 1);
    match image[last_slash..].rfind(':') {
        Some(i) => (&image[..last_slash + i], &image[last_slash + i + 1..]),
        None => (image, "latest"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_image_references() {
        assert_eq!(
            split_image("weaveworksdemos/worker:latest"),
            ("weaveworksdemos/worker", "latest")
        );
        assert_eq!(
            split_image("weaveworksdemos/worker"),
            ("weaveworksdemos/worker", "latest")
        );
        assert_eq!(split_image("reg:5000/a/b:1.2"), ("reg:5000/a/b", "1.2"));
        assert_eq!(split_image("reg:5000/a/b"), ("reg:5000/a/b", "latest"));
        assert_eq!(
            split_image("busybox@sha256:abc"),
            ("busybox@sha256:abc", "")
        );
    }

    #[tokio::test]
    async fn spawn_without_docker_only_warns() {
        // Point the client at a socket that does not exist: spawning must log
        // and count a failure, never panic.
        unsafe { std::env::set_var("DOCKER_HOST", "unix:///nonexistent/docker.sock") };
        let metrics = Arc::new(Metrics::new());
        let cfg = crate::config::Config::from_lookup(|_| None)
            .unwrap()
            .workers;
        let spawner = DockerSpawner::new(WorkerConfig { pull: false, ..cfg }, metrics.clone());
        spawner.clone().run_worker(Shipment::default()).await;
        let failures: u64 = ["docker", "create"]
            .iter()
            .map(|s| metrics.worker_spawn_failures.with_label_values(&[s]).get())
            .sum();
        assert_eq!(failures, 1);
        assert_eq!(metrics.workers_spawned.get(), 0);
        assert!(spawner.running_containers().is_empty());
    }
}
