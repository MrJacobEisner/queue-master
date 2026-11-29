use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bollard::models::{ContainerCreateBody, HostConfig};
use bollard::query_parameters::{
    CreateImageOptionsBuilder, RemoveContainerOptionsBuilder, StopContainerOptionsBuilder,
};
use bollard::{Docker, API_DEFAULT_VERSION};
use futures_util::StreamExt;
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::config::{SpawnMode, WorkerConfig};
use crate::metrics::Metrics;
use crate::shipment::Shipment;

/// Label put on every spawned worker so leftovers are easy to find
/// (`docker ps -a --filter label=works.weave.socks.queue-master.worker`).
pub const WORKER_LABEL: &str = "works.weave.socks.queue-master.worker";

/// Called once per decoded shipment. Must not block: the consumer acks the
/// message right after this returns, whatever happens to the worker.
pub trait WorkerSpawner: Send + Sync {
    fn request_spawn(&self, shipment: &Shipment);
}

/// Used when spawning is disabled or the Docker socket is unusable.
pub struct NoopSpawner;

impl WorkerSpawner for NoopSpawner {
    fn request_spawn(&self, shipment: &Shipment) {
        debug!(
            shipment_id = shipment.id.as_deref().unwrap_or(""),
            "worker spawning disabled"
        );
    }
}

/// Port of `DockerSpawner`: for each shipment, create and start a worker
/// container, keep it alive for `lifetime`, then stop and remove it.
#[derive(Clone)]
pub struct DockerSpawner {
    inner: Arc<Inner>,
}

struct Inner {
    docker: Docker,
    image: String,
    network: Option<String>,
    command: Vec<String>,
    lifetime: Duration,
    pool: Semaphore,
    backlog: Arc<Semaphore>,
    live: Mutex<HashSet<String>>,
    metrics: Arc<Metrics>,
}

impl DockerSpawner {
    /// Returns `None` when spawning is disabled, or in `auto` mode when the
    /// Docker daemon is not reachable through the configured socket.
    pub async fn init(cfg: &WorkerConfig, metrics: Arc<Metrics>) -> Option<Self> {
        if cfg.mode == SpawnMode::Disabled {
            info!("worker spawning disabled (SPAWN_WORKERS=false)");
            return None;
        }
        let docker = match Docker::connect_with_socket(&cfg.docker_socket, 30, API_DEFAULT_VERSION)
        {
            Ok(d) => d,
            Err(e) => {
                warn!(
                    socket = %cfg.docker_socket,
                    error = %e,
                    "docker socket unavailable; worker containers will not be spawned"
                );
                return None;
            }
        };
        match tokio::time::timeout(Duration::from_secs(5), docker.ping()).await {
            Ok(Ok(_)) => info!(socket = %cfg.docker_socket, "docker daemon reachable"),
            Ok(Err(e)) => {
                let hint = permission_hint(&e);
                if cfg.mode == SpawnMode::Auto {
                    warn!(socket = %cfg.docker_socket, error = %e, "{hint}docker daemon not reachable; worker spawning disabled");
                    return None;
                }
                warn!(socket = %cfg.docker_socket, error = %e, "{hint}docker daemon not reachable; spawn attempts will be made anyway (SPAWN_WORKERS=true)");
            }
            Err(_) => {
                if cfg.mode == SpawnMode::Auto {
                    warn!(socket = %cfg.docker_socket, "docker ping timed out; worker spawning disabled");
                    return None;
                }
                warn!(socket = %cfg.docker_socket, "docker ping timed out; spawn attempts will be made anyway");
            }
        }

        let network = resolve_network(&docker, &cfg.network).await;
        let (repo, tag) = cfg.image_and_tag();
        let image = format!("{repo}:{tag}");
        if cfg.pull_image {
            let d = docker.clone();
            tokio::spawn(async move { pull_image(&d, &repo, &tag).await });
        }
        info!(
            image = %image,
            network = network.as_deref().unwrap_or("<docker default>"),
            lifetime_s = cfg.lifetime.as_secs(),
            pool_size = cfg.pool_size,
            "worker spawning enabled"
        );
        Some(Self {
            inner: Arc::new(Inner {
                docker,
                image,
                network,
                command: cfg.command.clone(),
                lifetime: cfg.lifetime,
                pool: Semaphore::new(cfg.pool_size),
                backlog: Arc::new(Semaphore::new(cfg.pool_size + cfg.max_pending)),
                live: Mutex::new(HashSet::new()),
                metrics,
            }),
        })
    }

    /// Force-removes workers still alive (they would otherwise outlive us,
    /// since their stop/remove is scheduled inside this process).
    pub async fn shutdown(&self, timeout: Duration) {
        let ids: Vec<String> = self
            .inner
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .collect();
        if ids.is_empty() {
            return;
        }
        info!(
            count = ids.len(),
            "removing live worker containers before exit"
        );
        let removals = ids.iter().map(|id| {
            let docker = self.inner.docker.clone();
            async move {
                let opts = RemoveContainerOptionsBuilder::default().force(true).build();
                if let Err(e) = docker.remove_container(id, Some(opts)).await {
                    warn!(container = %id, error = %e, "failed to remove worker container");
                }
            }
        });
        if tokio::time::timeout(timeout, futures_util::future::join_all(removals))
            .await
            .is_err()
        {
            warn!("timed out removing worker containers");
        }
    }

    async fn run_worker(&self, shipment_id: String) {
        let inner = &self.inner;
        info!(shipment_id = %shipment_id, "Spawning new container");
        let body = ContainerCreateBody {
            image: Some(inner.image.clone()),
            cmd: Some(inner.command.clone()),
            labels: Some(HashMap::from([
                (WORKER_LABEL.to_string(), "true".to_string()),
                (format!("{WORKER_LABEL}.shipment-id"), shipment_id.clone()),
            ])),
            host_config: Some(HostConfig {
                network_mode: inner.network.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let id = match inner.docker.create_container(None, body).await {
            Ok(r) => r.id,
            Err(e) => {
                inner.metrics.worker_spawn_failures.inc();
                warn!(error = %e, "Exception trying to launch/remove worker container (create failed)");
                return;
            }
        };
        if let Err(e) = inner.docker.start_container(&id, None).await {
            inner.metrics.worker_spawn_failures.inc();
            warn!(container = %id, error = %e, "Exception trying to launch/remove worker container (start failed)");
            self.remove(&id).await;
            return;
        }
        inner
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone());
        inner.metrics.workers_spawned.inc();
        inner.metrics.workers_running.inc();
        info!(
            container = %id,
            "Spawned container with id: {id} on network: {}",
            inner.network.as_deref().unwrap_or("default")
        );

        tokio::time::sleep(inner.lifetime).await;

        let still_ours = inner
            .live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        inner.metrics.workers_running.dec();
        if !still_ours {
            return;
        }
        let stop = StopContainerOptionsBuilder::default().t(10).build();
        if let Err(e) = inner.docker.stop_container(&id, Some(stop)).await {
            info!(container = %id, error = %e, "Container already stopped. (This is expected).");
        }
        self.remove(&id).await;
    }

    async fn remove(&self, id: &str) {
        let opts = RemoveContainerOptionsBuilder::default().force(true).build();
        match self.inner.docker.remove_container(id, Some(opts)).await {
            Ok(()) => info!(container = %id, "Removed Container:{id}"),
            Err(e) => warn!(container = %id, error = %e, "failed to remove worker container"),
        }
    }
}

impl WorkerSpawner for DockerSpawner {
    fn request_spawn(&self, shipment: &Shipment) {
        let Ok(permit) = self.inner.backlog.clone().try_acquire_owned() else {
            self.inner.metrics.worker_spawns_skipped.inc();
            warn!(
                shipment_id = shipment.id.as_deref().unwrap_or(""),
                "worker spawn backlog full; not spawning a worker for this shipment"
            );
            return;
        };
        let this = self.clone();
        let shipment_id = shipment.id.clone().unwrap_or_default();
        tokio::spawn(async move {
            let _backlog = permit;
            let Ok(_slot) = this.inner.pool.acquire().await else {
                return;
            };
            this.run_worker(shipment_id).await;
        });
    }
}

async fn resolve_network(docker: &Docker, name: &str) -> Option<String> {
    if name.is_empty() {
        return None;
    }
    match docker.inspect_network(name, None).await {
        Ok(_) => Some(name.to_string()),
        Err(e) => {
            warn!(network = name, error = %e, "worker network not found; workers will use Docker's default network");
            None
        }
    }
}

async fn pull_image(docker: &Docker, repo: &str, tag: &str) {
    let opts = CreateImageOptionsBuilder::default()
        .from_image(repo)
        .tag(tag)
        .build();
    let mut stream = docker.create_image(Some(opts), None, None);
    while let Some(item) = stream.next().await {
        if let Err(e) = item {
            warn!(image = %format!("{repo}:{tag}"), error = %e, "failed to pull worker image (will use local copy if present)");
            return;
        }
    }
    info!(image = %format!("{repo}:{tag}"), "worker image pulled");
}

fn permission_hint(e: &bollard::errors::Error) -> &'static str {
    let s = e.to_string().to_ascii_lowercase();
    if s.contains("permission denied") {
        "permission denied on the docker socket (run the container with --group-add <socket gid>); "
    } else {
        ""
    }
}
