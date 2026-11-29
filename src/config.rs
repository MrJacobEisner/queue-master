use std::time::Duration;

use thiserror::Error;

/// Topology declared by the Java service (`RabbitMqConfiguration`).
pub const QUEUE_NAME: &str = "shipping-task";
pub const EXCHANGE_NAME: &str = "shipping-task-exchange";
pub const ROUTING_KEY: &str = "shipping-task";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid value {value:?} for {key}: {reason}")]
    Invalid {
        key: &'static str,
        value: String,
        reason: &'static str,
    },
}

/// Whether worker containers are spawned for each shipment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnMode {
    /// Spawn only if the Docker socket is reachable at startup.
    Auto,
    /// Always try to spawn; failures are logged and counted.
    Enabled,
    /// Never touch the Docker socket.
    Disabled,
}

impl SpawnMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Some(Self::Auto),
            "1" | "true" | "yes" | "on" | "enabled" => Some(Self::Enabled),
            "0" | "false" | "no" | "off" | "disabled" => Some(Self::Disabled),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct RabbitConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub vhost: String,
    pub prefetch: u16,
    pub retry_interval: Duration,
    pub connect_timeout: Duration,
    pub queue: String,
    pub exchange: String,
    pub routing_key: String,
}

impl std::fmt::Debug for RabbitConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("vhost", &self.vhost)
            .field("prefetch", &self.prefetch)
            .field("retry_interval", &self.retry_interval)
            .field("connect_timeout", &self.connect_timeout)
            .field("queue", &self.queue)
            .field("exchange", &self.exchange)
            .field("routing_key", &self.routing_key)
            .finish()
    }
}

impl RabbitConfig {
    pub fn uri(&self) -> String {
        format!(
            "amqp://{}:{}@{}:{}/{}",
            percent_encode(&self.username),
            percent_encode(&self.password),
            self.host,
            self.port,
            percent_encode(&self.vhost)
        )
    }

    /// Same broker settings as `uri()` but without credentials, for logging.
    pub fn display_uri(&self) -> String {
        format!(
            "amqp://{}:{}/{}",
            self.host,
            self.port,
            percent_encode(&self.vhost)
        )
    }
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub mode: SpawnMode,
    pub docker_socket: String,
    pub image: String,
    pub network: String,
    pub command: Vec<String>,
    pub lifetime: Duration,
    pub pool_size: usize,
    pub max_pending: usize,
    pub pull_image: bool,
}

impl WorkerConfig {
    /// Splits `repo[:tag]` the way the Docker CLI does (a `:` before the last
    /// `/` belongs to a registry host, not a tag).
    pub fn image_and_tag(&self) -> (String, String) {
        split_image(&self.image)
    }
}

pub fn split_image(image: &str) -> (String, String) {
    let last_slash = image.rfind('/').map_or(0, |i| i + 1);
    match image[last_slash..].rfind(':') {
        Some(i) => {
            let at = last_slash + i;
            (image[..at].to_string(), image[at + 1..].to_string())
        }
        None => (image.to_string(), "latest".to_string()),
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub rabbit: RabbitConfig,
    pub worker: WorkerConfig,
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    pub fn from_lookup<F>(get: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let get = |k: &str| get(k).filter(|v| !v.trim().is_empty());

        let port = parse_num(&get, "PORT", 80u16)?;
        let rabbit = RabbitConfig {
            host: get("RABBITMQ_HOST")
                .or_else(|| get("SPRING_RABBITMQ_HOST"))
                .unwrap_or_else(|| "rabbitmq".into()),
            port: parse_num(&get, "RABBITMQ_PORT", 5672u16)?,
            username: get("RABBITMQ_USERNAME").unwrap_or_else(|| "guest".into()),
            password: get("RABBITMQ_PASSWORD").unwrap_or_else(|| "guest".into()),
            vhost: get("RABBITMQ_VHOST").unwrap_or_else(|| "/".into()),
            prefetch: parse_num(&get, "RABBITMQ_PREFETCH", 20u16)?,
            retry_interval: Duration::from_millis(parse_num(
                &get,
                "RABBITMQ_RETRY_INTERVAL_MS",
                5000u64,
            )?),
            connect_timeout: Duration::from_millis(parse_num(
                &get,
                "RABBITMQ_CONNECT_TIMEOUT_MS",
                5000u64,
            )?),
            queue: QUEUE_NAME.into(),
            exchange: EXCHANGE_NAME.into(),
            routing_key: ROUTING_KEY.into(),
        };
        if rabbit.prefetch == 0 {
            return Err(ConfigError::Invalid {
                key: "RABBITMQ_PREFETCH",
                value: "0".into(),
                reason: "must be at least 1",
            });
        }

        let mode_raw = get("SPAWN_WORKERS").unwrap_or_default();
        let mode = SpawnMode::parse(&mode_raw).ok_or(ConfigError::Invalid {
            key: "SPAWN_WORKERS",
            value: mode_raw.clone(),
            reason: "expected auto, true or false",
        })?;
        let pull_raw = get("WORKER_PULL_IMAGE").unwrap_or_else(|| "true".into());
        let pull_image = match SpawnMode::parse(&pull_raw) {
            Some(SpawnMode::Enabled) => true,
            Some(SpawnMode::Disabled) => false,
            _ => {
                return Err(ConfigError::Invalid {
                    key: "WORKER_PULL_IMAGE",
                    value: pull_raw,
                    reason: "expected true or false",
                })
            }
        };
        let command = get("WORKER_COMMAND")
            .unwrap_or_else(|| "ping rabbitmq".into())
            .split_whitespace()
            .map(str::to_string)
            .collect();
        let worker = WorkerConfig {
            mode,
            docker_socket: get("DOCKER_SOCKET").unwrap_or_else(|| "/var/run/docker.sock".into()),
            image: get("WORKER_IMAGE").unwrap_or_else(|| "weaveworksdemos/worker:latest".into()),
            network: get("WORKER_NETWORK").unwrap_or_else(|| "weavedemo_backoffice".into()),
            command,
            lifetime: Duration::from_secs(parse_num(&get, "WORKER_LIFETIME_SECONDS", 40u64)?),
            pool_size: parse_num(&get, "WORKER_POOL_SIZE", 50usize)?.max(1),
            max_pending: parse_num(&get, "WORKER_MAX_PENDING", 1000usize)?,
            pull_image,
        };

        Ok(Self {
            port,
            rabbit,
            worker,
        })
    }
}

fn parse_num<T, G>(get: &G, key: &'static str, default: T) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
    G: Fn(&str) -> Option<String>,
{
    match get(key) {
        None => Ok(default),
        Some(v) => v.trim().parse().map_err(|_| ConfigError::Invalid {
            key,
            value: v,
            reason: "not a valid number",
        }),
    }
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(vars: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(|k| map.get(k).cloned())
    }

    #[test]
    fn defaults_match_java_service() {
        let c = cfg(&[]).unwrap();
        assert_eq!(c.port, 80);
        assert_eq!(c.rabbit.host, "rabbitmq");
        assert_eq!(c.rabbit.username, "guest");
        assert_eq!(c.rabbit.password, "guest");
        assert_eq!(c.rabbit.uri(), "amqp://guest:guest@rabbitmq:5672/%2F");
        assert_eq!(c.rabbit.queue, "shipping-task");
        assert_eq!(c.rabbit.exchange, "shipping-task-exchange");
        assert_eq!(c.rabbit.routing_key, "shipping-task");
        assert_eq!(c.rabbit.connect_timeout, Duration::from_secs(5));
        assert_eq!(c.worker.mode, SpawnMode::Auto);
        assert_eq!(c.worker.image, "weaveworksdemos/worker:latest");
        assert_eq!(c.worker.network, "weavedemo_backoffice");
        assert_eq!(c.worker.command, vec!["ping", "rabbitmq"]);
        assert_eq!(c.worker.lifetime, Duration::from_secs(40));
        assert_eq!(c.worker.pool_size, 50);
        assert!(c.worker.pull_image);
    }

    #[test]
    fn overrides_and_aliases() {
        let c = cfg(&[
            ("PORT", "8080"),
            ("SPRING_RABBITMQ_HOST", "mq"),
            ("RABBITMQ_PASSWORD", "p@ss/word"),
            ("SPAWN_WORKERS", "false"),
            ("WORKER_COMMAND", "sleep  5"),
            ("WORKER_PULL_IMAGE", "no"),
        ])
        .unwrap();
        assert_eq!(c.port, 8080);
        assert_eq!(c.rabbit.host, "mq");
        assert_eq!(c.rabbit.uri(), "amqp://guest:p%40ss%2Fword@mq:5672/%2F");
        assert!(!format!("{:?}", c.rabbit).contains("p@ss"));
        assert_eq!(c.worker.mode, SpawnMode::Disabled);
        assert_eq!(c.worker.command, vec!["sleep", "5"]);
        assert!(!c.worker.pull_image);

        let c = cfg(&[("RABBITMQ_HOST", "a"), ("SPRING_RABBITMQ_HOST", "b")]).unwrap();
        assert_eq!(c.rabbit.host, "a");
    }

    #[test]
    fn invalid_values_are_rejected() {
        assert!(matches!(
            cfg(&[("PORT", "eighty")]),
            Err(ConfigError::Invalid { key: "PORT", .. })
        ));
        assert!(matches!(
            cfg(&[("SPAWN_WORKERS", "maybe")]),
            Err(ConfigError::Invalid {
                key: "SPAWN_WORKERS",
                ..
            })
        ));
        assert!(matches!(
            cfg(&[("RABBITMQ_PREFETCH", "0")]),
            Err(ConfigError::Invalid {
                key: "RABBITMQ_PREFETCH",
                ..
            })
        ));
    }

    #[test]
    fn image_tag_splitting() {
        assert_eq!(
            split_image("weaveworksdemos/worker"),
            ("weaveworksdemos/worker".into(), "latest".into())
        );
        assert_eq!(
            split_image("weaveworksdemos/worker:0.1"),
            ("weaveworksdemos/worker".into(), "0.1".into())
        );
        assert_eq!(
            split_image("reg:5000/worker"),
            ("reg:5000/worker".into(), "latest".into())
        );
        assert_eq!(
            split_image("reg:5000/worker:v2"),
            ("reg:5000/worker".into(), "v2".into())
        );
    }
}
