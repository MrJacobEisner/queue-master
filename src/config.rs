//! Runtime configuration, read from environment variables.
//!
//! Every setting has a default that matches the behaviour of the original
//! Java/Spring Boot queue-master, so the service is a drop-in replacement
//! when started without any environment.

use std::time::Duration;

use anyhow::{Context, Result, bail};

/// Name of the queue the Java services declare and consume from.
pub const QUEUE_NAME: &str = "shipping-task";
/// Topic exchange declared (and bound to [`QUEUE_NAME`]) by the Java services.
pub const EXCHANGE_NAME: &str = "shipping-task-exchange";
/// Routing key used for the exchange -> queue binding.
pub const ROUTING_KEY: &str = "shipping-task";

/// Worker image spawned by the Java `DockerSpawner`.
pub const DEFAULT_WORKER_IMAGE: &str = "weaveworksdemos/worker:latest";
/// Docker network the Java `DockerSpawner` attached workers to.
pub const DEFAULT_WORKER_NETWORK: &str = "weavedemo_backoffice";

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// HTTP port for `/health`, `/prometheus` and `/metrics`.
    pub port: u16,
    pub rabbit: RabbitConfig,
    pub workers: WorkerConfig,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RabbitConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub vhost: String,
    /// Full AMQP URI; overrides host/port/user/password/vhost when set.
    pub url: Option<String>,
    /// basic.qos prefetch count (Spring AMQP 1.x default: 1).
    pub prefetch: u16,
    /// Connection timeout (Java: `setConnectionTimeout(5000)`).
    pub connect_timeout: Duration,
    /// AMQP heartbeat requested from the broker, in seconds.
    pub heartbeat_secs: u16,
    /// First reconnect delay; doubles after each failed attempt.
    pub retry_initial: Duration,
    /// Upper bound for the reconnect delay.
    pub retry_max: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkerConfig {
    /// Spawn a worker container per shipment. The Java service had the
    /// `docker.spawn()` call commented out, so this defaults to `false`.
    pub enabled: bool,
    pub image: String,
    /// Network mode for the worker (empty = Docker's default bridge).
    pub network: String,
    /// Command run in the worker (Java: `ping rabbitmq`).
    pub cmd: Vec<String>,
    /// Maximum number of concurrently running workers (Java: thread pool of 50).
    pub pool_size: usize,
    /// How long a worker runs before it is stopped and removed (Java: 40s).
    pub lifetime: Duration,
    /// Pull the image before the first spawn (Java: always pulled on init).
    pub pull: bool,
    /// Optional container name prefix; empty lets Docker pick a name (Java).
    pub name_prefix: String,
}

impl Config {
    /// Read the configuration from the process environment.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Read the configuration through an arbitrary lookup function (used by tests).
    pub fn from_lookup<F>(lookup: F) -> Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let get = |k: &str| {
            lookup(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };

        let port = parse_or(get("PORT"), 80u16, "PORT")?;

        // RABBITMQ_HOST may be "host" or "host:port". SPRING_RABBITMQ_HOST is
        // accepted for compatibility with deployments of the Java image.
        let raw_host = get("RABBITMQ_HOST")
            .or_else(|| get("SPRING_RABBITMQ_HOST"))
            .unwrap_or_else(|| "rabbitmq".to_string());
        let (host, host_port) = split_host_port(&raw_host)?;
        let rabbit_port = match get("RABBITMQ_PORT").or_else(|| get("SPRING_RABBITMQ_PORT")) {
            Some(p) => parse_or(Some(p), 5672u16, "RABBITMQ_PORT")?,
            None => host_port.unwrap_or(5672),
        };

        let retry_initial_ms = parse_or(
            get("RABBITMQ_RETRY_INITIAL_MS"),
            1000u64,
            "RABBITMQ_RETRY_INITIAL_MS",
        )?;
        let retry_max_ms = parse_or(
            get("RABBITMQ_RETRY_MAX_MS"),
            30_000u64,
            "RABBITMQ_RETRY_MAX_MS",
        )?;

        let rabbit = RabbitConfig {
            host,
            port: rabbit_port,
            username: get("RABBITMQ_USER")
                .or_else(|| get("RABBITMQ_USERNAME"))
                .unwrap_or_else(|| "guest".into()),
            password: get("RABBITMQ_PASSWORD")
                .or_else(|| get("RABBITMQ_PASS"))
                .unwrap_or_else(|| "guest".into()),
            vhost: get("RABBITMQ_VHOST").unwrap_or_else(|| "/".into()),
            url: get("RABBITMQ_URL").or_else(|| get("AMQP_URL")),
            prefetch: parse_or(get("RABBITMQ_PREFETCH"), 1u16, "RABBITMQ_PREFETCH")?,
            connect_timeout: Duration::from_millis(parse_or(
                get("RABBITMQ_CONNECT_TIMEOUT_MS"),
                5000u64,
                "RABBITMQ_CONNECT_TIMEOUT_MS",
            )?),
            heartbeat_secs: parse_or(
                get("RABBITMQ_HEARTBEAT_SECS"),
                30u16,
                "RABBITMQ_HEARTBEAT_SECS",
            )?,
            retry_initial: Duration::from_millis(retry_initial_ms.max(1)),
            retry_max: Duration::from_millis(retry_max_ms.max(retry_initial_ms.max(1))),
        };

        let cmd = match get("WORKER_CMD") {
            Some(c) => c.split_whitespace().map(str::to_string).collect(),
            None => vec!["ping".to_string(), "rabbitmq".to_string()],
        };
        let pool_size = parse_or(get("WORKER_POOL_SIZE"), 50usize, "WORKER_POOL_SIZE")?;
        if pool_size == 0 {
            bail!("WORKER_POOL_SIZE must be at least 1");
        }

        let workers = WorkerConfig {
            enabled: parse_bool(get("SPAWN_WORKERS"), false, "SPAWN_WORKERS")?,
            image: get("WORKER_IMAGE").unwrap_or_else(|| DEFAULT_WORKER_IMAGE.into()),
            // An explicitly empty WORKER_NETWORK means "default network".
            network: match lookup("WORKER_NETWORK") {
                Some(v) => v.trim().to_string(),
                None => DEFAULT_WORKER_NETWORK.into(),
            },
            cmd,
            pool_size,
            lifetime: Duration::from_secs(parse_or(
                get("WORKER_LIFETIME_SECONDS"),
                40u64,
                "WORKER_LIFETIME_SECONDS",
            )?),
            pull: parse_bool(get("WORKER_PULL"), true, "WORKER_PULL")?,
            name_prefix: get("WORKER_NAME_PREFIX").unwrap_or_default(),
        };

        Ok(Config {
            port,
            rabbit,
            workers,
        })
    }
}

impl RabbitConfig {
    /// AMQP URI used to connect. Credentials are never logged; use
    /// [`RabbitConfig::display_target`] for log output.
    pub fn amqp_uri(&self) -> String {
        let base = match &self.url {
            Some(url) => url.clone(),
            None => format!(
                "amqp://{}:{}@{}:{}/{}",
                percent_encode(&self.username),
                percent_encode(&self.password),
                self.host,
                self.port,
                percent_encode(&self.vhost)
            ),
        };
        let mut params = Vec::new();
        if !base.contains("heartbeat=") {
            params.push(format!("heartbeat={}", self.heartbeat_secs));
        }
        if !base.contains("connection_timeout=") {
            params.push(format!(
                "connection_timeout={}",
                self.connect_timeout.as_millis()
            ));
        }
        if params.is_empty() {
            base
        } else {
            let sep = if base.contains('?') { '&' } else { '?' };
            format!("{base}{sep}{}", params.join("&"))
        }
    }

    /// Broker address without credentials, for logs.
    pub fn display_target(&self) -> String {
        match &self.url {
            Some(url) => redact_url(url),
            None => format!("{}:{}", self.host, self.port),
        }
    }
}

/// Exponential reconnect backoff: `initial * 2^attempt`, capped at `max`.
pub fn backoff_delay(initial: Duration, max: Duration, attempt: u32) -> Duration {
    let factor = 1u32.checked_shl(attempt.min(31)).unwrap_or(u32::MAX);
    initial.saturating_mul(factor).min(max)
}

fn split_host_port(raw: &str) -> Result<(String, Option<u16>)> {
    // Bracketed IPv6 ("[::1]:5672") or plain host/IPv4 ("rabbitmq:5672").
    if let Some(rest) = raw.strip_prefix('[') {
        let (h, tail) = rest.split_once(']').context("invalid RABBITMQ_HOST")?;
        let port = match tail.strip_prefix(':') {
            Some(p) => Some(p.parse().context("invalid port in RABBITMQ_HOST")?),
            None => None,
        };
        return Ok((format!("[{h}]"), port));
    }
    match raw.rsplit_once(':') {
        Some((h, p)) if !h.contains(':') => Ok((
            h.to_string(),
            Some(p.parse().context("invalid port in RABBITMQ_HOST")?),
        )),
        _ => Ok((raw.to_string(), None)),
    }
}

fn parse_or<T: std::str::FromStr>(v: Option<String>, default: T, name: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match v {
        None => Ok(default),
        Some(s) => s
            .parse::<T>()
            .map_err(|e| anyhow::anyhow!("invalid value {s:?} for {name}: {e}")),
    }
}

fn parse_bool(v: Option<String>, default: bool, name: &str) -> Result<bool> {
    match v.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None => Ok(default),
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some("0" | "false" | "no" | "off") => Ok(false),
        Some(other) => bail!("invalid boolean {other:?} for {name}"),
    }
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn redact_url(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(scheme_end), Some(at)) if at > scheme_end => {
            format!("{}://***@{}", &url[..scheme_end], &url[at + 1..])
        }
        _ => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(pairs: &[(&str, &str)]) -> Result<Config> {
        let map: HashMap<String, String> = pairs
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
        assert_eq!(c.rabbit.port, 5672);
        assert_eq!(c.rabbit.username, "guest");
        assert_eq!(c.rabbit.password, "guest");
        assert_eq!(c.rabbit.prefetch, 1);
        assert_eq!(c.rabbit.connect_timeout, Duration::from_secs(5));
        assert!(!c.workers.enabled, "Java had docker.spawn() commented out");
        assert_eq!(c.workers.image, "weaveworksdemos/worker:latest");
        assert_eq!(c.workers.network, "weavedemo_backoffice");
        assert_eq!(c.workers.cmd, vec!["ping", "rabbitmq"]);
        assert_eq!(c.workers.pool_size, 50);
        assert_eq!(c.workers.lifetime, Duration::from_secs(40));
        assert!(c.workers.pull);
        assert_eq!(c.workers.name_prefix, "");
        assert_eq!(
            c.rabbit.amqp_uri(),
            "amqp://guest:guest@rabbitmq:5672/%2F?heartbeat=30&connection_timeout=5000"
        );
    }

    #[test]
    fn host_with_port_and_overrides() {
        let c = cfg(&[
            ("PORT", "8080"),
            ("RABBITMQ_HOST", "broker.local:5673"),
            ("RABBITMQ_USER", "u@x"),
            ("RABBITMQ_PASSWORD", "p:w/d"),
            ("SPAWN_WORKERS", "TRUE"),
            ("WORKER_CMD", "sleep 3"),
            ("WORKER_NETWORK", ""),
        ])
        .unwrap();
        assert_eq!(c.port, 8080);
        assert_eq!(c.rabbit.host, "broker.local");
        assert_eq!(c.rabbit.port, 5673);
        assert!(c.workers.enabled);
        assert_eq!(c.workers.cmd, vec!["sleep", "3"]);
        assert_eq!(c.workers.network, "");
        assert_eq!(
            c.rabbit.amqp_uri(),
            "amqp://u%40x:p%3Aw%2Fd@broker.local:5673/%2F?heartbeat=30&connection_timeout=5000"
        );
        assert_eq!(c.rabbit.display_target(), "broker.local:5673");
    }

    #[test]
    fn explicit_port_wins_and_spring_host_fallback() {
        let c = cfg(&[
            ("SPRING_RABBITMQ_HOST", "legacy:1"),
            ("RABBITMQ_PORT", "18472"),
        ])
        .unwrap();
        assert_eq!(c.rabbit.host, "legacy");
        assert_eq!(c.rabbit.port, 18472);
    }

    #[test]
    fn url_override_is_redacted() {
        let c = cfg(&[("RABBITMQ_URL", "amqp://a:secret@h:1/%2f?heartbeat=10")]).unwrap();
        assert_eq!(
            c.rabbit.amqp_uri(),
            "amqp://a:secret@h:1/%2f?heartbeat=10&connection_timeout=5000"
        );
        assert_eq!(c.rabbit.display_target(), "amqp://***@h:1/%2f?heartbeat=10");
    }

    #[test]
    fn invalid_values_are_errors() {
        assert!(cfg(&[("PORT", "eighty")]).is_err());
        assert!(cfg(&[("SPAWN_WORKERS", "maybe")]).is_err());
        assert!(cfg(&[("WORKER_POOL_SIZE", "0")]).is_err());
        assert!(cfg(&[("RABBITMQ_HOST", "h:notaport")]).is_err());
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let i = Duration::from_secs(1);
        let m = Duration::from_secs(30);
        assert_eq!(backoff_delay(i, m, 0), Duration::from_secs(1));
        assert_eq!(backoff_delay(i, m, 1), Duration::from_secs(2));
        assert_eq!(backoff_delay(i, m, 4), Duration::from_secs(16));
        assert_eq!(backoff_delay(i, m, 5), Duration::from_secs(30));
        assert_eq!(backoff_delay(i, m, 1000), Duration::from_secs(30));
    }
}
