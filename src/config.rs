use std::env;

/// Runtime configuration. Mirrors the Spring Boot properties of the Java service:
/// `--port=<n>` / `PORT` (default 8080) and `--spring.rabbitmq.host=<host>` /
/// `SPRING_RABBITMQ_HOST` / `RABBITMQ_HOST` (default `rabbitmq`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub port: u16,
    pub rabbitmq_host: String,
    pub rabbitmq_port: u16,
    pub rabbitmq_username: String,
    pub rabbitmq_password: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: 8080,
            rabbitmq_host: "rabbitmq".into(),
            rabbitmq_port: 5672,
            rabbitmq_username: "guest".into(),
            rabbitmq_password: "guest".into(),
        }
    }
}

impl Config {
    pub fn from_env_and_args() -> Result<Self, String> {
        let env_lookup = |key: &str| env::var(key).ok();
        Self::from_sources(env_lookup, env::args().skip(1))
    }

    /// Builds a config from an environment lookup and command-line arguments.
    /// Command-line arguments take precedence over environment variables.
    pub fn from_sources<E, A>(env_lookup: E, args: A) -> Result<Self, String>
    where
        E: Fn(&str) -> Option<String>,
        A: IntoIterator<Item = String>,
    {
        let mut cfg = Config::default();
        let first = |keys: &[&str]| keys.iter().find_map(|k| env_lookup(k));

        if let Some(v) = first(&["PORT", "SERVER_PORT"]) {
            cfg.port = parse_port(&v)?;
        }
        if let Some(v) = first(&["SPRING_RABBITMQ_HOST", "RABBITMQ_HOST"]) {
            cfg.rabbitmq_host = v;
        }
        if let Some(v) = env_lookup("SPRING_RABBITMQ_PORT") {
            cfg.rabbitmq_port = parse_port(&v)?;
        } else if let Some(port) = env_lookup("RABBITMQ_PORT").and_then(|v| v.trim().parse().ok()) {
            // Non-numeric values (e.g. Kubernetes service links such as
            // `tcp://10.0.0.1:5672`) are ignored.
            cfg.rabbitmq_port = port;
        }
        if let Some(v) = first(&["SPRING_RABBITMQ_USERNAME", "RABBITMQ_USERNAME"]) {
            cfg.rabbitmq_username = v;
        }
        if let Some(v) = first(&["SPRING_RABBITMQ_PASSWORD", "RABBITMQ_PASSWORD"]) {
            cfg.rabbitmq_password = v;
        }

        for arg in args {
            let Some((key, value)) = arg.strip_prefix("--").and_then(|a| a.split_once('=')) else {
                continue;
            };
            match key {
                "port" | "server.port" => cfg.port = parse_port(value)?,
                "spring.rabbitmq.host" => cfg.rabbitmq_host = value.to_string(),
                "spring.rabbitmq.port" => cfg.rabbitmq_port = parse_port(value)?,
                "spring.rabbitmq.username" => cfg.rabbitmq_username = value.to_string(),
                "spring.rabbitmq.password" => cfg.rabbitmq_password = value.to_string(),
                _ => {}
            }
        }
        Ok(cfg)
    }
}

fn parse_port(v: &str) -> Result<u16, String> {
    v.trim().parse().map_err(|_| format!("invalid port: {v:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(env: &[(&str, &str)], args: &[&str]) -> Result<Config, String> {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_sources(|k| env.get(k).cloned(), args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn defaults_match_java_application_properties() {
        let c = cfg(&[], &[]).unwrap();
        assert_eq!(c.port, 8080);
        assert_eq!(c.rabbitmq_host, "rabbitmq");
    }

    #[test]
    fn args_override_env() {
        let c = cfg(
            &[("PORT", "9000"), ("RABBITMQ_HOST", "envhost")],
            &[
                "--port=80",
                "--spring.rabbitmq.host=arghost",
                "--ignored=x",
                "positional",
            ],
        )
        .unwrap();
        assert_eq!(c.port, 80);
        assert_eq!(c.rabbitmq_host, "arghost");
    }

    #[test]
    fn env_is_used_without_args() {
        let c = cfg(&[("PORT", "81"), ("SPRING_RABBITMQ_HOST", "mq")], &[]).unwrap();
        assert_eq!(c.port, 81);
        assert_eq!(c.rabbitmq_host, "mq");
    }

    #[test]
    fn invalid_port_is_an_error() {
        assert!(cfg(&[], &["--port=abc"]).is_err());
    }

    #[test]
    fn kubernetes_service_link_port_is_ignored() {
        let env = |k: &str| (k == "RABBITMQ_PORT").then(|| "tcp://10.96.12.34:5672".to_string());
        let c = Config::from_sources(env, std::iter::empty()).unwrap();
        assert_eq!(c.rabbitmq_port, 5672);
        let c = Config::from_sources(env, ["--spring.rabbitmq.port=5673".to_string()]).unwrap();
        assert_eq!(c.rabbitmq_port, 5673);
        let env = |k: &str| (k == "RABBITMQ_PORT").then(|| " 5674\n".to_string());
        assert_eq!(
            Config::from_sources(env, std::iter::empty())
                .unwrap()
                .rabbitmq_port,
            5674
        );
    }
}
