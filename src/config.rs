//! Runtime configuration matching Spring Boot conventions.
//!
//! - Port: `--port=N`, env `PORT` / `port`, default `8080` (Docker uses `--port=80`)
//! - RabbitMQ host: `--spring.rabbitmq.host=H`, env `SPRING_RABBITMQ_HOST` /
//!   `spring.rabbitmq.host`, default `rabbitmq`

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub rabbitmq_host: String,
    pub rabbitmq_user: String,
    pub rabbitmq_password: String,
    pub rabbitmq_port: u16,
}

impl Config {
    pub fn from_env_and_args() -> Self {
        let mut port: u16 = env_u16(&["PORT", "port"]).unwrap_or(8080);
        let mut rabbitmq_host = env_string(&["SPRING_RABBITMQ_HOST", "spring.rabbitmq.host"])
            .unwrap_or_else(|| "rabbitmq".to_string());
        let rabbitmq_user =
            env_string(&["SPRING_RABBITMQ_USERNAME", "spring.rabbitmq.username"])
                .unwrap_or_else(|| "guest".to_string());
        let rabbitmq_password =
            env_string(&["SPRING_RABBITMQ_PASSWORD", "spring.rabbitmq.password"])
                .unwrap_or_else(|| "guest".to_string());
        let rabbitmq_port = env_u16(&["SPRING_RABBITMQ_PORT", "spring.rabbitmq.port"]).unwrap_or(5672);

        for arg in std::env::args().skip(1) {
            if let Some(v) = arg.strip_prefix("--port=") {
                if let Ok(p) = v.parse() {
                    port = p;
                }
            } else if let Some(v) = arg.strip_prefix("--spring.rabbitmq.host=") {
                rabbitmq_host = v.to_string();
            }
        }

        Self {
            port,
            rabbitmq_host,
            rabbitmq_user,
            rabbitmq_password,
            rabbitmq_port,
        }
    }

    pub fn amqp_uri(&self) -> String {
        format!(
            "amqp://{}:{}@{}:{}/%2f",
            self.rabbitmq_user, self.rabbitmq_password, self.rabbitmq_host, self.rabbitmq_port
        )
    }
}

fn env_string(keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|k| std::env::var(k).ok())
        .filter(|v| !v.is_empty())
}

fn env_u16(keys: &[&str]) -> Option<u16> {
    env_string(keys).and_then(|v| v.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn amqp_uri_format() {
        let cfg = Config {
            port: 80,
            rabbitmq_host: "rabbitmq".into(),
            rabbitmq_user: "guest".into(),
            rabbitmq_password: "guest".into(),
            rabbitmq_port: 5672,
        };
        assert_eq!(cfg.amqp_uri(), "amqp://guest:guest@rabbitmq:5672/%2f");
    }
}
