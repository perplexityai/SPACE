use std::net::UdpSocket;
use std::sync::Arc;

use super::{Metric, MetricKind, MetricSink, MetricValue};

mod aggregation;

use aggregation::{Aggregator, FLUSH_INTERVAL};

const AGGREGATION_ENV: &str = "SPACE_DOGSTATSD_AGGREGATION";

pub(super) struct DatadogSink {
    socket: Arc<UdpSocket>,
    namespace: String,
    constant_tags: Vec<String>,
    aggregator: Option<Aggregator>,
}

impl DatadogSink {
    pub(super) fn from_env(namespace: String, constant_tags: Vec<String>) -> Option<Self> {
        let host = std::env::var("DD_AGENT_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = std::env::var("DD_DOGSTATSD_PORT")
            .ok()
            .and_then(|raw| raw.parse::<u16>().ok())
            .unwrap_or(8125);

        // Init failures disable all custom metrics for the process.
        // Log enough to tell "config missing" apart from "agent unreachable"
        // without crashing services on transient agent restarts.
        let socket = match UdpSocket::bind("0.0.0.0:0") {
            Ok(socket) => socket,
            Err(err) => {
                tracing::warn!(
                    %err,
                    "dogstatsd: failed to bind UDP socket; SPACE custom metrics disabled"
                );
                return None;
            }
        };
        if let Err(err) = socket.connect((host.as_str(), port)) {
            tracing::warn!(
                %err,
                dd_agent_host = %host,
                dd_dogstatsd_port = port,
                "dogstatsd: failed to connect to agent; SPACE custom metrics disabled"
            );
            return None;
        }

        let socket = Arc::new(socket);
        let aggregator = if aggregation_from_env() {
            match Aggregator::start(
                Arc::clone(&socket),
                &namespace,
                &constant_tags,
                FLUSH_INTERVAL,
            ) {
                Ok(aggregator) => Some(aggregator),
                Err(err) => {
                    tracing::warn!(
                        %err,
                        "dogstatsd: failed to start the flush thread; metrics are sent unaggregated"
                    );
                    None
                }
            }
        } else {
            None
        };

        tracing::info!(
            dd_agent_host = %host,
            dd_dogstatsd_port = port,
            aggregation = aggregator.is_some(),
            "dogstatsd: client initialized"
        );

        Some(Self {
            socket,
            namespace,
            constant_tags,
            aggregator,
        })
    }

    #[cfg(test)]
    pub(super) fn connected_to(
        address: std::net::SocketAddr,
        namespace: String,
        constant_tags: Vec<String>,
    ) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("bind DogStatsD test client");
        socket
            .connect(address)
            .expect("connect DogStatsD test client");
        Self {
            socket: Arc::new(socket),
            namespace,
            constant_tags,
            aggregator: None,
        }
    }

    #[cfg(test)]
    pub(super) fn aggregating_to(
        address: std::net::SocketAddr,
        namespace: String,
        constant_tags: Vec<String>,
        interval: std::time::Duration,
    ) -> Self {
        let mut sink = Self::connected_to(address, namespace, constant_tags);
        sink.aggregator = Some(
            Aggregator::start(
                Arc::clone(&sink.socket),
                &sink.namespace,
                &sink.constant_tags,
                interval,
            )
            .expect("start DogStatsD flush thread"),
        );
        sink
    }

    fn emit_dogstatsd(&self, name: &str, value: &str, kind: &str, tags: &[String]) {
        let metric_name = format!("{}.{}", self.namespace, name);
        let mut payload = format!("{metric_name}:{value}|{kind}");
        let mut all_tags = self.constant_tags.clone();
        all_tags.extend_from_slice(tags);
        if !all_tags.is_empty() {
            payload.push_str("|#");
            payload.push_str(&all_tags.join(","));
        }
        let _ = self.socket.send(payload.as_bytes());
    }
}

impl MetricSink for DatadogSink {
    fn label(&self) -> &'static str {
        "datadog"
    }

    fn emit(&self, metric: Metric<'_>) {
        if let Some(aggregator) = &self.aggregator
            && aggregator.record(metric.name, metric.kind, metric.value, metric.tags)
        {
            return;
        }
        self.emit_dogstatsd(
            metric.name,
            &dogstatsd_value(metric.value),
            dogstatsd_kind(metric.kind),
            metric.tags,
        );
    }

    fn shutdown(&self) {
        if let Some(aggregator) = &self.aggregator {
            aggregator.shutdown();
        }
    }
}

/// Unset, empty or unrecognized means off, the shipped behavior.
fn aggregation_from_env() -> bool {
    let raw = std::env::var(AGGREGATION_ENV).unwrap_or_default();
    if raw.trim().is_empty() {
        return false;
    }
    pplx_space_env_vars::parse_env_flag(&raw).unwrap_or_else(|| {
        tracing::warn!(
            value = %raw,
            "dogstatsd: unrecognized {AGGREGATION_ENV}; aggregation stays off"
        );
        false
    })
}

fn dogstatsd_kind(kind: MetricKind) -> &'static str {
    match kind {
        MetricKind::Counter => "c",
        MetricKind::Gauge => "g",
        MetricKind::Distribution => "d",
    }
}

fn dogstatsd_value(value: MetricValue) -> String {
    match value {
        MetricValue::Unsigned(value) => value.to_string(),
        MetricValue::Float(value) => format!("{value:.3}"),
    }
}

#[cfg(test)]
mod tests;
