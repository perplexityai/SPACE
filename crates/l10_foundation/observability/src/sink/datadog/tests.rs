use std::net::UdpSocket;
use std::time::Duration;

use super::aggregation::{MAX_DATAGRAM_BYTES, MAX_PENDING_PER_SHARD, SHARDS};
use super::{DatadogSink, dogstatsd_kind, dogstatsd_value};
use crate::sink::{Metric, MetricKind, MetricSink, MetricUnit, MetricValue};

const NO_PERIODIC_FLUSH: Duration = Duration::from_secs(3600);

#[test]
fn dogstatsd_values_preserve_existing_formatting() {
    assert_eq!(dogstatsd_value(MetricValue::Unsigned(7)), "7");
    assert_eq!(dogstatsd_value(MetricValue::Float(12.3456)), "12.346");
}

#[test]
fn distributions_use_dogstatsd_distribution_type() {
    assert_eq!(dogstatsd_kind(MetricKind::Distribution), "d");
}

struct Receiver {
    socket: UdpSocket,
}

impl Receiver {
    fn start() -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").expect("bind DogStatsD receiver");
        // Bounds a failing run only; a passing one never waits for it.
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set DogStatsD receive timeout");
        Self { socket }
    }

    fn sink(&self, constant_tags: &[&str], interval: Duration) -> DatadogSink {
        DatadogSink::aggregating_to(
            self.socket.local_addr().expect("read DogStatsD address"),
            "space".to_string(),
            constant_tags.iter().map(|tag| (*tag).to_string()).collect(),
            interval,
        )
    }

    fn datagram(&self) -> String {
        let mut buffer = vec![0_u8; 65_536];
        let size = self
            .socket
            .recv(&mut buffer)
            .expect("receive DogStatsD datagram");
        String::from_utf8(buffer[..size].to_vec()).expect("DogStatsD datagram is UTF-8")
    }

    /// Shuts the sink down, then emits a sentinel that shutdown routes to the
    /// direct path, so everything before it is the flush.
    fn shut_down(&self, sink: &DatadogSink) -> Vec<String> {
        sink.shutdown();
        emit(
            sink,
            MetricKind::Counter,
            "sentinel",
            MetricValue::Unsigned(1),
            &[],
        );
        std::iter::repeat_with(|| self.datagram())
            .take_while(|datagram| !datagram.starts_with("space.sentinel:"))
            .collect()
    }
}

fn emit(sink: &DatadogSink, kind: MetricKind, name: &str, value: MetricValue, tags: &[&str]) {
    let tags: Vec<String> = tags.iter().map(|tag| (*tag).to_string()).collect();
    sink.emit(Metric {
        name,
        kind,
        unit: MetricUnit::Inferred,
        value,
        tags: &tags,
    });
}

fn sorted_lines(datagrams: &[String]) -> Vec<&str> {
    let mut lines: Vec<_> = datagrams
        .iter()
        .flat_map(|datagram| datagram.lines())
        .collect();
    lines.sort_unstable();
    lines
}

#[test]
fn aggregation_sends_one_line_per_series_with_direct_path_tags() {
    use MetricKind::{Counter, Distribution, Gauge};
    use MetricValue::{Float, Unsigned};

    let receiver = Receiver::start();
    let sink = receiver.sink(&["env:test", "service:svc"], NO_PERIODIC_FLUSH);
    emit(&sink, Counter, "requests", Unsigned(2), &["b:2", "a:1"]);
    emit(&sink, Counter, "requests", Unsigned(3), &["b:2", "a:1"]);
    emit(&sink, Counter, "requests", Unsigned(5), &["a:1", "b:2"]);
    emit(&sink, Gauge, "depth", Float(1.0), &[]);
    emit(&sink, Gauge, "depth", Float(4.5), &[]);
    emit(&sink, Counter, "depth", Unsigned(7), &[]);
    for value in [1.0, 2.5, 1.0] {
        emit(&sink, Distribution, "latency", Float(value), &["route:x"]);
    }

    let datagrams = receiver.shut_down(&sink);
    assert_eq!(datagrams.len(), 1, "{datagrams:?}");
    assert_eq!(
        sorted_lines(&datagrams),
        [
            "space.depth:4.500|g|#env:test,service:svc",
            "space.depth:7|c|#env:test,service:svc",
            "space.latency:1.000:2.500:1.000|d|#env:test,service:svc,route:x",
            "space.requests:5|c|#env:test,service:svc,a:1,b:2",
            "space.requests:5|c|#env:test,service:svc,b:2,a:1",
        ]
    );
}

#[test]
fn packing_fills_datagrams_without_splitting_a_line() {
    let receiver = Receiver::start();

    // Three lines and their two newlines fill a datagram exactly; two lines
    // of half the limit miss it by their newline.
    let third = (MAX_DATAGRAM_BYTES - 2) / 3;
    let half = MAX_DATAGRAM_BYTES / 2;
    for (line_len, lines, expected) in [
        (third, 4, vec![third, MAX_DATAGRAM_BYTES]),
        (half, 2, vec![half, half]),
    ] {
        let sink = receiver.sink(&[], NO_PERIODIC_FLUSH);
        for index in 0..lines {
            let name = format!("{index}{}", "x".repeat(line_len - "space.0:1|c".len()));
            emit(
                &sink,
                MetricKind::Counter,
                &name,
                MetricValue::Unsigned(1),
                &[],
            );
        }
        let datagrams = receiver.shut_down(&sink);
        let mut sizes: Vec<_> = datagrams.iter().map(String::len).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, expected, "{line_len}-byte lines");
        assert_eq!(sorted_lines(&datagrams).len(), lines);
    }

    // A line longer than the limit goes out alone and whole, as on the direct path.
    let sink = receiver.sink(&[], NO_PERIODIC_FLUSH);
    let huge_tag = format!("t:{}", "y".repeat(MAX_DATAGRAM_BYTES));
    emit(
        &sink,
        MetricKind::Counter,
        "huge",
        MetricValue::Unsigned(1),
        &[&huge_tag],
    );
    emit(
        &sink,
        MetricKind::Counter,
        "small",
        MetricValue::Unsigned(1),
        &[],
    );
    let mut datagrams = receiver.shut_down(&sink);
    datagrams.sort_unstable();
    assert_eq!(
        datagrams,
        [
            format!("space.huge:1|c|#{huge_tag}"),
            "space.small:1|c".to_string()
        ]
    );

    // Samples that overflow one line become several complete lines, in order.
    // Every sample is `:NNN.000`, so one row's lines can end exactly on the
    // limit and the other's would end one byte past it.
    let fixed = "space.wide".len() + "|d|#t:".len();
    let samples: Vec<_> = (100..400).map(f64::from).collect();
    for overshoot in [0, 1] {
        let padding = (7_000..)
            .find(|padding| (MAX_DATAGRAM_BYTES + overshoot - fixed - padding).is_multiple_of(8))
            .expect("a padding");
        let wide_tag = format!("t:{}", "z".repeat(padding));
        let sink = receiver.sink(&[], NO_PERIODIC_FLUSH);
        for sample in &samples {
            emit(
                &sink,
                MetricKind::Distribution,
                "wide",
                MetricValue::Float(*sample),
                &[&wide_tag],
            );
        }
        let datagrams = receiver.shut_down(&sink);
        let suffix = format!("|d|#{wide_tag}");
        let mut received = Vec::new();
        for line in datagrams.iter().flat_map(|datagram| datagram.lines()) {
            let values = line
                .strip_prefix("space.wide:")
                .and_then(|line| line.strip_suffix(&suffix))
                .expect("a complete distribution line");
            received.extend(
                values
                    .split(':')
                    .map(|value| value.parse::<f64>().expect("sample")),
            );
        }
        let longest = datagrams
            .iter()
            .flat_map(|datagram| datagram.lines())
            .map(str::len)
            .max();
        let fullest = fixed + padding + (MAX_DATAGRAM_BYTES - fixed - padding) / 8 * 8;
        assert_eq!(longest, Some(fullest), "overshoot {overshoot}");
        assert_eq!(received, samples, "overshoot {overshoot}");
    }
}

/// Without a shutdown, data leaves on the interval or when a shard fills.
#[test]
fn held_metrics_leave_without_shutdown() {
    let receiver = Receiver::start();

    let sink = receiver.sink(&[], Duration::from_millis(10));
    emit(
        &sink,
        MetricKind::Counter,
        "tick",
        MetricValue::Unsigned(1),
        &[],
    );
    assert_eq!(receiver.datagram(), "space.tick:1|c");
    drop(sink);

    let sink = receiver.sink(&[], NO_PERIODIC_FLUSH);
    // A second round, once the first has arrived, must flush again.
    let samples: Vec<_> = (0..MAX_PENDING_PER_SHARD)
        .map(|sample| sample as f64)
        .collect();
    for round in 0..2 {
        for sample in &samples {
            emit(
                &sink,
                MetricKind::Distribution,
                "hot",
                MetricValue::Float(*sample),
                &[],
            );
        }
        let mut received = Vec::new();
        while received.len() < samples.len() {
            for line in receiver.datagram().lines() {
                let values = line
                    .strip_prefix("space.hot:")
                    .and_then(|line| line.strip_suffix("|d"))
                    .expect("a hot distribution line");
                received.extend(
                    values
                        .split(':')
                        .map(|value| value.parse::<f64>().expect("sample")),
                );
            }
        }
        assert_eq!(received, samples, "round {round}");
    }
    drop(sink);

    // Every shard holding fewer than the bound is impossible with this many series.
    let sink = receiver.sink(&[], NO_PERIODIC_FLUSH);
    for series in 0..MAX_PENDING_PER_SHARD * SHARDS {
        emit(
            &sink,
            MetricKind::Counter,
            &format!("s{series}"),
            MetricValue::Unsigned(1),
            &[],
        );
    }
    assert!(receiver.datagram().starts_with("space.s"));
}
