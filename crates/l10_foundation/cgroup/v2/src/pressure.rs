//! Parses pressure stall information (PSI) files such as `cpu.pressure`,
//! `memory.pressure`, `io.pressure` and `/proc/pressure/cpu`.

/// The first `avg10` value that parses as an `f64` on the first `some` line.
/// `None` when there is no such line or value, or when the value is not
/// finite or is negative.
pub fn parse_psi_some_avg10(content: &str) -> Option<f64> {
    let line = content
        .lines()
        .find(|line| line.split_whitespace().next() == Some("some"))?;
    let avg10: f64 = line.split_whitespace().find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        (name == "avg10").then(|| value.parse().ok()).flatten()
    })?;
    (avg10.is_finite() && avg10 >= 0.0).then_some(avg10)
}

/// One average from a PSI file line such as
/// `some avg10=1.50 avg60=0.20 avg300=0.00 total=12345`.
/// Reads the first line whose first word is `kind` and returns its first
/// `field` value that parses as an `f64`, without a range check; `None` when
/// there is no such line or value.
pub fn psi_average(content: &str, kind: &str, field: &str) -> Option<f64> {
    let line = content
        .lines()
        .find(|line| line.split_whitespace().next() == Some(kind))?;
    line.split_whitespace().find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        (name == field).then(|| value.parse().ok()).flatten()
    })
}
