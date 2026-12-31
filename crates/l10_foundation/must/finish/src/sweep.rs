//! The drop sweep: one test that drops a guarded call at every point.
//!
//! Each point runs in a process of its own, the test binary started again for
//! one test, so that a policy that ends the process can be seen by its exit
//! code. Declare a sweep with [`crate::drop_sweep!`].

use std::fmt;
use std::future::Future;
use std::io::{Read as _, Write as _};
use std::pin::pin;
use std::process::{Command, Stdio};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

const POINT: &str = "MUST_FINISH_SWEEP";
const DROPPING: &str = "drop sweep: dropping";
const SURVIVED: &str = "drop sweep: survived";
/// A call that is still pending after this many polls has no end here.
const POLL_LIMIT: u32 = 1000;
const CHILD_LIMIT: Duration = Duration::from_secs(30);

/// Where a call is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cancel {
    /// Before its first poll.
    Unpolled,
    /// Pending, after this many polls.
    Pending(u32),
    /// After it was ready: the control, at which nothing may happen.
    Completed,
}

impl Cancel {
    fn parse(text: &str) -> Self {
        match text {
            "unpolled" => Self::Unpolled,
            "completed" => Self::Completed,
            other => Self::Pending(other.parse().expect("a sweep point")),
        }
    }
}

impl fmt::Display for Cancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unpolled => f.write_str("unpolled"),
            Self::Pending(polls) => write!(f, "{polls}"),
            Self::Completed => f.write_str("completed"),
        }
    }
}

/// Polls `future` up to `cancel`, drops it there and gives the number of polls.
/// `advance` gets the number of polls so far and runs before the next one, to
/// let the call go on. Enter a runtime before this if the call needs one.
///
/// # Panics
///
/// If the call is ready before a [`Cancel::Pending`] point, or never is.
pub fn cancel_at<F: Future>(future: F, cancel: Cancel, mut advance: impl FnMut(u32)) -> u32 {
    let mut polls = 0;
    {
        let mut future = pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            match cancel {
                Cancel::Unpolled => break,
                Cancel::Pending(at) if polls == at => break,
                _ => {}
            }
            if polls > 0 {
                advance(polls);
            }
            polls += 1;
            assert!(polls <= POLL_LIMIT, "the call has no end");
            if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
                assert_eq!(cancel, Cancel::Completed, "ready after {polls} polls");
                drop(output);
                break;
            }
        }
        say(&format!("{DROPPING} {cancel} after {polls}"));
        // The future is dropped here.
    }
    polls
}

/// The exit code a sweep expects of the case at each unfinished point: one code
/// for every point, or a function of the point.
pub trait Expected {
    fn exit_at(&self, point: Cancel) -> i32;
}

impl Expected for i32 {
    fn exit_at(&self, _: Cancel) -> i32 {
        *self
    }
}

impl<F: Fn(Cancel) -> i32> Expected for F {
    fn exit_at(&self, point: Cancel) -> i32 {
        self(point)
    }
}

/// Runs the sweep of the test `name`. [`crate::drop_sweep!`] calls this.
///
/// `case` builds the call and gives it to [`cancel_at`]. A drop at an
/// unfinished point must end the process of the case with the code that
/// `dropped_exit` gives for that point. Where it is 0, for a point at which the
/// policy does not end the process, the case asserts what was done after
/// `cancel_at` returns. A completed call must exit with 0.
pub fn run(name: &str, dropped_exit: impl Expected, case: impl FnOnce(Cancel) -> u32) {
    // libtest names a test without the name of its crate.
    let name = name.split_once("::").map_or(name, |(_, test)| test);
    if let Ok(point) = std::env::var(POINT) {
        let cancel = Cancel::parse(&point);
        let polls = case(cancel);
        say(&format!("{SURVIVED} {cancel} after {polls}"));
        return;
    }
    let polls = expect(name, Cancel::Completed, 0);
    let mut points = vec![Cancel::Unpolled];
    points.extend((1..polls).map(Cancel::Pending));
    for point in &points {
        expect(name, *point, dropped_exit.exit_at(*point));
    }
    let points: Vec<String> = points.iter().map(Cancel::to_string).collect();
    say(&format!(
        "drop sweep passed: {name}: dropped at {} and completed",
        points.join(", ")
    ));
}

/// Runs one point in a child, judges it and gives the polls it made.
fn expect(name: &str, cancel: Cancel, code: i32) -> u32 {
    assert!(
        code != 101,
        "drop sweep: {name}: 101 is how a failed test exits, so it cannot show that a policy ran"
    );
    let mut child = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env(POINT, cancel.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the child");
    // Read while the child runs: one that fills the pipe would never exit.
    let mut pipe = child.stderr.take().expect("the child's stderr");
    let reader = std::thread::spawn(move || {
        let mut stderr = String::new();
        pipe.read_to_string(&mut stderr)
            .expect("read the child's stderr");
        stderr
    });
    let limit = Instant::now() + CHILD_LIMIT;
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for the child") {
            break status;
        }
        if Instant::now() > limit {
            child.kill().expect("end the child");
            child.wait().expect("reap the child");
            assert!(
                Instant::now() <= limit,
                "drop sweep: {name}: the point {cancel} did not end"
            );
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let stderr = reader.join().expect("the reader of the child's stderr");
    let failure = |why: &str| {
        format!(
            "drop sweep: {name}: dropped at {cancel}: {why}: expected exit {code}, got {status}\n{stderr}"
        )
    };
    let polls = stderr
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{DROPPING} {cancel} after ")))
        .and_then(|polls| polls.parse().ok());
    // Without the line the exit did not come from the drop.
    assert!(
        polls.is_some(),
        "{}",
        failure("the child never reached its drop")
    );
    assert!(status.code() == Some(code), "{}", failure("wrong exit"));
    assert!(
        code != 0 || stderr.contains(&format!("{SURVIVED} {cancel} after ")),
        "{}",
        failure("the case did not return")
    );
    polls.unwrap_or_default()
}

fn say(line: &str) {
    writeln!(std::io::stderr(), "{line}").expect("write the sweep's line");
}

/// Declares the drop sweep test of one policy, as `cargo arch` asks for.
///
/// ```ignore
/// pplx_space_must_finish::drop_sweep! {
///     policy: ReleaseLease,
///     test: a_dropped_renewal_releases_the_lease,
///     // or `|point| if point == Cancel::Unpolled { 0 } else { 75 }`
///     dropped_exit: 0,
///     case: |cancel| { /* build, `cancel_at`, assert */ },
/// }
/// ```
#[macro_export]
macro_rules! drop_sweep {
    (
        policy: $policy:ty,
        test: $test:ident,
        dropped_exit: $code:expr,
        case: $case:expr $(,)?
    ) => {
        #[test]
        fn $test() {
            // The policy named here must be a type.
            let _: ::core::option::Option<$policy> = ::core::option::Option::None;
            $crate::sweep::run(
                ::core::concat!(::core::module_path!(), "::", ::core::stringify!($test)),
                $code,
                $case,
            );
        }
    };
}
