//! The guard and the sweep over a future made for the test, with a drop that
//! can be seen.

use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use crate::sweep::{Cancel, cancel_at};
use crate::{Guarded, Policy, drop_sweep};

/// Counts its runs.
#[derive(Clone, Default)]
struct Count(Arc<AtomicUsize>);

impl Count {
    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Policy for Count {
    fn dropped_unfinished(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Ends the process with 7.
struct Exit;

impl Policy for Exit {
    fn dropped_unfinished(&mut self) {
        std::process::exit(7);
    }
}

/// A safe end until the call has begun, then ends the process with 7.
struct ExitOnceBegun(Arc<AtomicUsize>);

impl Policy for ExitOnceBegun {
    fn dropped_unfinished(&mut self) {
        if self.0.load(Ordering::SeqCst) > 0 {
            std::process::exit(7);
        }
    }
}

/// Ready at its third poll.
fn three_polls() -> impl Future<Output = ()> {
    let mut left = 2;
    poll_fn(move |_| {
        if left == 0 {
            return Poll::Ready(());
        }
        left -= 1;
        Poll::Pending
    })
}

drop_sweep! {
    policy: Count,
    test: a_count_runs_at_every_unfinished_drop_only,
    dropped_exit: 0,
    case: |cancel| {
        let count = Count::default();
        let call = Guarded::new(count.clone(), three_polls());
        let polls = cancel_at(call, cancel, |_| {});
        assert_eq!(count.get(), usize::from(cancel != Cancel::Completed));
        polls
    },
}

drop_sweep! {
    policy: Exit,
    test: an_exit_is_seen_at_every_unfinished_drop,
    dropped_exit: 7,
    case: |cancel| cancel_at(Guarded::new(Exit, three_polls()), cancel, |_| {}),
}

drop_sweep! {
    policy: ExitOnceBegun,
    test: a_sweep_takes_an_outcome_for_each_point,
    dropped_exit: |point| if point == Cancel::Unpolled { 0 } else { 7 },
    case: |cancel| {
        let begun = Arc::new(AtomicUsize::new(0));
        let inner = Arc::clone(&begun);
        let call = Guarded::new(ExitOnceBegun(begun), async move {
            inner.fetch_add(1, Ordering::SeqCst);
            three_polls().await;
        });
        cancel_at(call, cancel, |_| {})
    },
}

/// The control: a call that holds nothing has no policy to run.
#[test]
fn a_call_that_holds_nothing_stays_quiet() {
    for cancel in [Cancel::Unpolled, Cancel::Pending(1), Cancel::Completed] {
        cancel_at(three_polls(), cancel, |_| {});
    }
}

#[test]
fn a_panic_of_a_poll_runs_the_policy_at_the_drop() {
    let count = Count::default();
    let call = Guarded::new(count.clone(), poll_fn(|_| -> Poll<()> { panic!("poll") }));
    let polled = catch_unwind(AssertUnwindSafe(|| {
        let mut call = pin!(call);
        call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    }));
    polled.expect_err("the poll panics");
    assert_eq!(count.get(), 1);
}

/// A sweep must fail for a call whose guard is let go too early.
#[test]
fn a_sweep_fails_when_a_drop_is_silent() {
    let sweep = || {
        crate::sweep::run(
            concat!(module_path!(), "::a_sweep_fails_when_a_drop_is_silent"),
            7,
            |cancel| {
                // Guarded until the first poll, as a guard in `self` that the
                // call lets go on its way.
                let mut call = Guarded::new(Exit, three_polls());
                let unguarded = poll_fn(move |cx| {
                    call.guard.finish();
                    call.future.as_mut().poll(cx)
                });
                cancel_at(unguarded, cancel, |_| {})
            },
        );
    };
    // In a child the case has to return, or end the process.
    if std::env::var_os("MUST_FINISH_SWEEP").is_some() {
        return sweep();
    }
    let failure = catch_unwind(sweep).expect_err("the sweep must fail");
    let failure = failure.downcast_ref::<String>().expect("a message");
    assert!(
        failure.contains("dropped at 1: wrong exit: expected exit 7, got exit status: 0"),
        "{failure}"
    );
}

drop_sweep! {
    policy: Exit,
    test: a_case_may_write_more_than_a_pipe_holds,
    dropped_exit: 7,
    case: |cancel| {
        let mut noise = vec![b'.'; 1 << 20];
        noise.push(b'\n');
        std::io::Write::write_all(&mut std::io::stderr(), &noise).expect("write");
        cancel_at(Guarded::new(Exit, three_polls()), cancel, |_| {})
    },
}

/// libtest exits 101 for a failed case, so no policy can be told by it.
#[test]
fn a_sweep_does_not_take_a_failed_case_for_a_policy() {
    let sweep = || {
        crate::sweep::run(
            concat!(
                module_path!(),
                "::a_sweep_does_not_take_a_failed_case_for_a_policy"
            ),
            101,
            |cancel| {
                let polls = cancel_at(three_polls(), cancel, |_| {});
                assert_eq!(cancel, Cancel::Completed, "nothing ended the process");
                polls
            },
        );
    };
    if std::env::var_os("MUST_FINISH_SWEEP").is_some() {
        return sweep();
    }
    catch_unwind(sweep).expect_err("the sweep must fail");
}
