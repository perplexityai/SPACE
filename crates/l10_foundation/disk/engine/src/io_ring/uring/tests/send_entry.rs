//! Tests of the rule that queues one entry. None of them makes a ring: the
//! push and the submit are closures on a queue that the test writes.

use std::collections::VecDeque;
use std::io;

use crate::io_ring::uring::push_or_submit;

/// A submission queue with `room` places, and the answers that the kernel
/// gives to each submit, in their order.
struct Queue {
    room: usize,
    queued: usize,
    pushes: usize,
    submits: usize,
    answers: VecDeque<io::Result<usize>>,
}

impl Queue {
    /// A queue of two places that is full.
    fn full(answers: impl IntoIterator<Item = io::Result<usize>>) -> Self {
        Self {
            room: 2,
            queued: 2,
            pushes: 0,
            submits: 0,
            answers: answers.into_iter().collect(),
        }
    }

    fn push(&mut self) -> bool {
        self.pushes += 1;
        let pushed = self.queued < self.room;
        self.queued += usize::from(pushed);
        pushed
    }

    fn submit(&mut self) -> io::Result<usize> {
        self.submits += 1;
        let Some(answer) = self.answers.pop_front() else {
            // A submit that the test did not write an answer for: the rule
            // gets an error, and the counts of the test show the call.
            return Err(io::Error::other("the test has no answer left"));
        };
        let taken = answer?;
        self.queued -= taken;
        Ok(taken)
    }

    /// Queues one entry by the rule under test.
    fn send(&mut self) -> io::Result<()> {
        push_or_submit(self, Self::push, Self::submit)
    }

    /// The pushes, the submits and the entries in the queue.
    fn counts(&self) -> (usize, usize, usize) {
        (self.pushes, self.submits, self.queued)
    }
}

fn errno(code: i32) -> io::Result<usize> {
    Err(io::Error::from_raw_os_error(code))
}

#[test]
fn a_full_queue_is_submitted_and_the_push_is_tried_again() {
    let mut queue = Queue::full([Ok(2)]);
    queue.send().expect("the entry is queued");
    assert_eq!(queue.counts(), (2, 1, 1));

    // A queue with room takes the entry with no submit.
    queue.send().expect("the entry is queued");
    assert_eq!(queue.counts(), (3, 1, 2));
}

#[test]
fn eintr_from_submit_is_tried_again() {
    let interrupted = || errno(libc::EINTR);
    let mut queue = Queue::full([interrupted(), interrupted(), Ok(1)]);
    queue.send().expect("the entry is queued");
    assert_eq!(queue.counts(), (2, 3, 2));
}

#[test]
fn another_submit_error_is_returned_and_nothing_is_queued() {
    let mut queue = Queue::full([errno(libc::EBUSY)]);
    let refused = queue.send().err().and_then(|err| err.raw_os_error());
    assert_eq!(refused, Some(libc::EBUSY));
    assert_eq!(queue.counts(), (1, 1, 2));
}

#[test]
fn a_submit_that_takes_nothing_from_a_full_queue_is_an_error() {
    let mut queue = Queue::full([Ok(0)]);
    let refused = queue.send().err().map(|err| err.to_string());
    let text = "the kernel took no entry from a full submission queue";
    assert_eq!(refused.as_deref(), Some(text));
    assert_eq!(queue.counts(), (1, 1, 2));
}
