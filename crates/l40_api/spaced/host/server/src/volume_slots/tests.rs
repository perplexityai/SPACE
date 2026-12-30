use super::*;

#[test]
fn questions_over_the_limit_are_refused_until_the_window_has_passed() {
    let questions = SlotQuestions::default();
    let start = Instant::now();
    for taken in 0..SLOT_QUESTION_LIMIT {
        assert!(questions.admit(start), "question {taken} is in the limit");
    }
    assert!(!questions.admit(start));
    let end_of_window = start + SLOT_QUESTION_WINDOW;
    assert!(!questions.admit(end_of_window - Duration::from_millis(1)));

    // The two refused questions took no place in the next window.
    for taken in 0..SLOT_QUESTION_LIMIT {
        assert!(
            questions.admit(end_of_window),
            "question {taken} of the next window is in the limit"
        );
    }
    assert!(!questions.admit(end_of_window));
}

/// Two tasks read the clock before the lock, and the later instant locks first
/// and begins a new window. A question with the earlier instant gets no more
/// than the limit inside one second.
#[test]
fn no_order_of_instants_takes_more_than_the_limit_in_one_second() {
    let questions = SlotQuestions::default();
    let taken = |now: Instant, asked: usize| (0..asked).filter(|_| questions.admit(now)).count();
    let start = Instant::now();
    assert_eq!(taken(start, 32), 32);
    assert!(questions.admit(start + Duration::from_secs(1)));
    let stale = start + Duration::from_secs(1) - Duration::from_micros(1);
    let more = taken(stale, 40);
    assert_eq!(more, 0, "{} questions taken inside one second", 32 + more);
}

/// An instant read before the lock can be older than one that another question
/// has already put in the queue.
#[test]
fn the_clock_of_a_question_is_read_under_the_lock() {
    let questions = SlotQuestions::default();
    assert!(questions.admit_by(|| {
        assert!(matches!(
            questions.arrivals.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        Instant::now()
    }));
}
