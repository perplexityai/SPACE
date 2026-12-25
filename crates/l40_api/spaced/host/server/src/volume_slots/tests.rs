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
