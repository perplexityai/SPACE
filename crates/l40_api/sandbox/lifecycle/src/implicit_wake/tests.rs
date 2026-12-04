use super::*;

/// The caller reports the error as the implementation's own `Debug` writes
/// it, in either form.
#[test]
fn a_queue_error_formats_as_the_error_it_wraps() {
    let refusal = ("internal", false);
    let error = ImplicitWakeQueueError::new(refusal);
    assert_eq!(format!("{error:?}"), format!("{refusal:?}"));
    assert_eq!(format!("{error:#?}"), format!("{refusal:#?}"));
}
