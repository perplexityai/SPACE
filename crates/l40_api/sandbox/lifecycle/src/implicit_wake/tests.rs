use super::*;

#[derive(Debug)]
#[allow(dead_code)] // Read only through `Debug`.
struct Refusal {
    code: &'static str,
    retryable: bool,
}

/// The caller reports the error as the implementation's own `Debug` writes
/// it, in either form.
#[test]
fn a_queue_error_formats_as_the_error_it_wraps() {
    let refusal = || Refusal {
        code: "internal",
        retryable: false,
    };
    let error = ImplicitWakeQueueError::new(refusal());
    assert_eq!(format!("{error:?}"), format!("{:?}", refusal()));
    assert_eq!(format!("{error:#?}"), format!("{:#?}", refusal()));
}
