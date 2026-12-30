//! The one place that negates a result or an errno. Not from upstream.

/// The errno of the negative result `res`. `i32::MIN`, which has no negation,
/// gives `i32::MAX`.
pub(crate) fn errno_of(res: i32) -> i32 {
    res.checked_neg().unwrap_or(i32::MAX)
}

/// The result that carries `errno`: its negation. `i32::MIN` stays as it is,
/// so that the result is negative.
pub(crate) fn result_of(errno: i32) -> i32 {
    errno.checked_neg().unwrap_or(i32::MIN)
}
