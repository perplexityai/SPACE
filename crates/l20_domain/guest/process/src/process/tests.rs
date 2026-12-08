use super::{MAX_PROCESS_COMMAND_ARGS, MAX_PROCESS_COMMAND_BYTES, ProcessCommand, ProcessSignal};

#[test]
fn process_command_bounds_retained_argument_metadata() {
    ProcessCommand::new(vec![String::new(); MAX_PROCESS_COMMAND_ARGS + 1]).unwrap_err();
    ProcessCommand::new(vec!["x".repeat(MAX_PROCESS_COMMAND_BYTES)]).unwrap_err();
    ProcessCommand::new(vec!["x".repeat(MAX_PROCESS_COMMAND_BYTES - 1)]).unwrap();
}

#[test]
fn process_signal_rejects_values_outside_unix_range() {
    ProcessSignal::try_from_i32(1).unwrap();
    ProcessSignal::try_from_i32(64).unwrap();
    ProcessSignal::try_from_i32(0).unwrap_err();
    ProcessSignal::try_from_i32(-1).unwrap_err();
    ProcessSignal::try_from_i32(65).unwrap_err();
    ProcessSignal::try_from_i32(i32::MAX).unwrap_err();
}
