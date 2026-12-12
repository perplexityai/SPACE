#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    space_fuzz::exercise_slot_dhcp(bytes);
});
