use super::*;

const BOOT: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";

struct FakeBootId(Result<&'static str, io::ErrorKind>);

impl BootIdSource for FakeBootId {
    fn read(&self) -> io::Result<String> {
        self.0.map(str::to_owned).map_err(io::Error::from)
    }
}

#[test]
fn the_boot_id_is_published_in_its_lower_case_hyphenated_form() {
    for text in [
        "0f8fad5b-d9cb-469f-a165-70867728950e\n",
        "0F8FAD5B-D9CB-469F-A165-70867728950E",
        "{0f8fad5b-d9cb-469f-a165-70867728950e}",
    ] {
        assert_eq!(read(&FakeBootId(Ok(text))).as_deref(), Some(BOOT), "{text}");
    }
}

#[test]
fn a_boot_id_that_is_not_a_uuid_or_cannot_be_read_is_absent() {
    for source in [
        FakeBootId(Ok("")),
        FakeBootId(Ok("not a boot id")),
        FakeBootId(Err(io::ErrorKind::NotFound)),
    ] {
        assert_eq!(read(&source), None);
    }
}

/// The path the kernel serves the boot id at. The kernel also serves a UUID
/// that is new at every read, so reading a UUID once is not enough.
#[cfg(target_os = "linux")]
#[test]
fn the_kernel_boot_id_can_be_read_and_stays_the_same() {
    let first = read(&KernelBootId);
    assert!(first.is_some());
    assert_eq!(read(&KernelBootId), first);
}
