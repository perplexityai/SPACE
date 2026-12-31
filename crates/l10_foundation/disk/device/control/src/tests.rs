use std::ffi::OsString;

use crate::{Answer, Request};

fn read(line: &str) -> Option<Vec<OsString>> {
    let words: Vec<OsString> = line.split(' ').map(Into::into).collect();
    Request::from_args(&words).ok().map(Request::to_args)
}

#[test]
fn a_device_is_asked_for_by_the_name_of_its_shape_and_no_other_way() {
    for command in ["add 3 7 4096", "begin-recovery 3 7 4096"] {
        for shape in ["standard", "lazy"] {
            let line = format!("{command} {shape}");
            let words: Vec<OsString> = line.split(' ').map(Into::into).collect();
            assert_eq!(read(&line), Some(words), "{line}");
        }
        for rest in ["", " 512", " user-copy", " Lazy", " lazy 512"] {
            let line = format!("{command}{rest}");
            assert_eq!(read(&line), None, "{line}");
        }
    }
}

#[test]
fn a_start_and_an_end_of_recovery_name_the_shape_too() {
    for command in ["start 3 7 42", "end-recovery 3 7 42"] {
        for shape in ["standard", "lazy"] {
            let line = format!("{command} {shape}");
            let words: Vec<OsString> = line.split(' ').map(Into::into).collect();
            assert_eq!(read(&line), Some(words), "{line}");
        }
        assert_eq!(read(command), None, "{command}");
    }
}

#[test]
fn a_size_or_a_server_that_cannot_be_is_refused() {
    for line in [
        "add 3 7 0 standard",
        "add 3 7 4097 standard",
        "begin-recovery 3 7 512 standard",
        "start 3 7 1 standard",
        "start 3 7 0 standard",
        "end-recovery 3 7 -1 standard",
        "add 3 0 4096 standard",
    ] {
        assert_eq!(read(line), None, "{line}");
    }
}

#[test]
fn only_a_whole_line_is_an_answer() {
    let answers = [
        Answer::Added {
            max_io_buf_bytes: 4096,
            flags: 3,
        },
        Answer::Started {
            major: 259,
            minor: 1,
        },
        Answer::Synced {
            major: 259,
            minor: 2,
        },
        Answer::Failed("no such device".to_owned()),
    ];
    for answer in answers {
        let line = answer.to_line();
        assert_eq!(Answer::parse(&line), Some(answer), "{line:?}");
        for part in [line.trim_end(), &format!("{line}{line}")] {
            assert_eq!(Answer::parse(part), None, "{part:?}");
        }
    }
}
