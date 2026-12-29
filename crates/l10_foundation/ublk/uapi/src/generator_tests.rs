//! Tests of `generator.rs`. The header text here is written for the tests,
//! with made-up names. No test starts a process.

use super::generator::{
    INCLUDES, SHA256, Structs, defines, expected, is_pinned, program, sorted, structs,
};

/// A header written for these tests, with made-up names.
const TOY: &str = "/* a toy header\n#define TOY_HIDDEN 1\n*/\n\
    #ifndef TOY_H\n#define TOY_H\n\
    #define TOY_A 1\n#define TOY_AB\t(TOY_A << 1)\n \t# \tdefine  TOY_SPACED  3\n\
    #define TOY_NOTE 4 /* a note */\n#define TOY_ONLY_NOTE /* no value */\n\
    #define TOY_CALL(x) (x)\n#define TOY_A_LONGER 5\n#undef TOY_A\n#endif\n";

/// What a preprocessor could print for a toy header.
const TOY_STRUCTS: &str = "struct other_toy {\n int left_out;\n};\n\
    struct ublk_toy {\n __u32 first;\n union {\n  __u64 in_a;\n  char *in_b;\n };\n\
    \x20__u8 name[16];\n};\n\
    struct ublk_toy_two {\n};\n struct ublk_indented {\n int left_out;\n};\n\
    struct ublk_toy_three { int same_line;\n};\n";

fn names(structs: &[(&str, &[(&str, bool)])]) -> Structs {
    let field = |(f, inside): &(&str, bool)| ((*f).to_owned(), *inside);
    let one = |(s, fields): &(&str, &[(&str, bool)])| {
        ((*s).to_owned(), fields.iter().map(field).collect())
    };
    structs.iter().map(one).collect()
}

#[test]
fn defines_are_the_names_with_a_value_in_the_order_of_the_text() {
    assert_eq!(defines(""), Vec::<String>::new());
    assert_eq!(defines("#define ONLY_A_GUARD\n"), Vec::<String>::new());
    let wanted = ["TOY_A", "TOY_AB", "TOY_SPACED", "TOY_NOTE", "TOY_A_LONGER"];
    assert_eq!(defines(TOY), wanted);
}

#[test]
fn a_comment_that_does_not_end_is_not_taken_out() {
    let text = "#define TOY_A 1\n/* no end\n#define TOY_B 2\n";
    assert_eq!(defines(text), ["TOY_A", "TOY_B"]);
}

#[test]
fn structs_are_the_ublk_names_with_their_fields() {
    assert_eq!(structs(""), Structs::new());
    assert_eq!(structs("struct other_toy {\n int a;\n};\n"), Structs::new());
    let toy = [
        ("first", false),
        ("in_a", true),
        ("in_b", true),
        ("name", false),
    ];
    let three = [("same_line", false)];
    let wanted = [
        ("ublk_toy", toy.as_slice()),
        ("ublk_toy_two", &[]),
        ("ublk_toy_three", &three),
    ];
    assert_eq!(structs(TOY_STRUCTS), names(&wanted));
}

#[test]
fn program_of_no_name_is_the_frame_alone() {
    let wanted = format!("{INCLUDES}\nint main(void) {{\n    return 0;\n}}\n");
    assert_eq!(program(&[], &Structs::new()), wanted);
    assert_eq!(wanted.matches("ublk_cmd.h").count(), 1);
    assert!(wanted.contains("#include \"ublk_cmd.h\"\n"));
}

#[test]
fn program_prints_a_record_for_each_value_size_and_offset() {
    let structs = names(&[("ublk_t", &[("f", false)]), ("ublk_t_two", &[])]);
    let text = program(&["TOY_A".to_owned()], &structs);
    let wanted = [
        concat!(
            r#"    printf("const TOY_A 0x%016llx\n", "#,
            "(unsigned long long)(long long)(TOY_A));"
        ),
        concat!(
            r#"    printf("size ublk_t %zu\nalign ublk_t %zu\n", "#,
            "sizeof(struct ublk_t), _Alignof(struct ublk_t));"
        ),
        concat!(
            r#"    printf("offset ublk_t.f %zu\nfsize ublk_t.f %zu\n", "#,
            "offsetof(struct ublk_t, f), sizeof(((struct ublk_t *)0)->f));"
        ),
        concat!(
            r#"    printf("size ublk_t_two %zu\nalign ublk_t_two %zu\n", "#,
            "sizeof(struct ublk_t_two), _Alignof(struct ublk_t_two));"
        ),
    ];
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.get(6..10), Some(&wanted[..]));
    assert_eq!(lines.len(), 12);
}

#[test]
fn records_are_sorted_by_bytes_and_not_by_a_locale() {
    assert_eq!(sorted(""), Vec::<&str>::new());
    let printed = "const b 1\nconst a_c 2\nconst B 3\nconst a1 4\nconst AB 5\nconst A 6\n\
                   align s_t 7\nalign s.t 8\n";
    let wanted = "align s.t 8\nalign s_t 7\nconst A 6\nconst AB 5\nconst B 3\n\
                  const a1 4\nconst a_c 2\nconst b 1";
    assert_eq!(sorted(printed).join("\n"), wanted);
}

#[test]
fn expected_text_has_eight_header_lines_then_the_records() {
    let toy = [("first", false), ("in_a", true), ("in_b", true)];
    let structs = names(&[("ublk_toy", &toy), ("ublk_toy_two", &[])]);
    let records = "align ublk_toy 8\nconst TOY_A 0x1\nconstant TOY 2\n\
                   fsize ublk_toy.first 4\noffset ublk_toy.first 0\n\
                   offset ublk_toy.in_a 8\nsize ublk_toy 16";
    let records: Vec<&str> = records.lines().collect();
    let gcc = ("1.2.3\n", "toy-made-up\n");
    let text = expected("one\ntwo\nthree\n", &structs, &records, gcc);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.iter().filter(|l| l.starts_with("# ")).count(), 8);
    let sha256 = format!("# header sha256: {SHA256} (3 lines; v6.17 has the same file)");
    assert_eq!(lines.get(3), Some(&sha256.as_str()));
    let compiler = "# compiler: gcc 1.2.3, toy, -std=c11 -Wall -Wextra, 0 warnings; \
                    records sorted with LC_ALL=C sort";
    assert_eq!(lines.get(5), Some(&compiler));
    let counts = "# records: 7 = 1 const, 1 size, 1 align, 2 offset, 1 fsize; \
                  members of anonymous unions: ublk_toy.in_a, ublk_toy.in_b";
    assert_eq!(lines.get(6), Some(&counts));
    assert_eq!(lines.get(8..), Some(records.as_slice()));
    assert!(text.ends_with("size ublk_toy 16\n"));
}

#[test]
fn expected_text_of_no_record_counts_zero() {
    let text = expected("", &Structs::new(), &[], ("", ""));
    let counts = "# records: 0 = 0 const, 0 size, 0 align, 0 offset, 0 fsize; \
                  members of anonymous unions: ";
    assert_eq!(text.lines().nth(6), Some(counts));
    assert!(text.contains("\n# header sha256: ") && text.contains(" (0 lines; "));
}

#[test]
fn only_the_pinned_sha256_as_the_first_word_passes() {
    assert!(is_pinned(SHA256));
    assert!(is_pinned(&format!("{SHA256}  -\n")));
    let wrong_digit = SHA256.replacen('b', "c", 1);
    assert_eq!((wrong_digit.len(), is_pinned(&wrong_digit)), (64, false));
    let short = SHA256.trim_end_matches('0');
    assert_eq!((short.len(), is_pinned(short)), (63, false));
    let long = format!("{SHA256}0");
    assert_eq!((long.len(), is_pinned(&long)), (65, false));
    let upper = SHA256.to_uppercase();
    let second_word = format!("x {SHA256}");
    for printed in ["", "\n", "  -\n", &upper, &second_word] {
        assert!(!is_pinned(printed), "{printed:?}");
    }
}
