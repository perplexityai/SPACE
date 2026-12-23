//! The plain functions of `examples/gen_expected.rs`: the names it takes from
//! the header, the text of the C program, the sort of the records, the text
//! of the expected file and the compare with the pinned sha256. Nothing here
//! starts a process, reads or writes a file, reads the environment or prints.
//! The example takes this file in with `#[path]`; the library compiles it
//! only for its tests.

pub const SHA256: &str = "b33e00cd199499fb8ba2ca8e4edb5ef0c737ef37ce9ff45d2c813cf5aae44b90";
const PATH: &str = "include/uapi/linux/ublk_cmd.h";
const URLS: [&str; 2] = [
    "https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/plain/include/uapi/linux/ublk_cmd.h?h=v6.18",
    "https://raw.githubusercontent.com/torvalds/linux/v6.18/include/uapi/linux/ublk_cmd.h",
];
/// The first lines of the C program. The header is named as the copy in the folder of the run.
pub const INCLUDES: &str = "#include <errno.h>\n#include <stddef.h>\n#include <stdio.h>\n\
                        #include <linux/ioctl.h>\n#include \"ublk_cmd.h\"";
pub const FLAGS: [&str; 3] = ["-std=c11", "-Wall", "-Wextra"];

/// A struct name, then each field name and whether it is inside an anonymous union.
pub type Structs = Vec<(String, Vec<(String, bool)>)>;

fn is_blank(c: char) -> bool {
    c == ' ' || c == '\t'
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// The letters, digits and `_` that `text` starts with, and what follows them.
fn word(text: &str) -> (&str, &str) {
    text.split_at(text.find(|c: char| !is_word(c)).unwrap_or(text.len()))
}

/// Whether `printed`, the line of the sha256sum program, has the pinned
/// sha256 as its first word.
pub fn is_pinned(printed: &str) -> bool {
    printed.split_whitespace().next() == Some(SHA256)
}

/// `#define NAME value`, with spaces or tabs around `#`: the name. A name with
/// no value is left out.
fn define_name(line: &str) -> Option<&str> {
    let rest = line.trim_start_matches(is_blank).strip_prefix('#')?;
    let rest = rest.trim_start_matches(is_blank).strip_prefix("define")?;
    let (name, after) = word(rest.strip_prefix(is_blank)?.trim_start_matches(is_blank));
    let value = after.strip_prefix(is_blank)?.trim_start_matches(is_blank);
    (!name.is_empty() && value.starts_with(|c: char| !c.is_whitespace())).then_some(name)
}

/// The names of the header's `#define` lines, in its order. Comments are taken
/// out first.
pub fn defines(text: &str) -> Vec<String> {
    let (mut plain, mut rest) = (String::new(), text);
    while let Some((before, comment)) = rest.split_once("/*")
        && let Some((_, after)) = comment.split_once("*/")
    {
        plain += before;
        plain.push(' ');
        rest = after;
    }
    plain += rest;
    let lines = plain.split('\n');
    lines.filter_map(define_name).map(str::to_owned).collect()
}

/// `struct ublk… {` at the start of a line: the name, and what follows the brace.
fn struct_head(line: &str) -> Option<(&str, &str)> {
    let (name, after) = word(line.strip_prefix("struct ")?);
    let body = after.strip_prefix(" {")?;
    name.starts_with("ublk").then_some((name, body))
}

/// The fields of a struct body, each with whether it is inside an anonymous union.
fn fields(body: &str) -> Vec<(String, bool)> {
    let (mut depth, mut fields) = (0, Vec::new());
    for statement in body.split(';') {
        for c in statement.chars() {
            depth += i32::from(c == '{') - i32::from(c == '}');
        }
        let declarator = statement.split('[').next().unwrap_or_default();
        let mut words = declarator.split(|c: char| !is_word(c));
        if let Some(field) = words.rfind(|w| !w.is_empty()) {
            fields.push((field.to_owned(), depth > 0));
        }
    }
    fields
}

/// The structs of the preprocessed header whose name starts with `ublk`, in
/// its order. A body ends before the next line that starts with `};`.
pub fn structs(preprocessed: &str) -> Structs {
    let mut found = Structs::new();
    let mut lines = preprocessed.split('\n');
    while let Some(line) = lines.next() {
        if let Some((name, first)) = struct_head(line) {
            let rest = lines.by_ref().take_while(|l| !l.starts_with("};"));
            let body: Vec<&str> = [first].into_iter().chain(rest).collect();
            found.push((name.to_owned(), fields(&body.join("\n"))));
        }
    }
    found
}

/// The C program: it prints one record for each value, size, alignment and offset.
pub fn program(defines: &[String], structs: &Structs) -> String {
    let mut lines = vec![INCLUDES.to_owned(), "int main(void) {".to_owned()];
    for d in defines {
        let value = format!("(unsigned long long)(long long)({d})");
        let print = format!(r#"printf("const {d} 0x%016llx\n", {value});"#);
        lines.push(format!("    {print}"));
    }
    for (s, fields) in structs {
        let sizes = format!("sizeof(struct {s}), _Alignof(struct {s})");
        let print = format!(r#"printf("size {s} %zu\nalign {s} %zu\n", {sizes});"#);
        lines.push(format!("    {print}"));
        for (f, _) in fields {
            let sizes = format!("offsetof(struct {s}, {f}), sizeof(((struct {s} *)0)->{f})");
            let print = format!(r#"printf("offset {s}.{f} %zu\nfsize {s}.{f} %zu\n", {sizes});"#);
            lines.push(format!("    {print}"));
        }
    }
    lines.push("    return 0;\n}\n".to_owned());
    lines.join("\n")
}

/// The lines that the C program printed, sorted by their bytes, as
/// `LC_ALL=C sort` sorts them.
pub fn sorted(printed: &str) -> Vec<&str> {
    let mut records: Vec<&str> = printed.lines().collect();
    records.sort_unstable();
    records
}

/// The text of the expected file: its header lines, then the records. `gcc` is
/// what gcc printed for `-dumpfullversion` and for `-dumpmachine`.
pub fn expected(header: &str, structs: &Structs, records: &[&str], gcc: (&str, &str)) -> String {
    let counts = ["const", "size", "align", "offset", "fsize"].map(|kind| {
        let of_kind = records
            .iter()
            .filter(|r| r.split_whitespace().next() == Some(kind));
        format!("{} {kind}", of_kind.count())
    });
    let mut unions = Vec::new();
    for (s, fields) in structs {
        let inside = fields.iter().filter(|(_, inside)| *inside);
        unions.extend(inside.map(|(f, _)| format!("{s}.{f}")));
    }
    let urls = URLS.map(|url| format!("# url: {url}\n")).concat();
    format!(
        "# expected ublk constants and struct layout: {PATH} of Linux v6.18\n{urls}\
         # header sha256: {SHA256} ({lines} lines; v6.17 has the same file)\n\
         # identity: the file was fetched from the first url, its sha256 was compared with \
         the line above, then gcc compiled that file\n\
         # compiler: gcc {version}, {machine}, {flags}, 0 warnings; \
         records sorted with LC_ALL=C sort\n\
         # records: {total} = {counts}; members of anonymous unions: {unions}\n\
         # format: 'const NAME 0x%016llx' (value cast to signed then unsigned 64-bit), \
         'size|align S N', 'offset|fsize S.F N'\n\
         {records}\n",
        lines = header.lines().count(),
        version = gcc.0.trim(),
        machine = gcc.1.split('-').next().unwrap_or_default(),
        flags = FLAGS.join(" "),
        total = records.len(),
        counts = counts.join(", "),
        unions = unions.join(", "),
        records = records.join("\n"),
    )
}
