use super::{MISSING, STALE, compare};

#[test]
fn an_entry_needs_a_reason_and_a_reason_needs_an_entry() {
    let listed = [("a.rs", "kept"), ("a.rs", "bare"), ("a.rs", "blank")];
    let text = "['a.rs']\nkept = 'why'\nblank = ' '\ngone = 'why'\n";
    let found: Vec<_> = compare(&listed, text)
        .into_iter()
        .map(|(behaviour, _, detail)| (behaviour, detail))
        .collect();
    let [bare, blank, gone] = found.as_slice() else {
        panic!("{found:?}");
    };
    assert_eq!(bare.0, MISSING);
    assert!(bare.1.contains("`bare`"));
    assert_eq!(blank.0, MISSING);
    assert!(blank.1.contains("`blank`"));
    assert_eq!(gone.0, STALE);
    assert!(gone.1.contains("`gone`"));
}

#[test]
fn matched_entries_and_reasons_are_quiet() {
    assert!(compare(&[("a.rs", "kept")], "['a.rs']\nkept = 'why'\n").is_empty());
}
