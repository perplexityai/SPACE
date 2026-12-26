use super::are_public_keys;

const KEY: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIA5Xp+DJsXtWLmyMAlBmCjltfrduwVPIg/HGFTKaB/8+";

/// Valid, but another algorithm.
const SECURITY_KEY: &str = "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5QG9wZW5zc2guY29tAAAAIAcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHAAAABHNzaDo=";

#[test]
fn only_ed25519_public_keys_reach_a_template() {
    for (keys, accepted) in [
        (format!("{KEY} current\n"), true),
        (
            format!("# rotation\n{KEY} current\n\n{KEY} standby\n"),
            true,
        ),
        (String::new(), false),
        ("# none yet\n".to_owned(), false),
        (format!("{SECURITY_KEY}\n"), false),
        ("ssh-ed25519\n".to_owned(), false),
        (
            format!("{KEY} current\n{}\n", KEY.replace("KaB/8+", "")),
            false,
        ),
        (
            format!("{KEY} current\n-----BEGIN OPENSSH PRIVATE KEY-----\n"),
            false,
        ),
    ] {
        assert_eq!(are_public_keys(&keys), accepted, "{keys:?}");
    }
}
