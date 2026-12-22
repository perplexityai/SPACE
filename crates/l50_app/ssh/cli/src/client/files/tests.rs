use super::*;

const HOST_KEY: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIDAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVm";

#[test]
fn only_one_canonical_host_key_can_be_saved() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let sandbox: HostId = ID.parse().expect("id");
    for key in [
        format!("{HOST_KEY}\n{HOST_KEY}"),
        HOST_KEY.replace("ssh-ed25519", "ssh-rsa"),
        "ssh-ed25519 AAAA".to_owned(),
    ] {
        files
            .save_certificate(&sandbox, "user", "cert", &key)
            .expect_err("invalid host key");
        assert!(!files.host_dir(&sandbox).join("known_hosts").exists());
    }
}

const ID: &str = "sbx_00000000-0000-7000-8000-000000000001";

fn files(root: &Path) -> Files {
    let home = root.join("home");
    std::fs::create_dir_all(home.join(".ssh")).expect("home");
    Files::new(home, root.join("space ssh"))
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777
}

#[test]
fn setup_keeps_the_users_entries_and_can_run_again() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let config = root.path().join("home/.ssh/config");
    let real = root.path().join("dotfiles");
    let own = "Host work\n    User me\n";
    std::fs::write(&real, own).expect("seed");
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o640)).expect("mode");
    std::os::unix::fs::symlink(&real, &config).expect("link");

    assert!(
        files
            .include_from(Path::new("~/.ssh/config"))
            .expect("first")
    );
    let once = std::fs::read_to_string(&config).expect("read");
    assert!(
        once.starts_with(BLOCK_START) && once.ends_with(own),
        "{once}"
    );
    assert!(
        !files
            .include_from(Path::new("~/.ssh/config"))
            .expect("again")
    );
    assert!(config.is_symlink());
    assert_eq!(mode(&real), 0o640);

    // An older block is replaced where it stands.
    let moved = format!("# mine\n{BLOCK_START}\nInclude old\n{BLOCK_END}\n{own}");
    let updated = with_include(&moved, "new").expect("complete block");
    assert_eq!(
        updated,
        format!("# mine\n{BLOCK_START}\nInclude new\n{BLOCK_END}\n{own}")
    );
    assert_eq!(with_include(BLOCK_START, "new"), None);
}

#[test]
fn only_the_user_can_read_the_login() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let login = Login {
        api_url: "https://api.example.test".into(),
        api_key: "key".into(),
    };
    files.save_login(&login).expect("save");
    assert_eq!(mode(&files.dir), 0o700);
    assert_eq!(mode(&files.dir.join("login.json")), 0o600);
    assert_eq!(files.login().expect("load").api_key, "key");
}

#[test]
fn listed_sandboxes_go_when_their_window_closes() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let closing: HostId = ID.parse().expect("id");
    let open: HostId = ID.replace("01", "02").parse().expect("id");
    files.add_host(&closing, Some(100)).expect("add");
    files.add_host(&open, None).expect("add");
    files.forget_closed_hosts(99).expect("before");
    assert!(files.host_dir(&closing).exists());
    files.forget_closed_hosts(100).expect("after");
    assert!(!files.host_dir(&closing).exists());
    assert!(files.host_dir(&open).exists());
}

/// What `ssh` itself makes of the generated files.
#[test]
fn openssh_uses_the_certificate_and_never_the_network() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let sandbox: HostId = ID.parse().expect("id");
    let config = root.path().join("config");
    files.add_host(&sandbox, None).expect("add");
    std::fs::write(&config, "Host *\n    Port 2222\n").expect("write");
    files.include_from(&config).expect("include");
    let resolve = |user: &str, program: &str| {
        let text = ssh_config(&files.dir, Path::new(program)).expect("config");
        files
            .write(&files.dir.join("ssh_config"), text.as_bytes())
            .expect("write");
        let output = Command::new("ssh")
            .arg("-F")
            .arg(&config)
            .args(["-G", &format!("{user}@{ID}.space")])
            .output()
            .expect("run ssh");
        String::from_utf8(output.stdout).expect("text")
    };

    let ready = resolve("user", "/usr/bin/true");
    for line in [
        "user user".to_owned(),
        "port 22".to_owned(),
        "stricthostkeychecking true".to_owned(),
        "identitiesonly yes".to_owned(),
        format!(
            "certificatefile {}/hosts/%n/%r-cert.pub",
            files.dir.display()
        ),
        format!(
            "proxycommand '/usr/bin/true' connect --dir '{}' '%n'",
            files.dir.display()
        ),
    ] {
        assert!(ready.lines().any(|l| l == line), "{line} not in:\n{ready}");
    }
    files
        .save_certificate(&sandbox, "user", "cert", HOST_KEY)
        .expect("save");
    let known_hosts = ready
        .lines()
        .find_map(|l| l.strip_prefix("userknownhostsfile "))
        .expect("known hosts");
    assert!(Path::new(known_hosts).is_file(), "{known_hosts}");

    // Newer OpenSSH refuses such a name itself and prints nothing.
    let quoted = resolve("it's", "/usr/bin/true");
    assert!(!quoted.contains("/usr/bin/true"), "{quoted}");
    let refused = resolve("user", "/usr/bin/false");
    assert!(
        refused.lines().any(|l| l == "proxycommand false"),
        "{refused}"
    );
}

#[test]
fn a_user_name_cannot_leave_the_sandbox_directory() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = files(root.path());
    let sandbox: HostId = ID.parse().expect("id");
    for user in ["../x", ".x", "a/b", "-x"] {
        files
            .save_certificate(&sandbox, user, "cert", HOST_KEY)
            .expect_err(user);
    }
    files
        .save_certificate(&sandbox, "user", "cert", HOST_KEY)
        .expect("valid");
    let known = std::fs::read_to_string(files.host_dir(&sandbox).join("known_hosts"));
    assert_eq!(known.expect("read"), format!("{ID}.space {HOST_KEY}\n"));
}

#[test]
fn setup_works_before_the_user_has_any_ssh_configuration() {
    let root = tempfile::tempdir().expect("tempdir");
    let files = Files::new(root.path().join("home"), root.path().join("space-ssh"));
    assert!(
        files
            .include_from(Path::new("~/.ssh/config"))
            .expect("include")
    );
    assert_eq!(mode(&root.path().join("home/.ssh")), 0o700);
    let config = root.path().join("home/.ssh/config");
    assert_eq!(mode(&config), 0o600);

    std::fs::remove_file(&config).expect("remove");
    std::os::unix::fs::symlink("missing", &config).expect("link");
    files
        .include_from(Path::new("~/.ssh/config"))
        .expect_err("a broken link is left to its owner");
    assert!(config.is_symlink());
}
