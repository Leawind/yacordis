// A second panic escaping during unwinding would abort the whole test binary.
pub fn in_panic_subprocess(name: &str) -> bool {
    const CHILD: &str = "YACORDIS_PANIC_TEST";
    if std::env::var(CHILD).as_deref() == Ok(name) {
        return true;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, name)
        .env("RUST_BACKTRACE", "0")
        .output()
        .unwrap();
    assert!(
        child.status.success() && String::from_utf8_lossy(&child.stdout).contains(name),
        "{name} exited with {}\n{}\n{}",
        child.status,
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr),
    );
    false
}
