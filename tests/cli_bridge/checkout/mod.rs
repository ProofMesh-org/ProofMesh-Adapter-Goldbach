use super::*;

fn run_git_checked(repo: &Path, args: &[&str]) {
    let status = std::process::Command::new("git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@localhost",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?} failed");
}

// Keep the test names under checkout:: without adding a module per file.
include!("leases.rs");
include!("staging.rs");
include!("query_status.rs");
