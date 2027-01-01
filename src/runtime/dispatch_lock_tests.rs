use super::DispatchLock;

#[test]
fn lock_creates_missing_parent_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp
        .path()
        .join("missing")
        .join("nested")
        .join("adapter.sqlite3");
    let lock = DispatchLock::acquire(&db).unwrap();
    assert!(db.parent().unwrap().is_dir());
    drop(lock);
}

#[cfg(unix)]
#[test]
fn symlink_database_alias_uses_canonical_sidecar_lock() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let real_db = tmp.path().join("real.sqlite3");
    let alias_db = tmp.path().join("alias.sqlite3");
    rusqlite::Connection::open(&real_db).unwrap();
    symlink(&real_db, &alias_db).unwrap();

    let first = DispatchLock::acquire(&real_db).unwrap();
    assert!(DispatchLock::acquire(&alias_db).is_err());
    drop(first);
    assert!(DispatchLock::acquire(&alias_db).is_ok());
}

#[cfg(unix)]
#[test]
fn dangling_database_symlink_is_rejected() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let alias_db = tmp.path().join("dangling.sqlite3");
    symlink(tmp.path().join("later.sqlite3"), &alias_db).unwrap();
    assert!(DispatchLock::acquire(&alias_db).is_err());
}

#[test]
fn extensionless_db_does_not_collide_with_sqlite_extension_lock() {
    let tmp = tempfile::tempdir().unwrap();
    let plain = tmp.path().join("adapter");
    let with_ext = tmp.path().join("adapter.sqlite");
    let lock_plain = DispatchLock::acquire(&plain).unwrap();
    let lock_ext = DispatchLock::acquire(&with_ext).unwrap();
    drop(lock_ext);
    drop(lock_plain);
}

#[test]
fn open_validates_config_before_creating_lock_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let nested_dir = tmp.path().join("should_not_exist");
    let cfg = crate::config::RuntimeConfig {
        db_path: nested_dir.join("adapter.sqlite3"),
        proofmesh_base_url: reqwest::Url::parse("https://pm.example").unwrap(),
        proofmesh_token: None,
        settlement_token: None,
        settlement_sink_url: None,
        goldbach_site: reqwest::Url::parse("https://www.goldbach.tech").unwrap(),
        goldbach_token: None,
        goldbach_cli: None,
        gateway_state_dir: None,
        report_secret: None,
        report_signer_uid: None,
        project_id: "".into(), // invalid!
        bench_id: "lean4".into(),
        manifest_version: "0.1.0".into(),
        work_kind: "theorem".into(),
        desk: "D1".into(),
        desks: vec![],
        goldbach_account: None,
        max_list_pages: crate::config::DEFAULT_MAX_LIST_PAGES,
        writer_id: "w1".into(),
        writer_epoch: 1,
        full_sync_interval_secs: 300.,
        priority_sync_interval_secs: 15.,
        v4_static_mirror: false,
        import_max: 25,
        import_min_points: 0,
        daemon_interval_secs: 15,
        congestion_threshold_secs: 60.,
        breaker_false_threshold: 10,
        breaker_lease_threshold: 5,
        breaker_auto_pause: false,
    };
    assert!(super::AdapterRuntime::open(cfg).is_err());
    assert!(!nested_dir.exists());
}
