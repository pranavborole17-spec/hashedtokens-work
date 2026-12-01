use compute::validate::{validate_webview_format, ComponentStatus};
use std::fs;
use tempfile::TempDir;

// ── helpers ──────────────────────────────────────────────────────────────────

fn write_all_eids(dir: &std::path::Path, files: &[&str]) {
    let all_eids = dir.join("allEIDs");
    fs::create_dir_all(&all_eids).unwrap();
    for name in files {
        fs::write(all_eids.join(name), r#"{"valid":true}"#).unwrap();
    }
}

fn write_eid_set(
    dir: &std::path::Path,
    eid: &str,
    qp_pairs: u32,
    sets_written: u32,
) {
    let eid_dir = dir.join("EIDs").join(eid);
    fs::create_dir_all(&eid_dir).unwrap();
    fs::write(
        eid_dir.join(format!("{eid}.json")),
        format!(r#"{{"qpPairs":{qp_pairs}}}"#),
    )
    .unwrap();
    for i in 1..=sets_written {
        fs::write(eid_dir.join(format!("request-{i}.json")), r#"{"ok":true}"#).unwrap();
        fs::write(eid_dir.join(format!("response-{i}.json")), r#"{"ok":true}"#).unwrap();
        fs::write(eid_dir.join(format!("header-{i}.json")), r#"{"ok":true}"#).unwrap();
    }
}

// ── regression: existing behaviour still works ───────────────────────────────

#[test]
fn test_validate_webview_format_documented_structure_valid() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    write_all_eids(
        root,
        &[
            "AllEndpointSegments.json",
            "AllTags.json",
            "EndpointsGrouped.json",
            "Endpoints.json",
            "EndpointIndex.json",
            "EndpointSegments_EID.json",
            "Tags_EID.json",
            "meta-data.json",
        ],
    );
    write_eid_set(root, "EID-001", 1, 1);

    let report = validate_webview_format(root);
    assert!(report.passed, "Valid WebView must pass: {:?}", report.details);
    assert_eq!(report.sqlite_status, ComponentStatus::NotApplicable);
    assert_eq!(report.edms_data_status, ComponentStatus::Pass);
}

#[test]
fn test_validate_webview_format_data_directory_structure_valid() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    write_all_eids(
        &data,
        &[
            "AllEndpointSegments.json",
            "AllTags.json",
            "EndpointsGrouped.json",
            "Endpoints.json",
            "EndpointIndex.json",
            "EndpointSegments_EID.json",
            "Tags_EID.json",
            "meta-data.json",
        ],
    );
    write_eid_set(&data, "EID-001", 1, 1);

    let report = validate_webview_format(dir.path());
    assert!(
        report.passed,
        "Valid data/ WebView structure must pass: {:?}",
        report.details
    );
    assert_eq!(report.edms_data_status, ComponentStatus::Pass);
}

#[test]
fn test_validate_webview_format_invalid_json_fails() {
    let dir = TempDir::new().unwrap();
    let all_eids = dir.path().join("allEIDs");
    fs::create_dir_all(&all_eids).unwrap();
    fs::write(all_eids.join("AllTags.json"), r#"["auth""#).unwrap();

    let report = validate_webview_format(dir.path());
    assert!(!report.passed, "Invalid JSON must fail");
    assert_eq!(report.edms_data_status, ComponentStatus::Fail);
}

// ── invalid documented structures ───────────────────────────────────────────

#[test]
fn test_validate_webview_format_empty_folder_fails() {
    let dir = TempDir::new().unwrap();
    let report = validate_webview_format(dir.path());
    assert!(!report.passed, "Empty folder must fail");
    assert_eq!(report.edms_data_status, ComponentStatus::Fail);
}

#[test]
fn test_validate_webview_format_missing_tags_eid_fails() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    // every required file except Tags_EID.json
    write_all_eids(
        root,
        &[
            "AllEndpointSegments.json",
            "AllTags.json",
            "EndpointsGrouped.json",
            "Endpoints.json",
            "EndpointIndex.json",
            "EndpointSegments_EID.json",
            "meta-data.json",
        ],
    );
    write_eid_set(root, "EID-001", 1, 1);

    let report = validate_webview_format(root);
    assert!(
        !report.passed,
        "Missing allEIDs/Tags_EID.json must fail: {:?}",
        report.details
    );
}

#[test]
fn test_validate_webview_format_eid_qppairs_mismatch_fails() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    write_all_eids(
        root,
        &[
            "AllEndpointSegments.json",
            "AllTags.json",
            "EndpointsGrouped.json",
            "Endpoints.json",
            "EndpointIndex.json",
            "EndpointSegments_EID.json",
            "Tags_EID.json",
            "meta-data.json",
        ],
    );
    // qpPairs says 3, only 1 triple exists
    write_eid_set(root, "EID-001", 3, 1);

    let report = validate_webview_format(root);
    assert!(
        !report.passed,
        "EID qpPairs mismatch (says 3, has 1) must fail: {:?}",
        report.details
    );
}