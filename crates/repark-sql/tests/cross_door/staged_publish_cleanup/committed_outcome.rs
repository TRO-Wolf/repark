use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_change_is_reported_as_committed_when_the_name_refresh_fails_after_it() {
    let mut pinned = 0;
    for line in CELLS.lines().filter(|line| !line.trim().is_empty()) {
        let row: Value = serde_json::from_str(line).expect("cell row");
        let text = |key: &str| row[key].as_str().unwrap_or_default().to_string();
        let head = text("head");
        if text("door") != DOOR || text("group") != "D1" || STAGED_HEADS.contains(&head.as_str()) {
            continue;
        }
        let point = point_of(&text("point")).expect("a known point");
        let seen = cell(&text("stmt"), &text("catalog"), "t", point).await;
        let view = format!("{head} {}", text("view"));
        assert_eq!(text("class"), "FAILURE_REPORTED_COMMITTED", "{view}");
        assert!(text("spark").starts_with("success; the change is committed"));
        assert!(seen.failed.is_none(), "{view}: {:?}", seen.failed);
        pinned += 1;
        if head == "DROP TABLE" {
            assert_eq!(seen.fresh, "absent", "{view}");
            continue;
        }
        assert_eq!(seen.rejected_files.len(), 1, "{view}");
        assert_ne!(seen.fresh, "absent", "{view}");
        assert_eq!(seen.reopened, seen.fresh, "{view}");
    }
    assert_eq!(pinned, 20);
}
