use super::*;
use crate::server::infrastructure::connection_pool::ConnectionManager;
use crate::server::workbench::retention;
use super::super::tests::test_context;

#[test]
fn defaults_and_custom_hooks_do_not_delete_early() {
    let cfg = Config::default();
    assert!(!cfg.segment_submit && !cfg.segment_cleanup);
    assert!(can_remove(None));
    assert!(can_remove(Some(&[HookStep::Remove("rm".into())])));
    assert!(!can_remove(Some(&[])));
    assert!(!can_remove(Some(&[HookStep::Move { mv: "keep".into() }])));
    assert!(!can_remove(Some(&[
        HookStep::Webhook { webhook: "test".into() }, HookStep::Remove("rm".into()),
    ])));
}

#[test]
fn verifies_remote_order_and_detects_an_already_applied_edit() {
    let mut first = Video::new("file-1");
    first.cid = Some(123);
    let second = Video::new("file-2");
    let previous = vec![("file-1".to_owned(), None)];
    assert!(!check_remote(&[first.clone()], &previous, &second).unwrap());
    assert!(check_remote(&[first.clone(), second.clone()], &previous, &second).unwrap());
    assert!(check_remote(&[first.clone(), Video::new("manual")], &previous, &second).is_err());
    assert!(check_remote(&[], &previous, &second).is_err());
    assert!(check_remote(&[first.clone()], &[("file-1".into(), Some(124))], &second).is_err());
    assert!(check_remote(&[first.clone()], &previous, &first).is_err());
    assert!(check_remote(&[Video::new("file-1")], &previous, &second).is_err());
}

async fn fixture(dir: &Path, cfg: Config) -> Context {
    let pool = ConnectionManager::new_pool(dir.join("journal.db").to_str().unwrap()).await.unwrap();
    sqlx::query("INSERT INTO livestreamers(id,url,remark) VALUES(5,'room','test')")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO stream_sessions(id,name,url,title,date,live_cover_path,streamer_id,ended_at)
                 VALUES(1,'test','room','title','2026-12-27 08:00:00','',5,1234)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO segment_submissions(session_id,streamer_id,template_id,broadcast_start,updated_at)
                 VALUES(1,5,7,123,1)")
        .execute(&pool).await.unwrap();
    let base = test_context(cfg);
    Context::new(1, base.worker().clone(), pool, base.live_stream().clone())
}

async fn queue_file(ctx: &Context, file: &Path) -> i64 {
    std::fs::write(file, b"recording").unwrap();
    let id = store::insert_segment(ctx.pool(), 1, file.to_str().unwrap(), "flv", 0, 0).await.unwrap();
    sqlx::query("UPDATE segments SET state='finished',end_ms=300 WHERE id=?")
        .bind(id).execute(ctx.pool()).await.unwrap();
    let event = SegmentInfo::new(file.to_owned(), None, None, 0);
    enqueue(ctx, &event, false).await.unwrap();
    enqueue(ctx, &event, false).await.unwrap();
    sqlx::query("UPDATE segment_submission_parts SET state='uploaded',video_json=?,file_stamp=? WHERE segment_id=?")
        .bind(serde_json::to_string(&Video::new("uploaded-key")).unwrap())
        .bind(file_stamp(file).unwrap()).bind(id).execute(ctx.pool()).await.unwrap();
    id
}

fn receipt() -> Receipt {
    Receipt { aid: 42, bvid: Some("BVtest".into()), cid: Some(12) }
}

#[tokio::test]
async fn exact_broadcast_identity_and_account_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let pool = ctx.pool();
    assert_eq!(matching_session(pool, 5, 7, "room", Some(123)).await.unwrap(), Some(1));
    for (streamer, template, url, start) in [
        (5, 7, "room", None), (6, 7, "room", Some(123)),
        (5, 8, "room", Some(123)), (5, 7, "other", Some(123)), (5, 7, "room", Some(124)),
    ] {
        assert_eq!(matching_session(pool, streamer, template, url, start).await.unwrap(), None);
    }
    bind_account(pool, 1, 77).await.unwrap();
    assert!(bind_account(pool, 1, 88).await.is_err());
    let first = writer(1).lock_owned().await;
    assert!(writer(1).try_lock_owned().is_err());
    assert!(writer(2).try_lock_owned().is_ok());
    drop(first);
}

#[tokio::test]
async fn only_confirmed_file_is_cleaned_and_next_part_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let a = dir.path().join("first.flv");
    let b = dir.path().join("second.flv");
    let first = queue_file(&ctx, &a).await;
    let second = queue_file(&ctx, &b).await;
    let pool = ctx.pool();
    let part = next(pool, 1).await.unwrap().unwrap();
    assert_eq!((part.segment_id, part.part_no), (first, 1));
    state(pool, &part, "unknown").await.unwrap();
    assert!(clean(&ctx, &part).await.is_err());
    assert_eq!(retention::enforce_free_space(pool, 5000, now_ms(), |_| Ok(0)).await.unwrap(), 0);
    assert!(a.exists() && b.exists());
    acknowledge(pool, 1, &part, &receipt()).await.unwrap();
    assert!(acknowledge(pool, 1, &part, &receipt()).await.is_err());
    clean(&ctx, &part).await.unwrap();
    assert!(!a.exists() && b.exists());
    pool.close().await;
    let reopened = ConnectionManager::new_pool(dir.path().join("journal.db").to_str().unwrap()).await.unwrap();
    let part = next(&reopened, 1).await.unwrap().unwrap();
    assert_eq!((part.segment_id, part.part_no), (second, 2));
    assert!(part.video_json.is_some());
    let mut wrong = receipt();
    wrong.aid = 66;
    assert!(acknowledge(&reopened, 1, &part, &wrong).await.is_err());
    acknowledge(&reopened, 1, &part, &receipt()).await.unwrap();
    assert!(next(&reopened, 1).await.unwrap().is_none());
}

#[tokio::test]
async fn deferred_and_replaced_sources_are_protected() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config { retention_hours: 1, ..Config::default() }).await;
    let path = dir.path().join("retained.flv");
    queue_file(&ctx, &path).await;
    let part = next(ctx.pool(), 1).await.unwrap().unwrap();
    acknowledge(ctx.pool(), 1, &part, &receipt()).await.unwrap();
    clean(&ctx, &part).await.unwrap();
    assert!(path.exists());
    let state: String = sqlx::query_scalar("SELECT state FROM segments WHERE id=?")
        .bind(part.segment_id).fetch_one(ctx.pool()).await.unwrap();
    assert_eq!(state, "pending_delete");
    let path2 = dir.path().join("replaced.flv");
    queue_file(&ctx, &path2).await;
    let part = next(ctx.pool(), 1).await.unwrap().unwrap();
    acknowledge(ctx.pool(), 1, &part, &receipt()).await.unwrap();
    std::fs::write(&path2, b"new content after the transfer").unwrap();
    assert!(clean(&ctx, &part).await.is_err());
    assert!(path2.exists());
}
