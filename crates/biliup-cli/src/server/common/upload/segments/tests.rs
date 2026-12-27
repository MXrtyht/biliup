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

struct SimulatedArchive {
    client: BiliBili,
    videos: Mutex<Vec<Video>>,
    writes: Mutex<Vec<&'static str>>,
    lose_first_reply: bool,
}

impl SimulatedArchive {
    fn new(lose_first_reply: bool) -> Self {
        Self {
            client: super::super::credit_tests::fake_bilibili(),
            videos: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
            lose_first_reply,
        }
    }
}

impl Archive for SimulatedArchive {
    fn client(&self) -> &BiliBili { &self.client }

    async fn read(&self, aid: u64) -> AppResult<Studio> {
        assert_eq!(aid, 42);
        Ok(serde_json::from_value(serde_json::json!({
            "aid": aid, "title": "主播改了标题", "tid": 27,
            "cover": "first-cover", "videos": self.videos.lock().unwrap().clone(),
        })).unwrap())
    }

    async fn find(&self, video: &Video) -> AppResult<Receipt> {
        let remote = self.videos.lock().unwrap();
        if remote.len() != 1 || remote[0].filename != video.filename {
            return Err(problem("no matching archive"));
        }
        Ok(receipt())
    }

    async fn submit(&self, studio: &Studio, _: Option<&str>) -> AppResult<ResponseData> {
        self.writes.lock().unwrap().push("create");
        assert_eq!(studio.videos.len(), 1);
        let mut first = studio.videos[0].clone();
        assert!(first.cid.is_none());
        first.cid = Some(12);
        self.videos.lock().unwrap().push(first);
        if self.lose_first_reply {
            return Err(problem("simulated timeout after creation"));
        }
        Ok(serde_json::from_value(serde_json::json!({
            "code": 0, "message": "ok", "data": {"aid": 42, "bvid": "BVtest"}
        })).unwrap())
    }

    async fn edit(&self, studio: &Studio, _: Option<&str>) -> AppResult<()> {
        self.writes.lock().unwrap().push("edit");
        assert_eq!(studio.aid, Some(42));
        assert_eq!(studio.cover, "first-cover");
        assert_eq!(studio.title, "主播改了标题");
        assert_eq!(studio.videos.len(), 2);
        assert_eq!(studio.videos[0].cid, Some(12));
        let mut second = studio.videos[1].clone();
        assert!(second.cid.is_none());
        second.cid = Some(13);
        self.videos.lock().unwrap().push(second);
        Err(problem("simulated timeout after edit"))
    }
}

async fn publish_head(ctx: &Context, api: &SimulatedArchive) -> AppResult<()> {
    let part = next(ctx.pool(), ctx.id()).await.unwrap().unwrap();
    let video: Video = serde_json::from_str(part.video_json.as_ref().unwrap()).unwrap();
    let template = super::super::credit_tests::template("", serde_json::Value::Null);
    submit_uploaded(ctx, api, &template, &part, video, Policy { early: true }).await
}

#[tokio::test]
async fn create_while_live_then_append_and_reconcile_lost_edit_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let api = SimulatedArchive::new(false);
    let first = dir.path().join("one.flv");
    let second = dir.path().join("two.flv");
    sqlx::query("UPDATE stream_sessions SET ended_at=NULL WHERE id=1")
        .execute(ctx.pool()).await.unwrap();
    queue_file(&ctx, &first).await;
    std::fs::write(&second, b"next part still being recorded").unwrap();
    publish_head(&ctx, &api).await.unwrap();
    assert!(!first.exists() && second.exists());
    let id = queue_file(&ctx, &second).await;
    sqlx::query("UPDATE segment_submission_parts SET video_json=? WHERE segment_id=?")
        .bind(serde_json::to_string(&Video::new("second-key")).unwrap())
        .bind(id).execute(ctx.pool()).await.unwrap();
    assert!(publish_head(&ctx, &api).await.is_err());
    assert_eq!(next(ctx.pool(), 1).await.unwrap().unwrap().state, "unknown");
    assert!(second.exists());
    publish_head(&ctx, &api).await.unwrap();
    assert!(!second.exists());
    assert_eq!(*api.writes.lock().unwrap(), ["create", "edit"]);
    let row: (i64, String, i64) = sqlx::query_as(
        "SELECT aid,bvid,confirmed_parts FROM segment_submissions WHERE session_id=1",
    ).fetch_one(ctx.pool()).await.unwrap();
    assert_eq!(row, (42, "BVtest".to_owned(), 2));
}

#[tokio::test]
async fn missing_first_receipt_never_creates_a_second_archive() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let api = SimulatedArchive::new(true);
    let path = dir.path().join("first.flv");
    queue_file(&ctx, &path).await;
    assert!(publish_head(&ctx, &api).await.is_err());
    assert!(path.exists());
    let first = api.videos.lock().unwrap().pop().unwrap();
    assert!(publish_head(&ctx, &api).await.is_err());
    assert!(path.exists());
    api.videos.lock().unwrap().push(first);
    publish_head(&ctx, &api).await.unwrap();
    assert!(!path.exists());
    assert_eq!(*api.writes.lock().unwrap(), ["create"]);
}

#[tokio::test]
async fn unchanged_policy_cannot_authorize_removal_of_replaced_files_at_end() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let path = dir.path().join("kept.flv");
    queue_file(&ctx, &path).await;
    let part = next(ctx.pool(), 1).await.unwrap().unwrap();
    acknowledge(ctx.pool(), 1, &part, &receipt()).await.unwrap();
    std::fs::write(&path, b"replacement").unwrap();
    assert!(finish(&ctx, Policy { early: false }).await.is_err());
    assert!(path.exists());
}

#[tokio::test]
async fn progress_keeps_recording_and_upload_separate_from_publication() {
    use crate::server::common::upload_observation::UploadObservations;
    let dir = tempfile::tempdir().unwrap();
    let ctx = fixture(dir.path(), Config::default()).await;
    let pool = ctx.pool();
    let file = dir.path().join("first.flv");
    queue_file(&ctx, &file).await;
    store::insert_segment(pool, 1, "next.flv", "flv", 300, 300).await.unwrap();
    let observations = UploadObservations::new(pool.clone());
    let guard = observations.register(NewTask {
        source: "automatic", scheduler_group: "automatic-pool", title: "test",
        streamer_name: None, session_id: Some(1), template_name: None, fifo: false,
    });
    let mut task = observations.detail_cached(guard.observation().id()).unwrap().task;
    progress::attach(pool, vec![&mut task]).await.unwrap();
    let before = serde_json::to_value(&task).unwrap();
    assert_eq!(before["segment_progress"]["confirmed"], 0);
    assert_eq!(before["segment_progress"]["parts"][0]["state"], "uploaded");
    assert_eq!(before["segment_progress"]["parts"][1]["state"], "recording");
    let part = next(pool, 1).await.unwrap().unwrap();
    acknowledge(pool, 1, &part, &receipt()).await.unwrap();
    clean(&ctx, &part).await.unwrap();
    let mut task = observations.detail_cached(guard.observation().id()).unwrap().task;
    progress::attach(pool, vec![&mut task]).await.unwrap();
    let after = serde_json::to_value(&task).unwrap();
    assert_eq!(after["bvid"], "BVtest");
    assert_eq!(after["segment_progress"]["confirmed"], 1);
    assert_eq!(after["segment_progress"]["parts"][0]["local"], "deleted");
    assert_eq!(after["segment_progress"]["parts"][0]["name"], "first.flv");
    assert_eq!(after["segment_progress"]["parts"][1]["state"], "recording");
}
