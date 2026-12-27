//! Submit closed files in recording order. The session owns the archive, while
//! the recorder remains independent of transfer slots and Bilibili availability.
//! Persist the upload result before any non-idempotent API call. An ambiguous
//! write is reconciled by remote file identity, never retried as a new archive.
use super::*;
use crate::server::core::downloader::DownloaderType;
use crate::server::infrastructure::connection_pool::ConnectionPool;
use crate::server::infrastructure::context::Worker;
use crate::server::infrastructure::models::StreamerInfo;
use crate::server::workbench::{recorder::now_ms, segment_path, store};
use biliup::bilibili::Vid;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, Weak};
use tokio::sync::Mutex as AsyncMutex;

mod recovery;
pub(crate) use recovery::recover;
pub(crate) mod progress;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Policy {
    early: bool,
}

fn can_remove(steps: Option<&[HookStep]>) -> bool {
    match steps {
        None => true,
        Some([HookStep::Remove(cmd)]) => cmd == "rm",
        _ => false,
    }
}

fn policy(worker: &Worker) -> Option<Policy> {
    let config = worker.get_config();
    let room = worker.get_streamer();
    if !config.segment_submit
        || config.downloader == Some(DownloaderType::SyncDownloader)
        || worker.get_upload_config().as_ref()?.is_noop_uploader()
        || crate::server::fleet::ha::primary().is_some()
        || crate::server::fleet::ha::standby().is_some()
    {
        return None;
    }
    if room.downloaded_processor.as_ref().is_some_and(|steps| !steps.is_empty()) {
        warn!(room = room.id, "配置了整场下载后处理，本场仍统一投稿");
        return None;
    }
    let early = config.segment_cleanup
        && can_remove(room.postprocessor.as_deref())
        && config.auto_clip_after_live != Some(true);
    if config.segment_cleanup && !early {
        warn!(room = room.id, "保留原有后处理或下播自动切片，已停用分段提前清理");
    }
    Some(Policy { early })
}

async fn matching_session(
    pool: &ConnectionPool,
    streamer: i64,
    template: i64,
    url: &str,
    start: Option<i64>,
) -> sqlx::Result<Option<i64>> {
    let Some(start) = start.filter(|n| *n > 0) else { return Ok(None) };
    sqlx::query_scalar(
        "SELECT j.session_id FROM segment_submissions j
         JOIN stream_sessions s ON s.id=j.session_id
         WHERE j.streamer_id=? AND j.template_id=? AND s.url=? AND j.broadcast_start=?
           AND s.streamer_id=j.streamer_id AND s.kind='source' AND s.ended_at IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM session_group_members m WHERE m.source_session_id=s.id)
         ORDER BY s.id DESC LIMIT 1",
    )
    .bind(streamer).bind(template).bind(url).bind(start).fetch_optional(pool).await
}

pub(crate) async fn open_session(
    pool: &ConnectionPool,
    worker: &Worker,
    info: &StreamerInfo,
    start: Option<u64>,
) -> sqlx::Result<(store::OpenedSession, Option<Policy>)> {
    // The existing non-incremental flow always creates a new source session.
    let Some(mode) = policy(worker) else {
        return Ok((store::open_session(pool, worker.id(), info, now_ms(), 0).await?, None));
    };
    let template = worker.get_upload_config().as_ref().expect("checked by policy").id;
    let start = start.and_then(|n| i64::try_from(n).ok()).filter(|n| *n > 0);
    let previous = matching_session(pool, worker.id(), template, &info.url, start).await?;
    let session = match previous {
        Some(id) => store::OpenedSession { id, resumed: true },
        None => store::open_session(pool, worker.id(), info, now_ms(), 0).await?,
    };
    sqlx::query(
        "INSERT INTO segment_submissions
            (session_id,streamer_id,template_id,broadcast_start,early_cleanup,updated_at)
         VALUES(?,?,?,?,?,?)
         ON CONFLICT(session_id) DO UPDATE SET finished=0,
             early_cleanup=excluded.early_cleanup,updated_at=excluded.updated_at",
    )
    .bind(session.id).bind(worker.id()).bind(template).bind(start)
    .bind(mode.early).bind(now_ms()).execute(pool).await?;
    Ok((session, Some(mode)))
}

// A reconnect can start while the previous receiver is still draining. Only
// writers to the same archive serialize. Never hold the map across an await.
type Writers = HashMap<i64, Weak<AsyncMutex<()>>>;
static WRITERS: LazyLock<Mutex<Writers>> = LazyLock::new(Mutex::default);

fn writer(session: i64) -> Arc<AsyncMutex<()>> {
    let mut map = WRITERS.lock().unwrap_or_else(|e| e.into_inner());
    map.retain(|_, lock| lock.strong_count() > 0);
    if let Some(current) = map.get(&session).and_then(Weak::upgrade) {
        return current;
    }
    let current = Arc::new(AsyncMutex::new(()));
    map.insert(session, Arc::downgrade(&current));
    current
}

fn problem(msg: &str) -> Report<AppError> {
    Report::new(AppError::Custom(msg.to_owned()))
}

#[derive(sqlx::FromRow, Debug)]
struct Part {
    segment_id: i64,
    part_no: i64,
    state: String,
    paths_json: String,
    video_json: Option<String>,
}

impl Part {
    fn paths(&self) -> AppResult<Vec<PathBuf>> {
        let paths: Vec<PathBuf> = serde_json::from_str(&self.paths_json)
            .change_context(AppError::Unknown)?;
        if paths.is_empty() || paths.len() > 2 {
            return Err(problem("分段路径无效，已停止投稿"));
        }
        Ok(paths)
    }
}

async fn next(pool: &ConnectionPool, session: i64) -> sqlx::Result<Option<Part>> {
    sqlx::query_as(
        "SELECT segment_id,part_no,state,paths_json,video_json FROM segment_submission_parts
         WHERE session_id=? AND state!='confirmed' ORDER BY part_no LIMIT 1",
    ).bind(session).fetch_optional(pool).await
}

// Called in recorder order after the index writer has settled. Only completed
// files handed off by the recorder qualify. Never auto-upload directory matches.
pub(crate) async fn enqueue(ctx: &Context, event: &SegmentInfo, failed: bool) -> AppResult<()> {
    let requires_mask = crate::server::common::processing::masking::masking_required(
        &ctx.config(), &ctx.live_streamer().override_cfg,
    ) || crate::server::common::processing::requires_masking(
        ctx.live_streamer().segment_processor.as_deref().unwrap_or_default(),
    ) || crate::server::common::processing::masking::is_unmasked(&event.prev_file_path);
    let stamp = file_stamp(&event.prev_file_path).ok();
    let failed = failed || stamp.is_none();
    let paths = serde_json::to_string(&segment_paths(event)).change_context(AppError::Unknown)?;
    let path = segment_path(&event.prev_file_path);
    let id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM segments WHERE session_id=? AND path=? AND state='finished'
         ORDER BY id DESC LIMIT 1",
    ).bind(ctx.id()).bind(path.to_string_lossy().as_ref())
        .fetch_one(ctx.pool()).await.change_context(AppError::Custom(
            "找不到已关闭的录像分段，已保留本地文件".into(),
        ))?;
    sqlx::query(
        "INSERT INTO segment_submission_parts(session_id,segment_id,part_no,state,paths_json,needs_mask,file_stamp)
         SELECT ?1,?2,coalesce(max(part_no),0)+1,?3,?4,?5,?6
           FROM segment_submission_parts WHERE session_id=?1
         ON CONFLICT(segment_id) DO NOTHING",
    ).bind(ctx.id()).bind(id).bind(if failed { "failed" } else { "queued" }).bind(paths)
        .bind(requires_mask).bind(stamp)
        .execute(ctx.pool()).await.change_context(AppError::Unknown)?;
    Ok(())
}

async fn state(pool: &ConnectionPool, part: &Part, to: &str) -> AppResult<()> {
    let updated = sqlx::query("UPDATE segment_submission_parts SET state=? WHERE segment_id=?")
        .bind(to).bind(part.segment_id).execute(pool).await.change_context(AppError::Unknown)?;
    if updated.rows_affected() != 1 {
        return Err(problem("分段记录已不存在，停止本次投稿"));
    }
    Ok(())
}

async fn prepare(ctx: &Context, part: &Part) -> AppResult<()> {
    let paths = part.paths()?;
    let event = SegmentInfo::new(paths[0].clone(), paths.get(1).cloned(), None, part.part_no as usize - 1);
    let hooks = ctx.live_streamer().segment_processor.as_deref().unwrap_or_default();
    let (masked, stamp): (bool, String) = sqlx::query_as(
        "SELECT needs_mask,file_stamp FROM segment_submission_parts WHERE segment_id=?",
    ).bind(part.segment_id).fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
    if file_stamp(&paths[0])? != stamp || (masked
        && !crate::server::common::processing::masking::is_unmasked(&paths[0])
        && !crate::server::common::processing::masking::masking_required(
            &ctx.config(), &ctx.live_streamer().override_cfg,
        ) && !crate::server::common::processing::requires_masking(hooks))
    {
        state(ctx.pool(), part, "failed").await?;
        return Err(problem("待处理文件或遮挡配置已变化，保留录像并暂停投稿"));
    }
    state(ctx.pool(), part, "preparing").await?;
    match prepare_segment(event, hooks, ctx).await {
        Ok(Some(paths)) => {
            let path = paths.first().ok_or_else(|| problem("分段处理缺少输出文件"))?;
            verify_path(ctx, part, path).await?;
            prepare_segment_audio(ctx, path).await?;
            let stamp = file_stamp(path)?;
            let json = serde_json::to_string(&paths).change_context(AppError::Unknown)?;
            sqlx::query("UPDATE segment_submission_parts SET paths_json=?,file_stamp=?,state='ready' WHERE segment_id=?")
                .bind(json).bind(stamp).bind(part.segment_id).execute(ctx.pool()).await
                .change_context(AppError::Unknown)?;
        }
        Ok(None) => {
            // Only filtered inputs reach this branch. Close the numbering gap in
            // a transaction before any subsequent segment can be appended.
            let mut tx = ctx.pool().begin().await.change_context(AppError::Unknown)?;
            sqlx::query("DELETE FROM segment_submission_parts WHERE segment_id=?")
                .bind(part.segment_id).execute(&mut *tx).await.change_context(AppError::Unknown)?;
            let later = sqlx::query_scalar::<_, i64>(
                "SELECT part_no FROM segment_submission_parts WHERE session_id=? AND part_no>? ORDER BY part_no",
            ).bind(ctx.id()).bind(part.part_no).fetch_all(&mut *tx).await.change_context(AppError::Unknown)?;
            for number in later {
                sqlx::query("UPDATE segment_submission_parts SET part_no=part_no-1 WHERE session_id=? AND part_no=?")
                    .bind(ctx.id()).bind(number).execute(&mut *tx).await.change_context(AppError::Unknown)?;
            }
            tx.commit().await.change_context(AppError::Unknown)?;
        }
        Err(error) => {
            state(ctx.pool(), part, "failed").await?;
            return Err(error);
        }
    }
    Ok(())
}

fn file_stamp(path: &Path) -> AppResult<String> {
    let meta = std::fs::symlink_metadata(path).change_context(AppError::Unknown)?;
    if !meta.is_file() {
        return Err(problem("分段不是普通文件，停止自动处理"));
    }
    let modified = meta.modified().change_context(AppError::Unknown)?
        .duration_since(std::time::UNIX_EPOCH).change_context(AppError::Unknown)?;
    let stamp = format!("{}:{}", meta.len(), modified.as_nanos());
    #[cfg(unix)]
    let stamp = {
        use std::os::unix::fs::MetadataExt;
        format!("{stamp}:{}:{}", meta.dev(), meta.ino())
    };
    Ok(stamp)
}

async fn verify_path(ctx: &Context, part: &Part, path: &Path) -> AppResult<()> {
    let tracked = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM segments s WHERE s.id=? AND s.session_id=?
           AND s.path=? AND s.state='finished'
           AND NOT EXISTS(SELECT 1 FROM segments other
               WHERE other.path=s.path AND other.id!=s.id AND other.state IN
                 ('recording','finished','pending_delete')))",
    ).bind(part.segment_id).bind(ctx.id()).bind(segment_path(path).to_string_lossy().as_ref())
        .fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
    if !tracked || crate::server::common::processing::masking::is_unmasked(path) {
        return Err(problem("分段路径发生变化或尚未完成处理，已保留录像"));
    }
    Ok(())
}

async fn transfer(ctx: &Context, api: &UploadContext, part: &Part) -> AppResult<Video> {
    if let Some(json) = &part.video_json {
        return serde_json::from_str(json).change_context(AppError::Unknown);
    }
    let paths = part.paths()?;
    verify_path(ctx, part, &paths[0]).await?;
    let stamp: String = sqlx::query_scalar(
        "SELECT file_stamp FROM segment_submission_parts WHERE segment_id=?",
    ).bind(part.segment_id).fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
    state(ctx.pool(), part, "uploading").await?;
    let retries = upload_retries(ctx.config().max_upload_limit);
    let video = match retry_on_network_error(&paths[0], retries, || async {
        if file_stamp(&paths[0])? != stamp {
            return Err(problem("待上传的分段文件已变化，停止投稿"));
        }
        let video = upload_prepared_file_with_progress(&paths[0], api, |_| true).await?;
        if file_stamp(&paths[0])? != stamp {
            return Err(problem("上传过程中分段文件已变化，停止投稿"));
        }
        Ok(video)
    }).await {
        Ok(video) => video,
        Err(e) => {
            state(ctx.pool(), part, "failed").await?;
            return Err(e);
        }
    };
    let data = serde_json::to_string(&video).change_context(AppError::Unknown)?;
    sqlx::query("UPDATE segment_submission_parts SET video_json=?,state='uploaded' WHERE segment_id=?")
        .bind(data).bind(part.segment_id).execute(ctx.pool()).await
        .change_context(AppError::Unknown)?;
    Ok(video)
}

#[derive(Debug, Clone)]
struct Receipt {
    aid: i64,
    bvid: Option<String>,
    cid: Option<i64>,
}

fn archive_id(receipt: &Receipt) -> String {
    receipt.bvid.clone().filter(|v| !v.is_empty()).unwrap_or_else(|| format!("av{}", receipt.aid))
}

// Only append to a verified prefix. Preserve existing remote part metadata
// (especially cid), title and cover. Never remove somebody's manual edits.
fn check_remote(
    remote: &[Video], previous: &[(String, Option<i64>)], new: &Video,
) -> AppResult<bool> {
    if remote.len() < previous.len() || !remote.iter().zip(previous).all(|(v, (name, cid))| {
        v.cid.is_some_and(|n| n > 0)
            && match cid {
                Some(old) => v.cid == Some(*old as u64),
                None => !name.is_empty() && v.filename == *name,
            }
    }) {
        return Err(problem("远端分 P 尚未就绪或顺序已变化，暂停追加"));
    }
    if new.filename.is_empty() || remote[..previous.len()].iter().any(|v| v.filename == new.filename) {
        return Err(problem("分段上传标识为空或已被其他分 P 使用"));
    }
    if remote.len() == previous.len() {
        return Ok(false);
    }
    if remote.len() == previous.len() + 1 && remote[previous.len()].filename == new.filename {
        return Ok(true);
    }
    Err(problem("稿件包含未识别的分 P，请核对后再追加"))
}

async fn acknowledge(pool: &ConnectionPool, session: i64, part: &Part, receipt: &Receipt) -> AppResult<()> {
    // Both writes must survive restart before a file is eligible for removal.
    let mut tx = pool.begin().await.change_context(AppError::Unknown)?;
    let result = sqlx::query(
        "UPDATE segment_submissions SET aid=?1,bvid=COALESCE(?2,bvid),confirmed_parts=?3,updated_at=?4
         WHERE session_id=?5 AND confirmed_parts=?3-1 AND (aid=?1 OR (aid IS NULL AND ?3=1))",
    ).bind(receipt.aid).bind(&receipt.bvid).bind(part.part_no).bind(now_ms()).bind(session)
        .execute(&mut *tx).await.change_context(AppError::Unknown)?;
    if result.rows_affected() != 1 {
        return Err(problem("稿件或分 P 序号冲突，禁止清理"));
    }
    let result = sqlx::query(
        "UPDATE segment_submission_parts SET state='confirmed',cid=?
         WHERE session_id=? AND part_no=? AND segment_id=? AND video_json IS NOT NULL
           AND state IN ('uploaded','submitting','unknown')",
    ).bind(receipt.cid).bind(session).bind(part.part_no).bind(part.segment_id)
        .execute(&mut *tx).await.change_context(AppError::Unknown)?;
    if result.rows_affected() != 1 {
        return Err(problem("无法确认分段提交状态，禁止清理"));
    }
    tx.commit().await.change_context(AppError::Unknown)
}

// The archive boundary is separate from file transfer. Tests exercise lost
// replies and read-after-write reconciliation without accessing a real account.
trait Archive {
    fn client(&self) -> &BiliBili;
    async fn read(&self, aid: u64) -> AppResult<Studio> {
        self.client().studio_data(&Vid::Aid(aid), None).await.change_context(AppError::Unknown)
    }
    async fn find(&self, video: &Video) -> AppResult<Receipt> {
        recovery::find_first(self.client(), video).await
    }
    async fn submit(&self, studio: &Studio, method: Option<&str>) -> AppResult<ResponseData> {
        submit_to_bilibili(self.client(), studio, method).await
    }
    async fn edit(&self, studio: &Studio, method: Option<&str>) -> AppResult<()> {
        edit_to_bilibili(self.client(), studio, method).await?;
        Ok(())
    }
}

impl Archive for BiliBili {
    fn client(&self) -> &BiliBili {
        self
    }
}

async fn publish(
    ctx: &Context, api: &impl Archive, template: &UploadStreamer, part: &Part, video: Video,
) -> AppResult<Receipt> {
    let pool = ctx.pool();
    let (aid, bvid, count): (Option<i64>, Option<String>, i64) = sqlx::query_as(
        "SELECT aid,bvid,confirmed_parts FROM segment_submissions WHERE session_id=?",
    ).bind(ctx.id()).fetch_one(pool).await.change_context(AppError::Unknown)?;
    if count + 1 != part.part_no || video.filename.is_empty() {
        return Err(problem("分段顺序或上传凭据异常"));
    }
    let uncertain = matches!(part.state.as_str(), "submitting" | "unknown");
    let submit_api = ctx.config().submit_api;
    if let Some(aid) = aid {
        let previous: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT json_extract(video_json,'$.filename'),cid FROM segment_submission_parts
             WHERE session_id=? AND state='confirmed' ORDER BY part_no",
        ).bind(ctx.id()).fetch_all(pool).await.change_context(AppError::Unknown)?;
        if previous.len() as i64 != count {
            return Err(problem("分段投稿历史不完整，停止追加"));
        }
        let mut studio = api.read(aid as u64).await?;
        if studio.aid != Some(aid as u64) {
            return Err(problem("远端稿件 ID 不匹配"));
        }
        let found = check_remote(&studio.videos, &previous, &video)?;
        for (i, existing) in studio.videos.iter().take(previous.len()).enumerate() {
            if previous[i].1.is_none() {
                sqlx::query("UPDATE segment_submission_parts SET cid=? WHERE session_id=? AND part_no=?")
                    .bind(existing.cid.map(|v| v as i64)).bind(ctx.id()).bind(i as i64 + 1)
                    .execute(pool).await.change_context(AppError::Unknown)?;
            }
        }
        if found {
            let cid = studio.videos.last().and_then(|v| v.cid).map(|v| v as i64);
            return Ok(Receipt { aid, bvid, cid });
        }
        if uncertain {
            return Err(problem("追加结果待核实，远端尚未找到本段，暂不重复提交"));
        }
        studio.videos.push(video);
        state(pool, part, "submitting").await?;
        api.edit(&studio, submit_api.as_deref()).await?;
        return Ok(Receipt { aid, bvid, cid: None });
    }

    if uncertain {
        // Lost first response: a title or a coincident publication time is
        // insufficient proof. Match an exact UPOS filename on this account.
        return api.find(&video).await;
    }
    let mut recorder = ctx.recorder(ctx.streamer_info().clone());
    recorder.filename_prefix = template.title.clone();
    let (studio, cover) = build_live_studio(template, api.client(), vec![video], &recorder, &ctx.live_cover).await;
    if let Some(task) = TaskObservation::current() {
        task.title(&studio.title);
    }
    state(pool, part, "submitting").await?;
    let result = api.submit(&studio, submit_api.as_deref()).await?;
    let aid = i64::try_from(aid_from_submit(&result)?).change_context(AppError::Unknown)?;
    if aid <= 0 || result.code != 0 {
        return Err(problem("首 P 返回的稿件信息无效，已保留录像"));
    }
    let bvid = result.data.as_ref().and_then(|data| data["bvid"].as_str())
        .filter(|s| s.starts_with("BV")).map(str::to_owned);
    cover.cleanup().await;
    Ok(Receipt { aid, bvid, cid: None })
}

async fn checked_files(ctx: &Context, part: &Part) -> AppResult<Vec<PathBuf>> {
    let paths = part.paths()?;
    let stamp: String = sqlx::query_scalar(
        "SELECT file_stamp FROM segment_submission_parts WHERE session_id=? AND segment_id=?
         AND state='confirmed' AND cleaned=0",
    ).bind(ctx.id()).bind(part.segment_id).fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
    verify_path(ctx, part, &paths[0]).await?;
    if file_stamp(&paths[0])? != stamp {
        return Err(problem("上传后的本地文件已变化，取消清理"));
    }
    if let Some(danmaku) = paths.get(1) {
        let owned: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM segments s
             WHERE s.id=? AND s.danmaku_path=? AND s.danmaku_path<>s.path
             AND NOT EXISTS(SELECT 1 FROM segments other WHERE other.id<>s.id
                  AND (other.path=s.danmaku_path OR other.danmaku_path=s.danmaku_path)
                  AND other.state IN ('recording','finished','pending_delete')))",
        ).bind(part.segment_id).bind(segment_path(danmaku).to_string_lossy().as_ref())
            .fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
        if !owned {
            return Err(problem("弹幕归属已变化，保留本地分段"));
        }
    }
    Ok(paths)
}

async fn clean(ctx: &Context, part: &Part) -> AppResult<()> {
    let paths = checked_files(ctx, part).await?;
    let refs = paths.iter().map(PathBuf::as_path).collect::<Vec<_>>();
    let retention = Retention::after_upload(ctx.pool().clone(), &ctx.config());
    let outcome = crate::server::workbench::retention::remove(&retention, &refs)
        .await.change_context(AppError::Unknown)?;
    info!(session = ctx.id(), part = part.part_no, ?outcome, "分段清理结果");
    Ok(())
}

async fn bind_account(pool: &ConnectionPool, session: i64, mid: u64) -> AppResult<()> {
    if mid == 0 {
        return Err(problem("投稿账号无效，保留录像并暂停投稿"));
    }
    let result = sqlx::query(
        "UPDATE segment_submissions SET account_id=?1 WHERE session_id=?2
         AND (account_id IS NULL OR account_id=?1)",
    ).bind(mid.to_string()).bind(session).execute(pool).await.change_context(AppError::Unknown)?;
    if result.rows_affected() != 1 {
        return Err(problem("投稿账号已变化或无效，保留录像并暂停投稿"));
    }
    Ok(())
}

async fn submit_uploaded(
    ctx: &Context, api: &impl Archive, template: &UploadStreamer, part: &Part,
    video: Video, policy: Policy,
) -> AppResult<()> {
    let receipt = match publish(ctx, api, template, part, video).await {
        Ok(r) => r,
        Err(error) => {
            sqlx::query("UPDATE segment_submission_parts SET state='unknown'
                         WHERE segment_id=? AND state='submitting'")
                .bind(part.segment_id).execute(ctx.pool()).await.change_context(AppError::Unknown)?;
            return Err(error);
        }
    };
    acknowledge(ctx.pool(), ctx.id(), part, &receipt).await?;
    let archive = archive_id(&receipt);
    info!(session = ctx.id(), part = part.part_no, %archive, "分段投稿已确认");
    let paths = part.paths()?;
    if let Some(task) = TaskObservation::current() {
        task.bvid(&archive);
        task.phase("processing");
    }
    remember_parts(ctx, &archive, std::iter::once((&paths[0], Some(part.part_no)))).await;
    if policy.early {
        // An I/O failure must never turn an accepted submission into a retry.
        if let Err(e) = clean(ctx, part).await {
            warn!(error=?e, session=ctx.id(), part=part.part_no, "分段已投稿，清理未完成");
        }
    }
    Ok(())
}

async fn drain(
    ctx: &Context, template: &UploadStreamer, policy: Policy,
    client: &mut Option<UploadContext>,
) -> AppResult<()> {
    while let Some(part) = next(ctx.pool(), ctx.id()).await.change_context(AppError::Unknown)? {
        match part.state.as_str() {
            "queued" => {
                prepare(ctx, &part).await?;
                continue;
            }
            "preparing" | "failed" => {
                return Err(problem("前序分段未完成或处理失败，后续分段已保留，等待核对"));
            }
            _ => {}
        }
        if client.is_none() {
            let api = initialize_upload_context(&ctx.config(), ctx.stateless_client(), template).await?;
            bind_account(ctx.pool(), ctx.id(), api.bilibili.login_info.token_info.mid).await?;
            *client = Some(api);
        }
        let api = client.as_ref().expect("initialized");
        let video = transfer(ctx, api, &part).await?;
        submit_uploaded(ctx, &api.bilibili, template, &part, video, policy).await?;
    }
    Ok(())
}

async fn finish(ctx: &Context, policy: Policy) -> AppResult<()> {
    if !policy.early {
        let rows: Vec<Part> = sqlx::query_as(
            "SELECT p.segment_id,p.part_no,p.state,p.paths_json,p.video_json
             FROM segment_submission_parts p JOIN segments s ON s.id=p.segment_id
             WHERE p.session_id=? AND p.state='confirmed' AND p.cleaned=0 AND p.handled=0
               AND s.state='finished' ORDER BY p.part_no",
        ).bind(ctx.id()).fetch_all(ctx.pool()).await.change_context(AppError::Unknown)?;
        let mut paths = Vec::new();
        for part in &rows {
            paths.extend(checked_files(ctx, part).await?);
        }
        if let Some(last) = rows.last() {
            // Claim before invoking a potentially non-idempotent command. A
            // reconnect must not send a webhook or move these files again.
            sqlx::query("UPDATE segment_submission_parts SET handled=1
                         WHERE session_id=? AND part_no<=? AND state='confirmed'")
                .bind(ctx.id()).bind(last.part_no).execute(ctx.pool()).await
                .change_context(AppError::Unknown)?;
            execute_postprocessor(paths, ctx).await?;
        }
    }
    sqlx::query("UPDATE segment_submissions SET finished=1,updated_at=? WHERE session_id=?
                 AND NOT EXISTS(SELECT 1 FROM segment_submission_parts WHERE session_id=? AND state!='confirmed')")
        .bind(now_ms()).bind(ctx.id()).bind(ctx.id()).execute(ctx.pool()).await.change_context(AppError::Unknown)?;
    Ok(())
}

async fn process_pending(
    ctx: &Context, template: &UploadStreamer, policy: Policy, client: &mut Option<UploadContext>,
) -> AppResult<()> {
    // Read-only archive reconciliation can safely be repeated while an edit
    // propagates. A write that lost its response remains 'unknown' on disk.
    for delay in [2, 8, 30] {
        match drain(ctx, template, policy, client).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                let waiting = next(ctx.pool(), ctx.id()).await.change_context(AppError::Unknown)?;
                if !waiting.is_some_and(|p| matches!(p.state.as_str(), "uploaded" | "unknown" | "submitting")) {
                    return Err(error);
                }
                let wait = Duration::from_secs(delay);
                if let Some(task) = TaskObservation::current() {
                    task.retry(wait, "等待核实稿件和分 P 状态");
                }
                warn!(error=?error, delay, "等待核实稿件和分 P 状态");
                tokio::time::sleep(wait).await;
            }
        }
    }
    drain(ctx, template, policy, client).await
}

pub(crate) async fn run<S: Stream<Item = SegmentInfo>>(
    rx: S, ctx: &Context, template: &UploadStreamer, policy: Policy,
) -> AppResult<()> {
    let _owner = writer(ctx.id()).lock_owned().await;
    let mut client = None;
    let mut result = Ok(());
    pin!(rx);
    // The channel is a wake-up signal. A backlog (including an older part
    // restored on restart) always drains from the durable head in order.
    while rx.next().await.is_some() {
        result = process_pending(ctx, template, policy, &mut client).await;
        if let Err(error) = &result {
            error!(session=ctx.id(), ?error, "分段投稿暂停，本地录像已保留");
        }
        if let Some(task) = TaskObservation::current() {
            task.phase(if result.is_ok() { "waiting_segment" } else { "segment_blocked" });
        }
    }
    result?;
    if next(ctx.pool(), ctx.id()).await.change_context(AppError::Unknown)?.is_some() {
        return Err(problem("存在未确认的录像分段，已保留文件"));
    }
    finish(ctx, policy).await
}

#[cfg(test)]
mod tests;
