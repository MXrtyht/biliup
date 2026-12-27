use super::*;
use crate::server::infrastructure::service_register::ServiceRegister;
use biliup::downloader::live::{DownloaderHint, LiveStream};

pub(super) async fn find_first(bili: &BiliBili, video: &Video) -> AppResult<Receipt> {
    let archives = bili.recent_archives("", 1, Some(1)).await.change_context(AppError::Unknown)?;
    for archive in archives.into_iter().take(8) {
        let studio = bili.studio_data(&Vid::Aid(archive.aid), None).await
            .change_context(AppError::Unknown)?;
        if studio.aid == Some(archive.aid) && studio.videos.len() == 1
            && studio.videos[0].filename == video.filename
        {
            return Ok(Receipt {
                aid: archive.aid as i64,
                bvid: Some(archive.bvid),
                cid: studio.videos[0].cid.map(|id| id as i64),
            });
        }
    }
    Err(problem("首 P 结果不确定，找不到匹配的远端文件，已停止自动重投"))
}

#[derive(sqlx::FromRow)]
struct Interrupted {
    session_id: i64,
    streamer_id: i64,
    template_id: i64,
    name: String,
    url: String,
    title: String,
    date: chrono::DateTime<chrono::Utc>,
    live_cover_path: String,
    early_cleanup: bool,
    aid: Option<i64>,
}

impl Interrupted {
    fn context(self, worker: Arc<Worker>, pool: ConnectionPool, mode: Policy) -> Context {
        // Only the original title, cover and date are used by submission. Never
        // persist signed CDN URLs, cookies or live request headers for recovery.
        let stream = LiveStream {
            name: self.name,
            url: self.url,
            title: self.title,
            date: self.date,
            live_cover_url: self.live_cover_path,
            avatar_url: None,
            raw_stream_url: String::new(),
            platform: String::new(),
            stream_headers: Default::default(),
            suffix: String::new(),
            danmaku: None,
            downloader_hint: DownloaderHint::StreamGears,
            runtime_options: None,
        };
        let mut ctx = Context::new(self.session_id, worker, pool, stream);
        ctx.segment_policy = Some(mode);
        if self.aid.is_none() && ctx.config().use_live_cover == Some(true)
            && !ctx.streamer_info().live_cover_path.is_empty()
            && ctx.upload_config().as_ref().is_some_and(|t| t.cover_path.as_deref().unwrap_or("").trim().is_empty())
        {
            ctx.live_cover = SessionCover::start(ctx.id(), ctx.streamer_info().live_cover_path.clone(),
                ctx.stateless_client().client.clone());
        }
        ctx
    }
}

async fn resume(ctx: &Context, mode: Policy) -> AppResult<()> {
    let template = ctx.upload_config().as_ref().ok_or_else(|| problem("找不到投稿模板"))?;
    let mut client = None;
    process_pending(ctx, template, mode, &mut client).await?;
    // A crash after the acknowledgement but before removal is safe to replay.
    // Arbitrary hooks and moves have no idempotency contract; never replay them.
    if mode.early {
        let confirmed: Vec<Part> = sqlx::query_as(
            "SELECT p.segment_id,p.part_no,p.state,p.paths_json,p.video_json
             FROM segment_submission_parts p JOIN segments s ON s.id=p.segment_id
             WHERE p.session_id=? AND p.state='confirmed' AND p.cleaned=0 AND s.state='finished'",
        ).bind(ctx.id()).fetch_all(ctx.pool()).await.change_context(AppError::Unknown)?;
        for part in confirmed {
            clean(ctx, &part).await?;
        }
    }
    // A live recorder may have reclaimed the source in the meantime.
    let ended = sqlx::query_scalar::<_, bool>(
        "SELECT ended_at IS NOT NULL FROM stream_sessions WHERE id=?",
    ).bind(ctx.id()).fetch_one(ctx.pool()).await.change_context(AppError::Unknown)?;
    if ended && (mode.early || can_remove(ctx.live_streamer().postprocessor.as_deref())) {
        finish(ctx, mode).await?;
    }
    Ok(())
}

// Keep the task set owned by the server so shutdown also stops recovery.
pub(crate) async fn recover(services: &ServiceRegister) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    let rows: Vec<Interrupted> = match sqlx::query_as(
        "SELECT j.session_id,j.streamer_id,j.template_id,s.name,s.url,s.title,s.date,s.live_cover_path,
                j.early_cleanup,j.aid FROM segment_submissions j
         JOIN stream_sessions s ON s.id=j.session_id AND s.streamer_id=j.streamer_id
         WHERE j.finished=0 AND s.kind='source'
           AND EXISTS(SELECT 1 FROM segment_submission_parts p WHERE p.session_id=j.session_id
                      AND (p.state!='confirmed' OR (j.early_cleanup=1 AND p.cleaned=0)))
         ORDER BY j.session_id",
    ).fetch_all(&services.pool).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(?e, "读取未完成的分段投稿失败");
            return tasks;
        }
    };
    for row in rows {
        let Some(worker) = services.managers.get_room_by_id(row.streamer_id).await else { continue };
        let Some(mut mode) = policy(&worker) else { continue };
        if worker.get_streamer().url != row.url
            || worker.get_upload_config().as_ref().map(|t| t.id) != Some(row.template_id)
        {
            warn!(session=row.session_id, "录制房间或模板已变化，保留分段等待处理");
            continue;
        }
        // Never enable early deletion retroactively.
        mode.early &= row.early_cleanup;
        let Ok(owner) = writer(row.session_id).try_lock_owned() else { continue };
        let ctx = row.context(worker, services.pool.clone(), mode);
        let slots = services.managers.upload_slots();
        tasks.spawn(async move {
            let _guard = owner;
            let work = with_transfer_pool(slots, resume(&ctx, mode));
            let outcome = if let Some(task) = observe_context(&ctx, "automatic", "automatic-pool", true) {
                let result = task.scope(work).await;
                task.finish_result(&result);
                result
            } else {
                work.await
            };
            if let Err(e) = outcome {
                error!(session=ctx.id(), error=?e, "未完成的分段投稿已保留");
            }
        });
    }
    tasks
}
