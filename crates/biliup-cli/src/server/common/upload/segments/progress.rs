//! Queue progress comes from the publication journal, never the UPOS byte counters.
use super::*;
use crate::server::common::upload_observation::TaskView;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Progress {
    confirmed: i64,
    early_cleanup: bool,
    parts: Vec<Row>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Row {
    name: String,
    number: Option<i64>,
    state: String,
    local: String,
    bytes: Option<i64>,
}

#[derive(sqlx::FromRow)]
struct Entry {
    session_id: i64,
    confirmed_parts: i64,
    early_cleanup: bool,
    aid: Option<i64>,
    bvid: Option<String>,
    path: String,
    part_no: Option<i64>,
    state: Option<String>,
    local: String,
    bytes: Option<i64>,
}

pub(crate) async fn attach(pool: &ConnectionPool, mut tasks: Vec<&mut TaskView>) -> sqlx::Result<()> {
    tasks.retain(|t| t.source == "automatic" && t.session_id.is_some());
    if tasks.is_empty() { return Ok(()) }
    let ids: Vec<_> = tasks.iter().filter_map(|t| t.session_id).collect();
    let entries: Vec<Entry> = sqlx::query_as(
        "SELECT j.session_id,j.confirmed_parts,j.early_cleanup,j.aid,j.bvid,
                g.path,p.part_no,p.state,g.state AS local,g.bytes
         FROM segment_submissions j JOIN segments g ON g.session_id=j.session_id
         LEFT JOIN segment_submission_parts p ON p.segment_id=g.id
         WHERE j.session_id IN (SELECT value FROM json_each(?))
           AND (p.segment_id IS NOT NULL OR g.state='recording')
         ORDER BY j.session_id,g.start_ms,g.id",
    ).bind(sqlx::types::Json(ids)).fetch_all(pool).await?;
    for entry in entries {
        for task in tasks.iter_mut().filter(|t| t.session_id == Some(entry.session_id)) {
            let progress = task.segment_progress.get_or_insert_with(Progress::default);
            progress.confirmed = entry.confirmed_parts;
            progress.early_cleanup = entry.early_cleanup;
            if let Some(aid) = entry.aid {
                task.bvid = Some(entry.bvid.clone().unwrap_or_else(|| format!("av{aid}")));
            }
            progress.parts.push(Row {
                name: Path::new(&entry.path).file_name().unwrap_or_default().to_string_lossy().into_owned(),
                number: entry.part_no,
                state: entry.state.clone().unwrap_or_else(|| "recording".into()),
                local: entry.local.clone(),
                bytes: entry.bytes,
            });
        }
    }
    Ok(())
}
