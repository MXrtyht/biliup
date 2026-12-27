export type SegmentKey = 'segment_submit' | 'segment_cleanup'
export type InheritedSettings = Partial<Record<SegmentKey, boolean>> & {
  downloader?: string | null
  auto_clip_after_live?: boolean | null
  retention_hours?: number
}

export type SegmentPart = {
  name: string
  number: number | null
  state: string
  local: string
  bytes: number | null
}

export type SegmentProgress = {
  confirmed: number
  early_cleanup: boolean
  parts: SegmentPart[]
}

export function changeSubmissionOverride(
  current: Record<string, unknown> | null | undefined,
  key: SegmentKey,
  value: unknown
) {
  const next = { ...current }
  if (value === 'inherit') delete next[key]
  else if (value === 'on' || value === 'off') next[key] = value === 'on'
  return Object.keys(next).length ? next : null
}

export function submissionPolicy(
  global: InheritedSettings | undefined,
  room: InheritedSettings | null | undefined,
  hasSessionHook: boolean,
  post: { cmd?: string }[] | null | undefined,
) {
  const sync = (room?.downloader ?? global?.downloader) === 'sync-downloader'
  const perPart = room?.segment_submit ?? global?.segment_submit ?? false
  const canSubmit = !sync && !hasSessionHook
  const canClean = !(room?.auto_clip_after_live ?? global?.auto_clip_after_live) && (post == null || (post.length === 1 && post[0].cmd === 'rm'))
  const submit = perPart && canSubmit
  const cleanup = submit && canClean && (room?.segment_cleanup ?? global?.segment_cleanup ?? false)
  return { canSubmit, canClean, submit, cleanup, sync }
}

const partStates: Record<string, string> = {
  recording: '录制中', queued: '等待处理', preparing: '分段处理中', ready: '等待上传',
  uploading: '上传中', uploaded: '已上传，待投稿', unknown: '投稿结果待核对', failed: '处理或上传失败',
}

export function partStatus(part: SegmentPart) {
  if (part.state === 'confirmed') return part.number === 1 ? '首投成功' : '追加成功'
  if (part.state === 'submitting') return part.number === 1 ? '正在创建稿件' : '正在追加分 P'
  return partStates[part.state] ?? '等待核对'
}

export function localStatus(part: SegmentPart) {
  switch (part.local) {
    case 'deleted': return '已删除'
    case 'missing': return '文件缺失'
    case 'recording': return '写入中'
    case 'pending_delete': return '等待清理'
    default: return '已保留'
  }
}
