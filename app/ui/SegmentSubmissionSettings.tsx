'use client'
import { Form, Select, useFormApi, useFormState } from '@douyinfe/semi-ui'
import { changeSubmissionOverride, submissionPolicy, type InheritedSettings, type SegmentKey } from '../lib/segment-submission'

export default function SegmentSubmissionSettings({ defaults }: { defaults?: InheritedSettings }) {
  const { values } = useFormState()
  const form = useFormApi()
  const room = values.override
  const flow = values.processing_flow
  const policy = submissionPolicy(defaults, room, !!flow?.downloaded_processor?.length, flow?.postprocessor)
  const duration = Number(room?.retention_hours ?? defaults?.retention_hours ?? 0)
  const choose = (key: SegmentKey, label: string, enabled: string, disabled: string, available: boolean) => {
    const inherited = defaults?.[key]
    const suffix = inherited == null ? '' : inherited ? '（已开启）' : '（已关闭）'
    return <Form.Slot label={label}>
      <Select
        style={{ width: '100%' }}
        aria-label={label}
        value={room?.[key] == null ? 'inherit' : room[key] ? 'on' : 'off'}
        onChange={value => form.setValue('override', changeSubmissionOverride(room, key, value))}
        optionList={[
          { value: 'inherit', label: '跟随全局设置' + suffix },
          { value: 'off', label: disabled },
          { value: 'on', label: enabled, disabled: !available },
        ]}
      />
    </Form.Slot>
  }
  if (!values.upload_streamers_id) {
    return <p className="semi-form-field-extra">选择投稿模板后可设置分段投稿。</p>
  }
  if (policy.sync) {
    return <p className="semi-form-field-extra">当前下载器已在录制时流式上传。分段投稿仅适用于先写入本地文件的下载器。</p>
  }
  return <>
    {choose('segment_submit', '投稿方式', '分段投稿，自动追加分 P', '录制结束后统一投稿', policy.canSubmit)}
    {!policy.canSubmit && <p role="status" className="semi-form-field-extra">下载后处理需要整场录像，本场将统一投稿。移除下载后处理后可启用分段投稿。</p>}
    {policy.submit && <>
      <p className="semi-form-field-extra">首次分段完成后创建稿件，后续分段按录制顺序追加到同一个稿件。</p>
      {choose('segment_cleanup', '分段投稿成功后清理', '每段确认投稿后清理', '整场结束后按后处理设置执行', policy.canClean)}
      <p className="semi-form-field-extra" role="status">
        {!policy.canClean
          ? '保留整场后处理。提前清理要求后处理仅为 rm，且未开启下播自动切片。'
          : policy.cleanup
            ? '每段确认投稿后执行 rm，无需等待审核。被剪辑引用的录像会延后清理。'
            : '分段期间保留本地文件，整场结束后按原有后处理配置执行。'}
        {policy.cleanup && duration > 0 && <> 当前保留期为 {duration} 小时。</>}
      </p>
    </>}
  </>
}
