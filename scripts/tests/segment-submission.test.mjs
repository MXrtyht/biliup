import assert from 'node:assert/strict'
import test from 'node:test'
import { changeSubmissionOverride, localStatus, partStatus, submissionPolicy } from '../../app/lib/segment-submission.ts'

const enabled = { segment_submit: true, segment_cleanup: true, downloader: 'mesio' }

test('both options are opt-in, an explicit room override wins', () => {
  assert.equal(submissionPolicy({}, null, false).submit, false)
  assert.equal(submissionPolicy({ segment_submit: true }, {}, false).cleanup, false)
  assert.equal(submissionPolicy(enabled, {}, false).cleanup, true)
  assert.equal(submissionPolicy(enabled, { segment_submit: false }, false).cleanup, false)
  assert.equal(submissionPolicy(enabled, { segment_cleanup: false }, false).submit, true)
  assert.equal(submissionPolicy({}, enabled, false, [{ cmd: 'rm' }]).cleanup, true)
})

test('inheriting a setting removes only that override', () => {
  const room = { downloader: 'mesio', segment_submit: false, bitrate: 8000 }
  const next = changeSubmissionOverride(room, 'segment_submit', 'inherit')
  assert.deepEqual(next, { downloader: 'mesio', bitrate: 8000 })
  assert.equal(room.segment_submit, false)
  assert.equal(changeSubmissionOverride({ segment_submit: true }, 'segment_submit', 'inherit'), null)
  assert.deepEqual(changeSubmissionOverride(null, 'segment_cleanup', 'off'), { segment_cleanup: false })
})

test('streaming and whole-session processing keep their existing submission path', () => {
  assert.equal(submissionPolicy(enabled, { downloader: 'sync-downloader' }, false).submit, false)
  assert.equal(submissionPolicy(enabled, {}, true).submit, false)
})

test('keep, custom processing and after-live clips all protect the original files', () => {
  for (const post of [[], [{ cmd: 'mv' }], [{ cmd: 'run' }, { cmd: 'rm' }], [{ cmd: 'webhook' }]]) {
    const policy = submissionPolicy(enabled, null, false, post)
    assert.equal(policy.submit, true)
    assert.equal(policy.cleanup, false)
  }
  assert.equal(submissionPolicy(enabled, { auto_clip_after_live: true }, false).cleanup, false)
  assert.equal(submissionPolicy({ ...enabled, auto_clip_after_live: true }, null, false).cleanup, false)
})

test('upload, publication and local retention have separate labels', () => {
  assert.equal(partStatus({ state: 'uploaded', number: 1 }), '已上传，待投稿')
  assert.equal(partStatus({ state: 'unknown', number: 1 }), '投稿结果待核对')
  assert.equal(partStatus({ state: 'confirmed', number: 1 }), '首投成功')
  assert.equal(partStatus({ state: 'confirmed', number: 2 }), '追加成功')
  assert.equal(localStatus({ local: 'pending_delete' }), '等待清理')
  assert.equal(localStatus({ local: 'deleted' }), '已删除')
})
