import * as fs from 'fs'
import * as path from 'path'
import * as os from 'os'
import {
  completedActions,
  sendNewActions
} from '../src/k8s/action-dependencies'
import { execCpToPod } from '../src/k8s'

jest.mock('../src/k8s', () => ({ execCpToPod: jest.fn() }))

it('delivers only completed refs, once per generation, including slash refs', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'deps-'))
  function complete(ref: string) {
    const dir = path.join(root, 'org/repo', ref)
    fs.mkdirSync(dir, { recursive: true })
    fs.writeFileSync(`${dir}.completed`, 'done')
    return dir
  }
  try {
    expect(completedActions(root)).toEqual({})
    const initial = complete('v1')
    const state = completedActions(root)
    complete('v1/fixtures/ignored')
    fs.mkdirSync(path.join(root, 'org/repo/pending'))
    fs.symlinkSync(initial, path.join(root, 'org/repo/link'))
    const late = complete('release/v2')
    jest.mocked(execCpToPod).mockRejectedValueOnce(new Error('interrupted'))
    await expect(sendNewActions('job', root, state)).rejects.toThrow(
      'interrupted'
    )
    expect(state).not.toHaveProperty('org/repo/release/v2')
    const next = await sendNewActions('job', root, state)
    expect(execCpToPod).toHaveBeenLastCalledWith(
      'job',
      late,
      '/__w/_actions/org/repo/release/v2',
      { stageAction: true }
    )
    await sendNewActions('job', root, next)
    expect(execCpToPod).toHaveBeenCalledTimes(2)
    fs.appendFileSync(`${late}.completed`, 'again')
    await sendNewActions('job', root, next)
    expect(execCpToPod).toHaveBeenCalledTimes(3)
  } finally {
    fs.rmSync(root, { recursive: true, force: true })
  }
})
