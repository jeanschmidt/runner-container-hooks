import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'
import { runScriptStep } from '../src/hooks/run-script-step'
import { prepareActionSync } from '../src/hooks/action-sync'
import { execCpFromPod, execCpToPod } from '../src/k8s'
import { rpcPodStep } from '../src/k8s/rpc'

jest.mock('../src/k8s', () => ({
  execCpFromPod: jest.fn(),
  execCpToPod: jest.fn(),
  execPodStepWithRetry: jest.fn(async () => 0)
}))
jest.mock('../src/k8s/rpc', () => ({
  rpcPodStep: jest.fn(),
  killRpcJob: jest.fn()
}))
const original = process.env
let work: string
let repo: string
const base = { jobPod: 'job', rpcPort: 1, rpcPodIp: 'ip', rpcToken: 'token' }
const args = {
  entryPoint: 'sh',
  workingDirectory: '/__w/repo/repo',
  entryPointArgs: []
}

beforeEach(() => {
  work = fs.mkdtempSync(path.join(os.tmpdir(), 'steps-'))
  repo = path.join(work, 'repo/repo')
  process.env = {
    ...original,
    RUNNER_WORKSPACE: path.dirname(repo),
    GITHUB_WORKSPACE: repo,
    RUNNER_TEMP: path.join(work, '_temp'),
    ACTIONS_RUNNER_LOCAL_ACTIONS_ENABLED: 'true'
  }
  fs.mkdirSync(repo, { recursive: true })
  fs.mkdirSync(path.join(work, '_temp/_runner_file_commands'), {
    recursive: true
  })
  jest.mocked(rpcPodStep).mockResolvedValue(0)
})
afterEach(() => {
  process.env = original
  fs.rmSync(work, { recursive: true, force: true })
})
it('keeps the existing copy when the runner does not opt in', async () => {
  delete process.env.ACTIONS_RUNNER_LOCAL_ACTIONS_ENABLED
  expect(prepareActionSync()).toBeUndefined()
  await runScriptStep(args, base)
  expect(execCpFromPod).toHaveBeenCalledWith(
    'job',
    '/__w/_temp/_runner_file_commands',
    path.join(work, '_temp'),
    undefined
  )
})
it('accepts translated workspace paths but refuses a previous job mirror', () => {
  process.env.GITHUB_WORKSPACE = args.workingDirectory
  expect(prepareActionSync()?.workspace).toBe(repo)
  fs.mkdirSync(path.join(repo, '.github/actions'))
  expect(() => prepareActionSync()).toThrow()
})
it('refreshes after a failed step, delivers a late action once and clears stale manifests on copy failure', async () => {
  const state = { ...base, actionSync: prepareActionSync() }
  const response = path.join(work, 'response')
  const local = path.join(repo, '.github/actions/test/action.yml')
  jest.mocked(rpcPodStep).mockResolvedValueOnce(7)
  jest
    .mocked(execCpFromPod)
    .mockImplementation(async (_, src, dest, workspace) => {
      expect(workspace).toBe(args.workingDirectory)
      fs.writeFileSync(
        path.join(dest, path.basename(src), '.actions.json'),
        JSON.stringify([['test/action.yml', 'dGVzdA==']])
      )
    })
  expect(await runScriptStep(args, state, response)).toBe(7)
  expect(fs.readFileSync(local, 'utf8')).toBe('test')
  const dep = path.join(work, '_actions/org/repo/v1')
  fs.mkdirSync(dep, { recursive: true })
  fs.writeFileSync(`${dep}.completed`, 'done')
  fs.writeFileSync(response, '')
  jest.mocked(rpcPodStep).mockImplementationOnce(async () => {
    expect(execCpToPod).toHaveBeenCalledWith(
      'job',
      dep,
      '/__w/_actions/org/repo/v1',
      { stageAction: true }
    )
    expect(fs.existsSync(local)).toBe(false)
    return 0
  })
  await runScriptStep(args, state, response)
  const next = JSON.parse(fs.readFileSync(response, 'utf8')).state
  expect(next.rpcToken).toBe(base.rpcToken)
  jest.mocked(execCpFromPod).mockRejectedValueOnce(new Error('interrupted'))
  await expect(runScriptStep(args, next, response)).rejects.toThrow(
    'interrupted'
  )
  expect(fs.existsSync(local)).toBe(false)
  expect(
    jest.mocked(execCpToPod).mock.calls.filter(c => c[1] === dep)
  ).toHaveLength(1)
  expect(execCpFromPod).toHaveBeenCalledTimes(3)
})
