// Contract: execPodStepWithRetry and execPodStepOutputWithRetry retry failed
// exec calls with backoff, log each retry at debug level, and on exhaustion
// throw "<helper>(<description>) failed after N attempts: <last error>".
// execPodStepOutputWithRetry retries a non-zero exit only when asked to.

const mockExec = {
  exec: jest.fn()
}

jest.mock('@kubernetes/client-node', () => {
  const actual = jest.requireActual('@kubernetes/client-node')
  return {
    ...actual,
    KubeConfig: jest.fn().mockImplementation(() => ({
      loadFromDefault: jest.fn(),
      getContexts: jest.fn().mockReturnValue([{ namespace: 'arc-runners' }]),
      makeApiClient: jest.fn().mockReturnValue({})
    })),
    Exec: jest.fn().mockImplementation(() => mockExec)
  }
})

jest.mock('@actions/core', () => ({
  info: jest.fn(),
  warning: jest.fn(),
  debug: jest.fn(),
  error: jest.fn()
}))

jest.mock('../src/k8s/utils', () => ({
  ...jest.requireActual('../src/k8s/utils'),
  sleep: jest.fn().mockResolvedValue(undefined)
}))

import * as core from '@actions/core'
import { execPodStepOutputWithRetry, execPodStepWithRetry } from '../src/k8s'
import { sleep } from '../src/k8s/utils'

type StatusCallback = (status: unknown) => void

// Resolves the exec with the given status, as the apiserver's exec channel does.
function execEndsWith(status: unknown): jest.Mock {
  return jest.fn(async (...args: unknown[]) => {
    ;(args[8] as StatusCallback)(status)
    return null
  })
}

const success = { status: 'Success' }
const exitCode = (code: number): unknown => ({
  status: 'Failure',
  details: { causes: [{ reason: 'ExitCode', message: String(code) }] }
})

beforeEach(() => {
  jest.clearAllMocks()
  mockExec.exec.mockReset()
})

describe('execPodStepWithRetry', () => {
  it('retries a failed exec and logs each retry at debug level', async () => {
    mockExec.exec
      .mockRejectedValueOnce(new Error('ws refused'))
      .mockImplementationOnce(execEndsWith(success))

    await expect(
      execPodStepWithRetry(['true'], 'pod', 'job', 'probe')
    ).resolves.toBe(0)
    expect(mockExec.exec).toHaveBeenCalledTimes(2)
    expect(sleep).toHaveBeenCalledWith(1000)
    expect(core.debug).toHaveBeenCalledWith(
      'execPodStepWithRetry(probe): attempt 1/6 failed (ws refused), retrying in 1000ms'
    )
    expect(core.warning).not.toHaveBeenCalled()
  })

  it('returns a non-zero exit code without retrying', async () => {
    mockExec.exec.mockImplementation(execEndsWith(exitCode(3)))

    await expect(
      execPodStepWithRetry(['false'], 'pod', 'job', 'probe')
    ).resolves.toBe(3)
    expect(mockExec.exec).toHaveBeenCalledTimes(1)
  })

  it('wraps the last error once every attempt failed', async () => {
    mockExec.exec
      .mockRejectedValueOnce(new Error('first'))
      .mockRejectedValueOnce(new Error('last'))

    await expect(
      execPodStepWithRetry(['true'], 'pod', 'job', 'probe', 2)
    ).rejects.toThrow(
      'execPodStepWithRetry(probe) failed after 2 attempts: last'
    )
    expect(mockExec.exec).toHaveBeenCalledTimes(2)
  })
})

describe('execPodStepOutputWithRetry', () => {
  it('returns a non-zero exit code by default', async () => {
    mockExec.exec.mockImplementation(execEndsWith(exitCode(2)))

    await expect(
      execPodStepOutputWithRetry(['false'], 'pod', 'job', 'probe')
    ).resolves.toEqual({ exitCode: 2, stdout: '' })
    expect(mockExec.exec).toHaveBeenCalledTimes(1)
  })

  it('retries a non-zero exit when retryOnNonZeroExit is set', async () => {
    mockExec.exec
      .mockImplementationOnce(execEndsWith(exitCode(2)))
      .mockImplementationOnce(execEndsWith(success))

    await expect(
      execPodStepOutputWithRetry(['false'], 'pod', 'job', 'probe', {
        retryOnNonZeroExit: true
      })
    ).resolves.toEqual({ exitCode: 0, stdout: '' })
    expect(core.debug).toHaveBeenCalledWith(
      'execPodStepOutputWithRetry(probe): attempt 1/6 failed (non-zero exit code 2 (stdout: none)), retrying in 1000ms'
    )
  })

  it('wraps the last failure once every attempt failed', async () => {
    mockExec.exec.mockImplementation(execEndsWith(exitCode(2)))

    await expect(
      execPodStepOutputWithRetry(['false'], 'pod', 'job', 'probe', {
        retryOnNonZeroExit: true,
        maxAttempts: 3,
        initialDelayMs: 10
      })
    ).rejects.toThrow(
      'execPodStepOutputWithRetry(probe) failed after 3 attempts: non-zero exit code 2 (stdout: none)'
    )
    expect(mockExec.exec).toHaveBeenCalledTimes(3)
    expect((sleep as jest.Mock).mock.calls).toEqual([[10], [30]])
  })
})
