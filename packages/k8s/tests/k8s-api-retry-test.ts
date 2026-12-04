// Contract: Kubernetes API calls the hook makes retry transient network/TLS
// failures and apiserver 429/5xx with bounded backoff, log each retry, give up
// with the last error, never retry a non-transient error, and only resend a
// create when the failure proves the apiserver never received it.

const mockCoreApi = {
  readNamespacedPod: jest.fn(),
  deleteNamespacedPod: jest.fn(),
  createNamespacedPod: jest.fn(),
  listNamespacedPod: jest.fn(),
  listNamespacedSecret: jest.fn(),
  deleteNamespacedSecret: jest.fn(),
  createNamespacedSecret: jest.fn()
}
const mockAuthApi = {
  createSelfSubjectAccessReview: jest.fn()
}

jest.mock('@kubernetes/client-node', () => {
  const actual = jest.requireActual('@kubernetes/client-node')
  return {
    ...actual,
    KubeConfig: jest.fn().mockImplementation(() => ({
      loadFromDefault: jest.fn(),
      getContexts: jest.fn().mockReturnValue([{ namespace: 'arc-runners' }]),
      makeApiClient: jest
        .fn()
        .mockImplementation(api =>
          api === actual.AuthorizationV1Api ? mockAuthApi : mockCoreApi
        )
    }))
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
import * as k8s from '@kubernetes/client-node'
import {
  createContainerStepPod,
  createDockerSecret,
  deletePod,
  getPodByName,
  isAuthPermissionsOK,
  prunePods,
  pruneSecrets,
  requiredPermissions
} from '../src/k8s'
import {
  isTransientK8sError,
  isUnsentK8sError,
  retryWithBackoff
} from '../src/k8s/retry'
import { sleep } from '../src/k8s/utils'

const SAR_COUNT = requiredPermissions.reduce((n, r) => n + r.verbs.length, 0)

// The shape of node-fetch's FetchError for a system error, as
// @kubernetes/client-node surfaces it.
function fetchError(code: string, reason: string): Error {
  return Object.assign(
    new Error(
      `request to https://[2001:db8::1]/apis failed, reason: ${reason}`
    ),
    { name: 'FetchError', type: 'system', code, errno: code }
  )
}

const tlsNotEstablished = (): Error =>
  fetchError(
    'ECONNRESET',
    'Client network socket disconnected before secure TLS connection was established'
  )
const socketHangUp = (): Error => fetchError('ECONNRESET', 'socket hang up')
const apiError = (status: number): k8s.ApiException<unknown> =>
  new k8s.ApiException(status, 'apiserver', {}, {})

beforeAll(() => {
  process.env.ACTIONS_RUNNER_POD_NAME = 'runner-pod'
})

beforeEach(() => {
  jest.clearAllMocks()
  for (const fn of [
    ...Object.values(mockCoreApi),
    ...Object.values(mockAuthApi)
  ]) {
    fn.mockReset()
  }
})

describe('error classification', () => {
  it.each([
    ['TLS handshake cut short', true, tlsNotEstablished()],
    ['socket hang up', true, socketHangUp()],
    ['ECONNREFUSED', true, fetchError('ECONNREFUSED', 'refused')],
    ['ETIMEDOUT', true, fetchError('ETIMEDOUT', 'timed out')],
    ['EAI_AGAIN', true, fetchError('EAI_AGAIN', 'dns')],
    [
      'response body cut short',
      true,
      fetchError('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')
    ],
    ['HTTP 429', true, apiError(429)],
    ['HTTP 500', true, apiError(500)],
    ['HTTP 503', true, apiError(503)],
    ['HTTP 403', false, apiError(403)],
    ['HTTP 404', false, apiError(404)],
    ['HTTP 409', false, apiError(409)],
    ['plain error', false, new Error('boom')],
    ['string', false, 'boom']
  ])('isTransientK8sError(%s) is %s', (_, expected, error) => {
    expect(isTransientK8sError(error)).toBe(expected)
  })

  it.each([
    ['TLS handshake cut short', true, tlsNotEstablished()],
    ['ECONNREFUSED', true, fetchError('ECONNREFUSED', 'refused')],
    ['EAI_AGAIN', true, fetchError('EAI_AGAIN', 'dns')],
    ['HTTP 429', true, apiError(429)],
    ['socket hang up', false, socketHangUp()],
    ['ETIMEDOUT', false, fetchError('ETIMEDOUT', 'timed out')],
    [
      'response body cut short',
      false,
      fetchError('ERR_STREAM_PREMATURE_CLOSE', 'Premature close')
    ],
    ['HTTP 500', false, apiError(500)],
    ['HTTP 503', false, apiError(503)],
    ['plain error', false, new Error('boom')]
  ])('isUnsentK8sError(%s) is %s', (_, expected, error) => {
    expect(isUnsentK8sError(error)).toBe(expected)
  })
})

describe('retryWithBackoff', () => {
  it('retries until success with x3 backoff and logs each retry', async () => {
    const log = jest.fn()
    const fn = jest
      .fn()
      .mockRejectedValueOnce(new Error('first'))
      .mockRejectedValueOnce(new Error('second'))
      .mockResolvedValue('ok')

    await expect(
      retryWithBackoff(fn, { description: 'op', log, initialDelayMs: 100 })
    ).resolves.toBe('ok')

    expect(fn).toHaveBeenCalledTimes(3)
    expect(fn.mock.calls.map(c => c[0])).toEqual([1, 2, 3])
    expect((sleep as jest.Mock).mock.calls).toEqual([[100], [300]])
    expect(log).toHaveBeenCalledTimes(2)
    expect(log.mock.calls[0][0]).toBe(
      'op: attempt 1/5 failed (first), retrying in 100ms'
    )
  })

  it('gives up after maxAttempts and rethrows the last error unchanged', async () => {
    const last = new Error('last')
    const fn = jest
      .fn()
      .mockRejectedValueOnce(new Error('earlier'))
      .mockRejectedValueOnce(last)

    await expect(
      retryWithBackoff(fn, {
        description: 'op',
        maxAttempts: 2,
        log: jest.fn()
      })
    ).rejects.toBe(last)
    expect(fn).toHaveBeenCalledTimes(2)
    expect(sleep).toHaveBeenCalledTimes(1)
  })

  it('stops at once when shouldRetry rejects the error', async () => {
    const error = new Error('fatal')
    const fn = jest.fn().mockRejectedValue(error)

    await expect(
      retryWithBackoff(fn, {
        description: 'op',
        shouldRetry: () => false,
        log: jest.fn()
      })
    ).rejects.toBe(error)
    expect(fn).toHaveBeenCalledTimes(1)
    expect(sleep).not.toHaveBeenCalled()
  })
})

describe('isAuthPermissionsOK', () => {
  const allowed = { status: { allowed: true } }
  const review = mockAuthApi.createSelfSubjectAccessReview
  const verbOf = (call: unknown[]): string =>
    (call[0] as { body: k8s.V1SelfSubjectAccessReview }).body.spec
      .resourceAttributes!.verb!

  it('sends one review per required verb', async () => {
    review.mockResolvedValue(allowed)

    await expect(isAuthPermissionsOK()).resolves.toBe(true)
    expect(review.mock.calls.map(verbOf)).toEqual(
      requiredPermissions.flatMap(r => r.verbs)
    )
  })

  it('re-sends only the review that failed transiently, and logs it', async () => {
    review
      .mockResolvedValueOnce(allowed)
      .mockResolvedValueOnce(allowed)
      .mockRejectedValueOnce(tlsNotEstablished())
      .mockResolvedValue(allowed)

    await expect(isAuthPermissionsOK()).resolves.toBe(true)
    expect(review).toHaveBeenCalledTimes(SAR_COUNT + 1)
    expect(verbOf(review.mock.calls[SAR_COUNT])).toBe(
      verbOf(review.mock.calls[2])
    )
    expect(core.warning).toHaveBeenCalledWith(
      expect.stringMatching(
        /check service account permissions: attempt 1\/5 failed \(.*before secure TLS connection was established\)/
      )
    )
  })

  it('keeps retrying a review that fails again', async () => {
    const failures = [socketHangUp(), apiError(429)]
    let call = 0
    review.mockImplementation(async () => {
      call++
      if (call === 1 || call === SAR_COUNT + 1) {
        throw failures.shift()
      }
      return allowed
    })

    await expect(isAuthPermissionsOK()).resolves.toBe(true)
    expect(review).toHaveBeenCalledTimes(SAR_COUNT + 2)
    expect(sleep).toHaveBeenCalledTimes(2)
    expect(verbOf(review.mock.calls[SAR_COUNT + 1])).toBe(
      verbOf(review.mock.calls[0])
    )
  })

  it('waits for every review of an attempt before retrying', async () => {
    let finishSlow: (value: unknown) => void = () => undefined
    review
      .mockRejectedValueOnce(socketHangUp())
      .mockImplementationOnce(
        async () => new Promise(resolve => (finishSlow = resolve))
      )
      .mockResolvedValue(allowed)

    const result = isAuthPermissionsOK()
    await new Promise(resolve => setImmediate(resolve))
    expect(review).toHaveBeenCalledTimes(SAR_COUNT)
    expect(sleep).not.toHaveBeenCalled()

    finishSlow(allowed)
    await expect(result).resolves.toBe(true)
    expect(review).toHaveBeenCalledTimes(SAR_COUNT + 1)
  })

  it('gives up after 5 attempts with the last error', async () => {
    const error = tlsNotEstablished()
    review.mockRejectedValue(error)

    await expect(isAuthPermissionsOK()).rejects.toBe(error)
    expect(review).toHaveBeenCalledTimes(5 * SAR_COUNT)
    expect(core.warning).toHaveBeenCalledTimes(4)
  })

  it('does not retry a non-transient error, even beside a transient one', async () => {
    const forbidden = apiError(403)
    review
      .mockRejectedValueOnce(apiError(503))
      .mockRejectedValueOnce(forbidden)
      .mockResolvedValue(allowed)

    await expect(isAuthPermissionsOK()).rejects.toBe(forbidden)
    expect(review).toHaveBeenCalledTimes(SAR_COUNT)
    expect(sleep).not.toHaveBeenCalled()
  })

  it('returns false without retrying when a permission is denied', async () => {
    review
      .mockRejectedValueOnce(socketHangUp())
      .mockResolvedValueOnce({ status: { allowed: false } })
      .mockResolvedValue(allowed)

    await expect(isAuthPermissionsOK()).resolves.toBe(false)
    expect(review).toHaveBeenCalledTimes(SAR_COUNT)
    expect(sleep).not.toHaveBeenCalled()
  })
})

describe('reads, lists and deletes', () => {
  it('getPodByName retries a 503', async () => {
    const pod = { metadata: { name: 'p' } }
    mockCoreApi.readNamespacedPod
      .mockRejectedValueOnce(apiError(503))
      .mockResolvedValue(pod)

    await expect(getPodByName('p')).resolves.toBe(pod)
    expect(mockCoreApi.readNamespacedPod).toHaveBeenCalledTimes(2)
  })

  it('prunePods retries the list and each delete', async () => {
    mockCoreApi.listNamespacedPod
      .mockRejectedValueOnce(socketHangUp())
      .mockResolvedValue({ items: [{ metadata: { name: 'a' } }] })
    mockCoreApi.deleteNamespacedPod
      .mockRejectedValueOnce(fetchError('ETIMEDOUT', 'timed out'))
      .mockResolvedValue({})

    await prunePods()
    expect(mockCoreApi.listNamespacedPod).toHaveBeenCalledTimes(2)
    expect(mockCoreApi.deleteNamespacedPod).toHaveBeenCalledTimes(2)
  })

  it('deletePod treats a 404 after a failed attempt as done', async () => {
    mockCoreApi.deleteNamespacedPod
      .mockRejectedValueOnce(socketHangUp())
      .mockRejectedValueOnce(apiError(404))

    await expect(deletePod('p')).resolves.toBeUndefined()
    expect(mockCoreApi.deleteNamespacedPod).toHaveBeenCalledTimes(2)
  })

  it('pruneSecrets retries the list and treats a 404 after a failed delete as done', async () => {
    mockCoreApi.listNamespacedSecret
      .mockRejectedValueOnce(apiError(500))
      .mockResolvedValue({ items: [{ metadata: { name: 's' } }] })
    mockCoreApi.deleteNamespacedSecret
      .mockRejectedValueOnce(socketHangUp())
      .mockRejectedValueOnce(apiError(404))

    await expect(pruneSecrets()).resolves.toBeUndefined()
    expect(mockCoreApi.listNamespacedSecret).toHaveBeenCalledTimes(2)
    expect(mockCoreApi.deleteNamespacedSecret).toHaveBeenCalledTimes(2)
  })

  it('deletePod still fails on a 404 at the first attempt', async () => {
    const error = apiError(404)
    mockCoreApi.deleteNamespacedPod.mockRejectedValue(error)

    await expect(deletePod('p')).rejects.toBe(error)
    expect(mockCoreApi.deleteNamespacedPod).toHaveBeenCalledTimes(1)
  })
})

describe('pod and secret creation', () => {
  const container = { name: 'job', image: 'ubuntu' } as k8s.V1Container

  it('resends when the TLS handshake never completed', async () => {
    const pod = { metadata: { name: 'step' } }
    mockCoreApi.createNamespacedPod
      .mockRejectedValueOnce(tlsNotEstablished())
      .mockResolvedValue(pod)

    await expect(createContainerStepPod('step', container)).resolves.toBe(pod)
    expect(mockCoreApi.createNamespacedPod).toHaveBeenCalledTimes(2)
  })

  it.each([
    ['socket hang up', socketHangUp()],
    ['HTTP 503', apiError(503)]
  ])(
    'does not resend after %s, which the apiserver may have processed',
    async (_, error) => {
      mockCoreApi.createNamespacedPod.mockRejectedValue(error)

      await expect(createContainerStepPod('step', container)).rejects.toBe(
        error
      )
      expect(mockCoreApi.createNamespacedPod).toHaveBeenCalledTimes(1)
    }
  )

  const registry = { username: 'u', password: 'p', serverUrl: 'https://r' }

  it('resends a secret when the TLS handshake never completed', async () => {
    const secret = { metadata: { name: 'secret' } }
    mockCoreApi.createNamespacedSecret
      .mockRejectedValueOnce(tlsNotEstablished())
      .mockResolvedValue(secret)

    await expect(createDockerSecret(registry)).resolves.toBe(secret)
    expect(mockCoreApi.createNamespacedSecret).toHaveBeenCalledTimes(2)
  })

  it('does not resend a secret after a socket hang up', async () => {
    const error = socketHangUp()
    mockCoreApi.createNamespacedSecret.mockRejectedValue(error)

    await expect(createDockerSecret(registry)).rejects.toBe(error)
    expect(mockCoreApi.createNamespacedSecret).toHaveBeenCalledTimes(1)
  })
})
