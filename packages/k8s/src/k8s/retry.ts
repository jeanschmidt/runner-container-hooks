import * as core from '@actions/core'
import { sleep } from './utils'

// Node reports both "socket hang up" and a TLS handshake cut short
// ("Client network socket disconnected before secure TLS connection was
// established") as ECONNRESET; node-fetch copies the code onto its FetchError,
// and reports a response body cut short as ERR_STREAM_PREMATURE_CLOSE.
const TRANSIENT_NETWORK_CODES = new Set([
  'ECONNRESET',
  'ERR_STREAM_PREMATURE_CLOSE',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
  'ENOTFOUND',
  'EHOSTUNREACH',
  'ENETUNREACH'
])

// Failures that happen before a request can reach the apiserver.
const UNSENT_NETWORK_CODES = new Set([
  'ECONNREFUSED',
  'EAI_AGAIN',
  'ENOTFOUND',
  'EHOSTUNREACH',
  'ENETUNREACH'
])

const TLS_NOT_ESTABLISHED = 'before secure TLS connection was established'

export interface RetryOptions {
  description: string
  maxAttempts?: number
  initialDelayMs?: number
  shouldRetry?: (error: unknown) => boolean
  log?: (message: string) => void
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

/** HTTP status of a client-node ApiException, or undefined for any other error. */
export function httpStatusOf(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | null)?.code
  return typeof code === 'number' ? code : undefined
}

function networkCodeOf(error: unknown): string | undefined {
  const code = (error as { code?: unknown } | null)?.code
  return typeof code === 'string' ? code : undefined
}

/** A network failure or an apiserver 429/5xx: safe to retry an idempotent call. */
export function isTransientK8sError(error: unknown): boolean {
  const status = httpStatusOf(error)
  if (status !== undefined) {
    return status === 429 || status >= 500
  }
  const code = networkCodeOf(error)
  return code !== undefined && TRANSIENT_NETWORK_CODES.has(code)
}

/**
 * A failure that proves the apiserver never processed the request, so even a
 * create can be sent again without risking a duplicate.
 */
export function isUnsentK8sError(error: unknown): boolean {
  if (httpStatusOf(error) === 429) {
    return true
  }
  const code = networkCodeOf(error)
  if (code === undefined) {
    return false
  }
  return (
    UNSENT_NETWORK_CODES.has(code) ||
    (code === 'ECONNRESET' && errorMessage(error).includes(TLS_NOT_ESTABLISHED))
  )
}

/**
 * Runs fn until it resolves, retrying with exponential backoff (x3) while
 * shouldRetry accepts the error. Rethrows the last error unchanged.
 */
export async function retryWithBackoff<T>(
  fn: (attempt: number) => Promise<T>,
  {
    description,
    maxAttempts = 5,
    initialDelayMs = 1000,
    shouldRetry = () => true,
    log = core.warning
  }: RetryOptions
): Promise<T> {
  let lastError: unknown = new Error(
    `${description}: no attempt made (maxAttempts=${maxAttempts})`
  )
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn(attempt)
    } catch (error) {
      lastError = error
      if (attempt >= maxAttempts || !shouldRetry(error)) {
        break
      }
      const delay = initialDelayMs * Math.pow(3, attempt - 1)
      log(
        `${description}: attempt ${attempt}/${maxAttempts} failed (${errorMessage(error)}), retrying in ${delay}ms`
      )
      await sleep(delay)
    }
  }
  throw lastError
}

/** Retries an idempotent Kubernetes API call on transient errors. */
export async function k8sApiRetry<T>(
  description: string,
  fn: (attempt: number) => Promise<T>,
  shouldRetry: (error: unknown) => boolean = isTransientK8sError
): Promise<T> {
  return retryWithBackoff(fn, { description, shouldRetry })
}
