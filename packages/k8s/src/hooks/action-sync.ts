import * as path from 'path'
import { completedActions, DeliveredActions } from '../k8s/action-dependencies'
import { reserveMirror } from '../k8s/action-manifests'

export interface ActionSync {
  workspace: string
  podWorkspace: string
  delivered: DeliveredActions
}

// Read the runner setting once, not from a later step's environment.
export function prepareActionSync(): ActionSync | undefined {
  if (process.env.ACTIONS_RUNNER_LOCAL_ACTIONS_ENABLED !== 'true')
    return undefined
  const runner = process.env.RUNNER_WORKSPACE
  const github = process.env.GITHUB_WORKSPACE
  if (!runner || !github || !path.isAbsolute(runner))
    throw new Error('Missing runner workspace')
  const name = path.basename(github)
  const workspace = path.join(runner, name)
  const podWorkspace = path.join('/__w', path.basename(runner), name)
  if (
    !name ||
    name === '.' ||
    name === '..' ||
    (github !== workspace && github !== podWorkspace)
  ) {
    throw new Error('Local actions require a root checkout')
  }
  reserveMirror(workspace)
  return {
    workspace,
    podWorkspace,
    delivered: completedActions(path.join(path.dirname(runner), '_actions'))
  }
}
