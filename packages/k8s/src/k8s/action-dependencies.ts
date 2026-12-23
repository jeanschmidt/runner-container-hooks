import * as fs from 'fs'
import * as path from 'path'
import { execCpToPod } from './index'

// ActionManager writes <owner>/<repo>/<ref>.completed after extraction.
// A ref may contain slashes. Never descend into an action's own files.
export type DeliveredActions = Record<string, string>

export function completedActions(root: string): DeliveredActions {
  const result: DeliveredActions = {}
  function visit(dir: string, depth: number): void {
    const entries = fs.readdirSync(dir, { withFileTypes: true })
    const markers = new Set(entries.filter(e => e.isFile()).map(e => e.name))
    for (const entry of entries) {
      if (!entry.isDirectory()) continue
      const child = path.join(dir, entry.name)
      if (depth >= 2 && markers.has(`${entry.name}.completed`)) {
        const stat = fs.statSync(`${child}.completed`, { bigint: true })
        result[path.relative(root, child)] =
          `${stat.ino}:${stat.mtimeNs}:${stat.size}`
      } else {
        visit(child, depth + 1)
      }
    }
  }
  if (fs.existsSync(root)) visit(root, 0)
  return result
}

// The runner can download a composite's dependencies after prepare_job.
// Return new hook state only after every pending copy has succeeded.
export async function sendNewActions(
  pod: string,
  root: string,
  delivered: DeliveredActions
): Promise<DeliveredActions> {
  const current = completedActions(root)
  for (const [ref, generation] of Object.entries(current)) {
    if (delivered[ref] !== generation) {
      await execCpToPod(pod, path.join(root, ref), `/__w/_actions/${ref}`, {
        stageAction: true
      })
    }
  }
  return current
}
