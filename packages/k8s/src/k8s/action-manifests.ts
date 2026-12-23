import * as fs from 'fs'
import * as path from 'path'

const bundle = '.actions.json'
const maxFile = 256 * 1024
const maxTotal = 2 * 1024 * 1024
const maxCount = 512
const maxDepth = 16

// Run in the job pod. Add one file to the existing file-command copy;
// the hook never parses or rewrites GITHUB_OUTPUT, GITHUB_ENV, etc.
const collect = `
const fs = require('fs')
const records = []
let remaining = ${maxTotal}
function visit(dir, prefix, depth) {
  if (depth > ${maxDepth}) throw Error('action path too deep')
  for (const entry of fs.readdirSync(dir, {withFileTypes:true})) {
    const file = dir + '/' + entry.name
    const name = prefix + entry.name
    if (entry.name === 'action.yml' || entry.name === 'action.yaml') {
      const stat = fs.lstatSync(file)
      remaining -= stat.size
      if (!stat.isFile() || stat.nlink !== 1 || stat.size > ${maxFile} ||
          remaining < 0 || records.length >= ${maxCount}) throw Error('invalid manifest')
      records.push([name,fs.readFileSync(file,'base64')])
    } else if (entry.isDirectory()) visit(file, name + '/', depth+1)
  }
}
const github = process.argv[1] + '/.github'
for (const dir of [github, github + '/actions']) {
  const stat = fs.lstatSync(dir, {throwIfNoEntry:false})
  if (!stat) break
  if (!stat.isDirectory()) throw Error('invalid action directory')
  if (dir !== github) visit(dir,'',0)
}
process.stdout.write(JSON.stringify(records))`

export function manifestCommand(
  workspace: string,
  commands: string,
  tar: string[]
): string[] {
  // Always run the original tar command, even if collection fails. An
  // empty/missing bundle is an error, distinct from a valid empty list.
  return [
    'sh',
    '-c',
    `out="$2/${bundle}"
rm -f "$out" || exit 1
: > "$out" || exit 1
for node in /__e/node24/bin/node /__e/node20/bin/node /__e/node*/bin/node; do
  if [ -x "$node" ] && "$node" --version >/dev/null 2>&1; then
    "$node" -e "$0" "$1" > "$out" || : > "$out"
    break
  fi
done
shift 2
exec "$@"`,
    collect,
    workspace,
    commands,
    ...tar
  ]
}

function check(ok: unknown): asserts ok {
  if (!ok) throw new Error('Invalid or oversized action manifest bundle')
}
function mirror(workspace: string): string {
  check(fs.lstatSync(workspace).isDirectory())
  const parent = path.join(workspace, '.github')
  if (!fs.lstatSync(parent, { throwIfNoEntry: false })) fs.mkdirSync(parent)
  check(fs.lstatSync(parent).isDirectory())
  return path.join(parent, 'actions')
}

// Only reserve an absent subtree on a fresh, single-job runner.
export function reserveMirror(workspace: string): void {
  check(!fs.lstatSync(mirror(workspace), { throwIfNoEntry: false }))
}

// Invalidate before running the step so an interrupted transfer never
// leaves the previous checkout visible to an always() step.
export function clearManifests(workspace: string): void {
  fs.rmSync(mirror(workspace), { recursive: true, force: true })
}

export function publishManifests(workspace: string, commands: string): void {
  const target = mirror(workspace)
  check(fs.lstatSync(commands).isDirectory())
  const file = path.join(commands, bundle)
  const stage = fs.mkdtempSync(path.join(path.dirname(target), '.sync-'))
  try {
    const stat = fs.lstatSync(file)
    check(stat.isFile() && stat.nlink === 1 && stat.size <= 4 * 1024 * 1024)
    let records
    try {
      records = JSON.parse(fs.readFileSync(file, 'utf8'))
    } catch {
      throw new Error('Incomplete action manifest bundle')
    }
    check(Array.isArray(records) && records.length <= maxCount)
    let remaining = maxTotal
    for (const record of records) {
      check(Array.isArray(record) && record.length === 2)
      const [name, data] = record
      check(
        typeof name === 'string' &&
          name.length <= 1024 &&
          typeof data === 'string'
      )
      const parts = name.split('/')
      const base = parts.pop()
      check(base === 'action.yml' || base === 'action.yaml')
      check(
        parts.length <= maxDepth &&
          parts.every(
            p => /^[a-zA-Z0-9_.-]+$/.test(p) && p !== '.' && p !== '..'
          )
      )
      const bytes = Buffer.from(data, 'base64')
      remaining -= bytes.length
      check(
        bytes.toString('base64') === data &&
          bytes.length <= maxFile &&
          remaining >= 0
      )
      const dest = path.join(stage, name)
      fs.mkdirSync(path.dirname(dest), { recursive: true })
      fs.writeFileSync(dest, bytes, { flag: 'wx', mode: 0o600 })
    }
    if (records.length) fs.renameSync(stage, target)
  } finally {
    fs.rmSync(stage, { recursive: true, force: true })
    fs.rmSync(file, { force: true })
  }
}
