import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'
import { execFileSync } from 'child_process'
import {
  clearManifests,
  manifestCommand,
  publishManifests,
  reserveMirror
} from '../src/k8s/action-manifests'

let root: string
let workspace: string
let commands: string
let pod: string
const name = 'outer/inner/action.yaml'
const command = 'set_output_1'
const manifest = () => path.join(workspace, '.github/actions', name)
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'mirror-'))
  workspace = path.join(root, 'runner')
  commands = path.join(root, '_runner_file_commands')
  pod = path.join(root, 'pod')
  for (const dir of [workspace, commands, pod]) fs.mkdirSync(dir)
  reserveMirror(workspace)
})
afterEach(() => fs.rmSync(root, { recursive: true, force: true }))

function refresh(files: string[][]) {
  clearManifests(workspace)
  fs.writeFileSync(path.join(commands, '.actions.json'), JSON.stringify(files))
  publishManifests(workspace, commands)
}
it('uses the original tar command for outputs and copies only action manifests', () => {
  const dir = path.join(pod, '.github/actions/outer/inner')
  fs.mkdirSync(dir, { recursive: true })
  fs.writeFileSync(path.join(dir, 'action.yaml'), 'inner')
  fs.writeFileSync(path.join(dir, 'script.py'), 'ignored')
  fs.writeFileSync(path.join(dir, '../action.yml'), 'outer')
  fs.writeFileSync(path.join(commands, command), 'value=42\n')
  const copy = manifestCommand(pod, commands, [
    'tar',
    'cf',
    '-',
    '-C',
    root,
    '_runner_file_commands'
  ])
  copy[2] = copy[2].replace('/__e/node24/bin/node', process.execPath)
  const archive = execFileSync(copy[0], copy.slice(1))
  const dest = path.join(root, 'temp')
  fs.mkdirSync(dest)
  execFileSync('tar', ['xf', '-', '-C', dest], { input: archive })
  const returned = path.join(dest, '_runner_file_commands')
  publishManifests(workspace, returned)
  expect(fs.readdirSync(returned)).toEqual([command])
  expect(fs.readFileSync(path.join(returned, command), 'utf8')).toBe(
    'value=42\n'
  )
  expect(fs.readdirSync(path.dirname(manifest()))).toEqual(['action.yaml'])
  expect(
    fs.readFileSync(path.join(manifest(), '../../action.yml'), 'utf8')
  ).toBe('outer')
  refresh([[name, 'bmV3']])
  expect(fs.readFileSync(manifest(), 'utf8')).toBe('new')
  expect(fs.existsSync(path.join(manifest(), '../../action.yml'))).toBe(false)
  refresh([])
  expect(fs.existsSync(manifest())).toBe(false)
})
it.each([
  '../action.yml',
  '/action.yml',
  'a/../action.yml',
  'a//action.yml',
  'a/script.sh',
  'a\\b/action.yml',
  'a/'.repeat(20) + 'action.yml'
])('rejects invalid path %s and invalidates the old mirror', bad => {
  refresh([[name, '']])
  expect(() => refresh([[bad, '']])).toThrow()
  expect(fs.existsSync(manifest())).toBe(false)
})
it('rejects incomplete, duplicate, oversized or linked records without publishing', () => {
  expect(() =>
    refresh([
      [name, ''],
      [name, '']
    ])
  ).toThrow()
  expect(() => refresh([[name, 'A'.repeat(400000)]])).toThrow()
  expect(() => refresh([[name, '!']])).toThrow()
  const file = path.join(commands, '.actions.json')
  fs.writeFileSync(file, '[')
  expect(() => publishManifests(workspace, commands)).toThrow()
  fs.symlinkSync(pod, file)
  expect(() => publishManifests(workspace, commands)).toThrow()
  expect(fs.existsSync(manifest())).toBe(false)
})
it('refuses a pre-existing action directory or symlinked parent', () => {
  const parent = path.join(workspace, '.github')
  fs.mkdirSync(path.join(parent, 'actions'), { recursive: true })
  expect(() => reserveMirror(workspace)).toThrow()
  fs.rmSync(parent, { recursive: true })
  fs.symlinkSync(pod, parent)
  expect(() => reserveMirror(workspace)).toThrow()
})
