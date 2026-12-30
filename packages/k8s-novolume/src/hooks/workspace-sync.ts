import * as fs from 'fs'
import * as core from '@actions/core'
import { basename, dirname, isAbsolute, join } from 'path'
import { Readable } from 'stream'
import * as shlex from 'shlex'
import { execCpFromPod, execPodOutput, execPodStep } from '../k8s'
import { formatError } from '../k8s/utils'
import { JOB_CONTAINER_NAME } from './constants'

// After each script step the runner needs the job pod's workspace, for local
// action manifests, hashFiles() and post steps. Copying all of it every step
// is slow for large checkouts, so the hook lists the workspace in the pod,
// compares the list with the one taken after the previous step, and copies
// back only what changed. Anything unexpected falls back to a full copy.

const STATE_VERSION = 1
const S_IFMT = 0o170000
const S_IFDIR = 0o040000
const POD_FILE_LIST = '/__w/.workspace-sync-list'
const NEWLINE = '\n'

export interface WorkspaceEntry {
  mode: number
  size: number
  mtime: number
  ctime: number
  inode: number
}

export interface WorkspaceManifest {
  // Pod clock, in seconds, when the listing started.
  time: number
  // Keyed by path relative to the workspace, without a leading './'.
  entries: Map<string, WorkspaceEntry>
}

export interface WorkspaceChanges {
  // Files and symlinks to copy from the pod.
  copy: string[]
  // Directories to create on the runner.
  directories: string[]
  // Paths to delete on the runner before applying the rest.
  remove: string[]
}

interface WorkspaceState {
  version: number
  pod: string
  workspace: string
  time: number
  entries: [string, number, number, number, number, number][]
}

export function manifestCommand(workspaceInPod: string): string {
  // stat -c is already required by listDirAllCommand. A file name with a
  // newline cannot be listed one per line, so those workspaces are copied in
  // full.
  return [
    `cd ${shlex.quote(workspaceInPod)} || exit 1`,
    'date +%s',
    `if [ -n "$(find . -name '*${NEWLINE}*' | head -n 1)" ]; then echo 'file name contains a newline' >&2; exit 3; fi`,
    `find . ! -path . -exec stat -c '%f %s %Y %Z %i %n' {} +`
  ].join(NEWLINE)
}

export function parseManifest(output: string): WorkspaceManifest {
  const lines = output.split(NEWLINE)
  const time = Number(lines[0])
  if (!lines[0] || !Number.isSafeInteger(time)) {
    throw new Error('Workspace listing has no start time')
  }
  const entries = new Map<string, WorkspaceEntry>()
  for (const line of lines.slice(1)) {
    if (!line) {
      continue
    }
    const match = /^([0-9a-f]+) (\d+) (\d+) (\d+) (\d+) \.\/(.+)$/.exec(line)
    if (!match) {
      throw new Error(`Unexpected workspace listing line: ${line}`)
    }
    const path = match[6]
    if (path.split('/').some(part => part === '' || part === '..')) {
      throw new Error(`Unexpected workspace path: ${path}`)
    }
    entries.set(path, {
      mode: parseInt(match[1], 16),
      size: Number(match[2]),
      mtime: Number(match[3]),
      ctime: Number(match[4]),
      inode: Number(match[5])
    })
  }
  return { time, entries }
}

function isDirectory(entry: WorkspaceEntry): boolean {
  return (entry.mode & S_IFMT) === S_IFDIR
}

function hasChanged(
  previous: WorkspaceManifest,
  old: WorkspaceEntry,
  entry: WorkspaceEntry
): boolean {
  return (
    old.mode !== entry.mode ||
    old.size !== entry.size ||
    old.mtime !== entry.mtime ||
    old.ctime !== entry.ctime ||
    old.inode !== entry.inode ||
    // Timestamps have one-second resolution: a file written in the same
    // second as the previous listing may look unchanged, so copy it again.
    entry.mtime >= previous.time ||
    entry.ctime >= previous.time
  )
}

export function diffManifests(
  previous: WorkspaceManifest,
  next: WorkspaceManifest
): WorkspaceChanges {
  const copy: string[] = []
  const directories: string[] = []
  const removed = new Set<string>()

  for (const [path, entry] of next.entries) {
    const old = previous.entries.get(path)
    const typeChanged =
      old !== undefined && (old.mode & S_IFMT) !== (entry.mode & S_IFMT)
    if (typeChanged) {
      removed.add(path)
    }
    if (isDirectory(entry)) {
      if (!old || typeChanged) {
        directories.push(path)
      }
    } else if (!old || typeChanged || hasChanged(previous, old, entry)) {
      copy.push(path)
    }
  }
  for (const path of previous.entries.keys()) {
    if (!next.entries.has(path)) {
      removed.add(path)
    }
  }

  // Deleting a directory deletes everything under it.
  const remove = [...removed]
    .sort()
    .filter(path => !hasRemovedAncestor(path, removed))
  return { copy, directories: directories.sort(), remove }
}

function hasRemovedAncestor(path: string, removed: Set<string>): boolean {
  let parent = dirname(path)
  while (parent !== '.' && parent !== '/') {
    if (removed.has(parent)) {
      return true
    }
    parent = dirname(parent)
  }
  return false
}

export async function syncWorkspace(
  podName: string,
  workspace: string,
  workdir: string
): Promise<void> {
  const name = basename(workspace)
  const statePath = join(workdir, `.hook-sync-${name}.json`)

  let next: WorkspaceManifest | undefined
  if (process.env.ACTIONS_RUNNER_HOOK_WORKSPACE_SYNC !== 'full') {
    try {
      next = parseManifest(
        await execPodOutput(podName, JOB_CONTAINER_NAME, [
          'sh',
          '-c',
          manifestCommand(`/__w/${name}`)
        ])
      )
    } catch (error) {
      core.debug(
        `Listing the job pod workspace failed, copying all of it: ${formatError(error)}`
      )
    }
  }
  const previous = next
    ? await loadState(statePath, podName, workspace)
    : undefined
  // If anything below fails, the next step must not trust this state.
  await fs.promises.rm(statePath, { force: true })

  if (next && previous) {
    try {
      const changes = diffManifests(previous, next)
      await applyChanges(podName, workspace, workdir, changes)
      await saveState(statePath, podName, workspace, next)
      core.debug(
        `Workspace synchronized: ${changes.copy.length} copied, ${changes.directories.length} directories created, ${changes.remove.length} removed`
      )
      return
    } catch (error) {
      core.debug(
        `Copying changed workspace files failed, copying all of it: ${formatError(error)}`
      )
    }
  }

  await copyWorkspace(podName, workspace, workdir)
  if (next) {
    await saveState(statePath, podName, workspace, next)
  }
}

async function copyWorkspace(
  podName: string,
  workspace: string,
  workdir: string
): Promise<void> {
  const staging = await fs.promises.mkdtemp(join(workdir, '.workspace-'))
  try {
    const name = basename(workspace)
    await execCpFromPod(podName, `/__w/${name}`, staging, name)
    const stagedWorkspace = join(staging, name)
    if (!(await fs.promises.lstat(stagedWorkspace)).isDirectory()) {
      throw new Error(
        'Copied workspace must be a directory, not a symlink or file'
      )
    }
    // Replace instead of merging to propagate deletions and avoid old symlinks.
    await fs.promises.rm(workspace, { recursive: true, force: true })
    await fs.promises.rename(stagedWorkspace, workspace)
  } finally {
    await fs.promises.rm(staging, { recursive: true, force: true })
  }
}

async function applyChanges(
  podName: string,
  workspace: string,
  workdir: string,
  changes: WorkspaceChanges
): Promise<void> {
  if (!(await lstatOrUndefined(workspace))?.isDirectory()) {
    throw new Error('Runner workspace is not a directory')
  }
  // tar unquotes backslashes in names read with -T.
  if (changes.copy.some(path => path.includes('\\'))) {
    throw new Error('A changed file name contains a backslash')
  }

  const name = basename(workspace)
  const staging = await fs.promises.mkdtemp(join(workdir, '.workspace-'))
  try {
    if (changes.copy.length > 0) {
      const list = changes.copy.map(path => `${name}/${path}\n`).join('')
      await execPodStep(
        ['sh', '-c', `cat > ${POD_FILE_LIST}`],
        podName,
        JOB_CONTAINER_NAME,
        Readable.from([list])
      )
      await execCpFromPod(podName, `/__w/${name}`, staging, name, POD_FILE_LIST)
    }

    for (const path of changes.remove) {
      await fs.promises.rm(join(workspace, path), {
        recursive: true,
        force: true
      })
    }
    for (const path of changes.directories) {
      await ensureDirectory(workspace, path)
    }
    const stagedWorkspace = join(staging, name)
    for (const path of changes.copy) {
      const source = join(stagedWorkspace, path)
      const target = join(workspace, path)
      if (!(await lstatOrUndefined(source))) {
        // The copy omits pod-local symlinks; drop the runner's old version.
        await fs.promises.rm(target, { recursive: true, force: true })
        continue
      }
      await ensureDirectory(workspace, dirname(path))
      if ((await lstatOrUndefined(target))?.isDirectory()) {
        await fs.promises.rm(target, { recursive: true, force: true })
      }
      // rename replaces a file or symlink without following it.
      await fs.promises.rename(source, target)
    }
  } finally {
    await fs.promises.rm(staging, { recursive: true, force: true })
  }
}

// Creates each missing directory under root without following symlinks, so a
// runner-side link cannot redirect writes outside the workspace.
async function ensureDirectory(root: string, path: string): Promise<void> {
  if (path === '.' || path === '') {
    return
  }
  let current = root
  for (const part of path.split('/')) {
    current = join(current, part)
    const stat = await lstatOrUndefined(current)
    if (stat?.isDirectory()) {
      continue
    }
    if (stat) {
      await fs.promises.rm(current, { recursive: true, force: true })
    }
    await fs.promises.mkdir(current)
  }
}

async function lstatOrUndefined(path: string): Promise<fs.Stats | undefined> {
  try {
    return await fs.promises.lstat(path)
  } catch (error) {
    if ((error as { code?: string }).code === 'ENOENT') {
      return undefined
    }
    throw error
  }
}

async function loadState(
  statePath: string,
  podName: string,
  workspace: string
): Promise<WorkspaceManifest | undefined> {
  try {
    const state = JSON.parse(
      await fs.promises.readFile(statePath, 'utf8')
    ) as WorkspaceState
    // A different pod or workspace means the runner copy is not the one listed.
    if (
      state.version !== STATE_VERSION ||
      state.pod !== podName ||
      state.workspace !== workspace ||
      !isAbsolute(state.workspace)
    ) {
      return undefined
    }
    return {
      time: state.time,
      entries: new Map(
        state.entries.map(([path, mode, size, mtime, ctime, inode]) => [
          path,
          { mode, size, mtime, ctime, inode }
        ])
      )
    }
  } catch {
    return undefined
  }
}

async function saveState(
  statePath: string,
  podName: string,
  workspace: string,
  manifest: WorkspaceManifest
): Promise<void> {
  const state: WorkspaceState = {
    version: STATE_VERSION,
    pod: podName,
    workspace,
    time: manifest.time,
    entries: [...manifest.entries].map(([path, e]) => [
      path,
      e.mode,
      e.size,
      e.mtime,
      e.ctime,
      e.inode
    ])
  }
  const temporary = `${statePath}.tmp`
  await fs.promises.writeFile(temporary, JSON.stringify(state))
  await fs.promises.rename(temporary, statePath)
}
