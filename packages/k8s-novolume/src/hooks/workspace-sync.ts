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

const STATE_VERSION = 2
const S_IFMT = 0o170000
const S_IFDIR = 0o040000
const POD_FILE_LIST = '/__w/.workspace-sync-list'
const NEWLINE = '\n'
// Exec output can lose its tail, and a listing cut at a line boundary would
// make files look deleted. The listing ends with this line only when complete.
const END_OF_LISTING = 'end of workspace listing'
const LISTING_ATTEMPTS = 2

class IncompleteListingError extends Error {
  constructor() {
    super('Workspace listing is incomplete')
  }
}

export interface WorkspaceEntry {
  mode: number
  size: number
  mtime: number
  ctime: number
  // A string: 64-bit inode numbers can exceed Number.MAX_SAFE_INTEGER.
  inode: string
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
  // Directories to create on the runner or whose permissions changed, with
  // the pod's mode.
  directories: { path: string; mode: number }[]
  // Paths to delete on the runner before applying the rest.
  remove: string[]
}

interface WorkspaceState {
  version: number
  pod: string
  workspace: string
  time: number
  entries: [string, number, number, number, number, string][]
}

export function manifestCommand(workspaceInPod: string): string {
  // stat -c is already required by listDirAllCommand. A file name with a
  // newline cannot be listed one per line, so those workspaces are copied in
  // full.
  return [
    `cd ${shlex.quote(workspaceInPod)} || exit 1`,
    'date +%s',
    `if [ -n "$(find . -name '*${NEWLINE}*' | head -n 1)" ]; then echo 'file name contains a newline' >&2; exit 3; fi`,
    `find . ! -path . -exec stat -c '%f %s %Y %Z %i %n' {} + && echo '${END_OF_LISTING}'`
  ].join(NEWLINE)
}

export function parseManifest(output: string): WorkspaceManifest {
  const lines = output.split(NEWLINE)
  while (lines.length > 0 && lines[lines.length - 1] === '') {
    lines.pop()
  }
  if (lines.pop() !== END_OF_LISTING) {
    throw new IncompleteListingError()
  }
  const time = Number(lines[0])
  if (!lines[0] || !Number.isSafeInteger(time)) {
    throw new Error('Workspace listing has no start time')
  }
  const entries = new Map<string, WorkspaceEntry>()
  for (const line of lines.slice(1)) {
    if (!line) {
      continue
    }
    const match = /^([0-9a-f]+) (\d+) (-?\d+) (-?\d+) (\d+) \.\/(.+)$/.exec(
      line
    )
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
      inode: match[5]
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
  const directories: { path: string; mode: number }[] = []
  const removed = new Set<string>()

  for (const [path, entry] of next.entries) {
    const old = previous.entries.get(path)
    const typeChanged =
      old !== undefined && (old.mode & S_IFMT) !== (entry.mode & S_IFMT)
    if (typeChanged) {
      removed.add(path)
    }
    if (isDirectory(entry)) {
      if (!old || typeChanged || old.mode !== entry.mode) {
        directories.push({ path, mode: entry.mode & 0o7777 })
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
  directories.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0))
  return { copy, directories, remove }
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
    for (let attempt = 1; !next && attempt <= LISTING_ATTEMPTS; attempt++) {
      try {
        next = parseManifest(
          await execPodOutput(podName, JOB_CONTAINER_NAME, [
            'sh',
            '-c',
            manifestCommand(`/__w/${name}`)
          ])
        )
      } catch (error) {
        core.info(
          `Listing the job pod workspace failed (attempt ${attempt}): ${formatError(error)}`
        )
        // Only output that lost its tail can succeed on a retry; a missing
        // stat -c or a file name with a newline fails every time.
        if (!(error instanceof IncompleteListingError)) {
          break
        }
      }
    }
    if (!next) {
      core.info('Copying all of the job pod workspace')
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
      await applyChanges(
        podName,
        workspace,
        workdir,
        changes,
        existingDirectories(previous, next)
      )
      await saveState(statePath, podName, workspace, next)
      core.debug(
        `Workspace synchronized: ${changes.copy.length} copied, ${changes.directories.length} directories created, ${changes.remove.length} removed`
      )
      return
    } catch (error) {
      core.info(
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

// Directories in both listings. The runner copy already has them, unless
// something outside the hook changed it; then only a full copy can repair it.
function existingDirectories(
  previous: WorkspaceManifest,
  next: WorkspaceManifest
): Set<string> {
  const existing = new Set<string>()
  for (const [path, entry] of next.entries) {
    const old = previous.entries.get(path)
    if (old && isDirectory(old) && isDirectory(entry)) {
      existing.add(path)
    }
  }
  return existing
}

async function applyChanges(
  podName: string,
  workspace: string,
  workdir: string,
  changes: WorkspaceChanges,
  existing: Set<string>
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
        // A short list would silently skip changed files.
        [
          'sh',
          '-c',
          `cat > ${POD_FILE_LIST} && [ "$(wc -c < ${POD_FILE_LIST})" -eq ${Buffer.byteLength(list)} ]`
        ],
        podName,
        JOB_CONTAINER_NAME,
        Readable.from([list])
      )
      await execCpFromPod(podName, `/__w/${name}`, staging, name, POD_FILE_LIST)
    }

    for (const path of changes.remove) {
      await checkParents(workspace, path, existing)
      await fs.promises.rm(join(workspace, path), {
        recursive: true,
        force: true
      })
    }
    for (const { path } of changes.directories) {
      await ensureDirectory(workspace, path, existing)
    }
    const stagedWorkspace = join(staging, name)
    for (const path of changes.copy) {
      const source = join(stagedWorkspace, path)
      const target = join(workspace, path)
      if (!(await lstatOrUndefined(source))) {
        // The copy omits pod-local symlinks; drop the runner's old version.
        await checkParents(workspace, path, existing)
        await fs.promises.rm(target, { recursive: true, force: true })
        continue
      }
      await ensureDirectory(workspace, dirname(path), existing)
      if ((await lstatOrUndefined(target))?.isDirectory()) {
        await fs.promises.rm(target, { recursive: true, force: true })
      }
      // rename replaces a file or symlink without following it.
      await fs.promises.rename(source, target)
    }
    // Apply modes as a full copy's extraction does, once the contents are in
    // place and deepest first, so a read-only directory cannot block them.
    const umask = process.umask()
    for (const { path, mode } of [...changes.directories].reverse()) {
      const target = join(workspace, path)
      if ((await lstatOrUndefined(target))?.isDirectory()) {
        await fs.promises.chmod(target, mode & 0o777 & ~umask)
      }
    }
  } finally {
    await fs.promises.rm(staging, { recursive: true, force: true })
  }
}

// Creates each missing directory under root without following symlinks, so a
// runner-side link cannot redirect writes outside the workspace. A directory
// that should already exist must not be recreated: files it held would be
// missing.
async function ensureDirectory(
  root: string,
  path: string,
  existing: Set<string>
): Promise<void> {
  if (path === '.' || path === '') {
    return
  }
  const parts = path.split('/')
  let current = root
  for (let i = 0; i < parts.length; i++) {
    current = join(current, parts[i])
    const stat = await lstatOrUndefined(current)
    if (stat?.isDirectory()) {
      continue
    }
    if (existing.has(parts.slice(0, i + 1).join('/'))) {
      throw new Error(`Runner workspace changed outside the hook: ${current}`)
    }
    if (stat) {
      await fs.promises.rm(current, { recursive: true, force: true })
    }
    await fs.promises.mkdir(current)
  }
}

// Removing a path under a runner-side link would delete files outside the
// workspace, so every parent that exists must be a real directory.
async function checkParents(
  root: string,
  path: string,
  existing: Set<string>
): Promise<void> {
  const parts = path.split('/').slice(0, -1)
  let current = root
  for (let i = 0; i < parts.length; i++) {
    current = join(current, parts[i])
    const stat = await lstatOrUndefined(current)
    if (stat?.isDirectory()) {
      continue
    }
    if (stat || existing.has(parts.slice(0, i + 1).join('/'))) {
      throw new Error(`Runner workspace changed outside the hook: ${current}`)
    }
    // A parent that is new in the pod holds nothing to remove yet.
    return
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
