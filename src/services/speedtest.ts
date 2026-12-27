import type {
  ProxyGroupView_Serialize as ProxyGroupView,
  ProxyNodeView_Serialize as ProxyNodeView,
  ProxyViewV1_Serialize as ProxyViewV1,
  SpeedTestProgress_Deserialize as SpeedTestProgress,
  SpeedTestResult_Deserialize as SpeedTestResult,
} from './bindings'
import { cancelSpeedTest, runSpeedTest } from './cmds'

export type SpeedTestRunOutcome = {
  cancelled: boolean
  error: string | null
}

export type SpeedTestSnapshot = {
  running: boolean
  total: number
  completed: number
  cancelled: boolean
  error: string | null
  version: number
}

export type ProxySpeedEntry = {
  testing: boolean
  result?: SpeedTestResult
}

const EMPTY_ENTRY: ProxySpeedEntry = { testing: false }
const BUILTIN_NODE_NAMES = new Set([
  'DIRECT',
  'REJECT',
  'REJECT-DROP',
  'PASS',
  'COMPATIBLE',
  'GLOBAL',
])
const BUILTIN_NODE_TYPES = new Set([
  'direct',
  'reject',
  'rejectdrop',
  'pass',
  'compatible',
])

const isTestableNode = (node: Pick<ProxyNodeView, 'name' | 'type'>) =>
  !BUILTIN_NODE_NAMES.has(node.name) &&
  !BUILTIN_NODE_TYPES.has(node.type.toLowerCase())

const findGroup = (
  view: ProxyViewV1,
  groupName: string,
): ProxyGroupView | undefined =>
  view.global?.name === groupName
    ? view.global
    : view.groups.find((group) => group.name === groupName)

const emptySnapshot = (): SpeedTestSnapshot => ({
  running: false,
  total: 0,
  completed: 0,
  cancelled: false,
  error: null,
  version: 0,
})

const errorMessage = (error: unknown) => {
  if (
    typeof error === 'object' &&
    error !== null &&
    'detail' in error &&
    typeof error.detail === 'string'
  ) {
    return error.detail
  }
  return error instanceof Error ? error.message : String(error)
}

class SpeedTestManager {
  private results = new Map<string, SpeedTestResult>()
  private activeNames = new Set<string>()
  private lastRunNames = new Set<string>()
  private entries = new Map<string, ProxySpeedEntry>()
  private globalListeners = new Set<() => void>()
  private nameListeners = new Map<string, Set<() => void>>()
  private snapshot = emptySnapshot()
  private cancelRequested = false

  readonly subscribe = (listener: () => void) => {
    this.globalListeners.add(listener)
    return () => {
      this.globalListeners.delete(listener)
    }
  }

  readonly subscribeName = (name: string, listener: () => void) => {
    const listeners = this.nameListeners.get(name) ?? new Set<() => void>()
    listeners.add(listener)
    this.nameListeners.set(name, listeners)
    return () => {
      const current = this.nameListeners.get(name)
      if (!current) return
      current.delete(listener)
      if (current.size === 0) this.nameListeners.delete(name)
    }
  }

  readonly getSnapshot = () => this.snapshot

  readonly getEntry = (name: string): ProxySpeedEntry =>
    this.entries.get(name) ?? EMPTY_ENTRY

  readonly getResult = (name: string): SpeedTestResult | undefined =>
    this.results.get(name)

  wasTestedInLastRun(name: string): boolean {
    return this.lastRunNames.has(name)
  }

  start(names: readonly string[]): Promise<SpeedTestRunOutcome> {
    if (this.snapshot.running) {
      return Promise.reject(new Error('a speed test is already running'))
    }
    const unique = [
      ...new Set(names.map((name) => name.trim()).filter(Boolean)),
    ]
    if (unique.length === 0) {
      return Promise.reject(
        new Error('no proxy nodes were selected for the speed test'),
      )
    }

    this.cancelRequested = false
    this.lastRunNames = new Set(unique)
    for (const name of unique) {
      this.results.delete(name)
      this.activeNames.add(name)
      this.setEntry(name, { testing: true })
    }
    this.publish({
      running: true,
      total: unique.length,
      completed: 0,
      cancelled: false,
      error: null,
    })
    return this.execute(unique)
  }

  async cancel(): Promise<void> {
    if (!this.snapshot.running) return
    this.cancelRequested = true
    try {
      await cancelSpeedTest()
    } catch (error) {
      this.cancelRequested = false
      throw error
    }
  }

  private async execute(names: string[]): Promise<SpeedTestRunOutcome> {
    const state: { outcome: SpeedTestRunOutcome | null } = { outcome: null }
    const handleProgress = (progress: SpeedTestProgress) => {
      if (progress.result) this.recordResult(progress.result)
      if (progress.phase === 'finished') {
        const outcome = {
          cancelled: progress.cancelled,
          error: progress.error ?? null,
        }
        state.outcome = outcome
        this.finish(outcome.cancelled, outcome.error)
        return
      }
      this.publish({
        total: progress.total,
        completed: progress.completed,
      })
    }

    try {
      await runSpeedTest(names, handleProgress)
    } catch (error) {
      if (!state.outcome) {
        const message = errorMessage(error)
        state.outcome = { cancelled: this.cancelRequested, error: message }
        this.finish(this.cancelRequested, message)
      }
      throw error
    }

    const outcome = state.outcome
    if (outcome) return outcome
    const fallback = { cancelled: this.cancelRequested, error: null }
    this.finish(fallback.cancelled, fallback.error)
    return fallback
  }

  private recordResult(result: SpeedTestResult) {
    this.results.set(result.name, result)
    this.activeNames.delete(result.name)
    this.setEntry(result.name, { testing: false, result })
  }

  private finish(cancelled: boolean, error: string | null) {
    if (!this.snapshot.running) return
    const wasCancelled = cancelled || this.cancelRequested
    this.cancelRequested = false
    for (const name of this.activeNames) {
      const entry = this.entries.get(name)
      if (entry?.testing) this.setEntry(name, { testing: false })
    }
    this.activeNames.clear()
    this.publish({ running: false, cancelled: wasCancelled, error })
  }

  private publish(patch: Partial<Omit<SpeedTestSnapshot, 'version'>>) {
    this.snapshot = {
      ...this.snapshot,
      ...patch,
      version: this.snapshot.version + 1,
    }
    for (const listener of [...this.globalListeners]) listener()
  }

  private setEntry(name: string, entry: ProxySpeedEntry) {
    const previous = this.entries.get(name)
    if (
      previous &&
      previous.testing === entry.testing &&
      previous.result === entry.result
    ) {
      return
    }
    if (!entry.testing && !entry.result) {
      this.entries.delete(name)
    } else {
      this.entries.set(name, entry)
    }
    const listeners = this.nameListeners.get(name)
    if (!listeners) return
    for (const listener of [...listeners]) listener()
  }
}

const speedTestManager = new SpeedTestManager()

export default speedTestManager

export const collectGroupNodeNames = (
  view: ProxyViewV1 | undefined,
  groupName: string,
): string[] => {
  if (!view) return []
  const names = new Set<string>()
  const visited = new Set<string>()
  const walk = (group: ProxyGroupView) => {
    if (visited.has(group.name)) return
    visited.add(group.name)
    for (const ref of group.members) {
      if (ref.kind === 'group') {
        const nested = findGroup(view, ref.name)
        if (nested) walk(nested)
      } else if (ref.kind === 'node' && !BUILTIN_NODE_NAMES.has(ref.name)) {
        const record = view.records[ref.recordId]
        if (!record || isTestableNode(record)) names.add(ref.name)
      }
    }
  }
  const group = findGroup(view, groupName)
  if (group) walk(group)
  return [...names]
}

export const collectAllNodeNames = (
  view: ProxyViewV1 | undefined,
): string[] => {
  if (!view) return []
  const names = new Set<string>()
  for (const node of Object.values(view.records)) {
    if (isTestableNode(node)) names.add(node.name)
  }
  return [...names]
}
