import { useCallback, useMemo, useSyncExternalStore } from 'react'

import { useProxiesData } from '@/providers/app-data-context'
import { errorDetail, showNotice } from '@/services/notice-service'
import speedTestManager, {
  collectAllNodeNames,
  collectGroupNodeNames,
  type ProxySpeedEntry,
  type SpeedTestSnapshot,
} from '@/services/speedtest'

const subscribe = speedTestManager.subscribe
const getSnapshot = speedTestManager.getSnapshot
const getRunning = () => speedTestManager.getSnapshot().running
const getVersion = () => speedTestManager.getSnapshot().version

export const useSpeedTestSnapshot = (): SpeedTestSnapshot =>
  useSyncExternalStore(subscribe, getSnapshot, getSnapshot)

export const useSpeedTestRunning = (): boolean =>
  useSyncExternalStore(subscribe, getRunning, getRunning)

export const useSpeedTestVersion = (): number =>
  useSyncExternalStore(subscribe, getVersion, getVersion)

export const useProxySpeed = (name: string): ProxySpeedEntry => {
  const subscribeName = useCallback(
    (listener: () => void) => speedTestManager.subscribeName(name, listener),
    [name],
  )
  const getEntry = useCallback(() => speedTestManager.getEntry(name), [name])
  return useSyncExternalStore(subscribeName, getEntry, getEntry)
}

export const useSpeedTestActions = () => {
  const { proxyView } = useProxiesData()
  const allNodeNames = useMemo(
    () => collectAllNodeNames(proxyView),
    [proxyView],
  )

  const start = useCallback((names: string[]) => {
    if (speedTestManager.getSnapshot().running) {
      showNotice.warning('proxies.page.speedTest.alreadyRunning')
      return
    }
    if (names.length === 0) {
      showNotice.warning('proxies.page.speedTest.noNodes')
      return
    }
    void speedTestManager
      .start(names)
      .then((outcome) => {
        if (outcome.cancelled) {
          showNotice.info('proxies.page.speedTest.cancelled')
        } else if (outcome.error) {
          showNotice.error('proxies.page.speedTest.failedDetail', {
            detail: outcome.error,
          })
        }
      })
      .catch((error) => {
        showNotice.error('proxies.page.speedTest.failedDetail', {
          detail: errorDetail(error) || String(error),
        })
      })
  }, [])

  const runGroup = useCallback(
    (groupName: string) => {
      start(collectGroupNodeNames(proxyView, groupName))
    },
    [proxyView, start],
  )

  const runAll = useCallback(() => {
    start(allNodeNames)
  }, [allNodeNames, start])

  const cancel = useCallback(() => {
    void speedTestManager.cancel().catch((error) => {
      showNotice.error(error)
    })
  }, [])

  return { runGroup, runAll, cancel, hasNodes: allNodeNames.length > 0 }
}
