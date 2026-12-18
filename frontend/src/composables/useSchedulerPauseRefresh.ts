import type { Ref } from 'vue'
import { useDocumentVisibility } from '@vueuse/core'
import { watch } from 'vue'

// 仅在当前页存在暂停时回读，兼顾插件提前解除、延长及后台标签页恢复
export function useSchedulerPauseRefresh(
  nextResume: () => number,
  query: { loading: Ref<boolean>, execute: (options: { background: true, silent: true }) => Promise<boolean> },
) {
  const visibility = useDocumentVisibility()
  watch([nextResume, visibility, query.loading], ([until, visible, loading], _, onCleanup) => {
    if (!Number.isFinite(until) || visible !== 'visible' || loading)
      return
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    async function refresh() {
      await query.execute({ background: true, silent: true })
      if (!stopped)
        timer = setTimeout(refresh, 60_000)
    }
    timer = setTimeout(refresh, Math.min(60_000, Math.max(1000, until - Date.now() + 100)))
    onCleanup(() => {
      stopped = true
      clearTimeout(timer)
    })
  })
}
