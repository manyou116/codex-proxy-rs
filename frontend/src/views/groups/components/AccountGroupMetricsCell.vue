<script setup lang="ts">
import type { Component } from 'vue'

import type { AccountGroup } from '@/api'
import { ZPopover } from '@codex-proxy/ui'
import { AlertTriangle, CircleCheck, Grid2X2, Users } from '@lucide/vue'
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'

import { formatUsd } from '@/utils/format'

const props = defineProps<{
  group: AccountGroup
  kind: MetricKind
}>()

const { t } = useI18n({ useScope: 'global' })

type MetricKind = 'accounts' | 'capacity' | 'usage'
type MetricTone = 'primary' | 'secondary' | 'success' | 'warning' | 'active'

interface MetricItem {
  label: string
  value: string | number
  tone: MetricTone
  icon?: Component
  breakdown?: boolean
}

const toneClasses: Record<MetricTone, string> = {
  primary: 'text-z-text',
  secondary: 'text-z-text-secondary',
  success: 'text-z-success-text',
  warning: 'text-z-warning',
  active: 'text-z-success',
}

const restrictions = computed(() => {
  const counts = props.group.accountSummary.restrictions
  const labels = {
    disabled: t('accounts.fields.deactivated'),
    error: t('accounts.fields.error'),
    quotaPaused: t('accounts.quotaSettings.badge'),
    quotaExhausted: t('accounts.fields.quotaExhausted'),
    rateLimited: t('accounts.fields.rateLimiting'),
    errorProtection: t('accounts.status.errorProtection'),
    pluginPaused: t('accounts.status.pluginPaused'),
  }
  return (Object.keys(labels) as (keyof typeof labels)[])
    .filter(key => counts[key] > 0)
    .map(key => ({ key, label: labels[key], count: counts[key] }))
})

const metrics = computed<MetricItem[]>(() => {
  if (props.kind === 'accounts') {
    return [
      {
        label: t('common.status.available'),
        value: props.group.accountSummary.available,
        tone: 'success',
        icon: CircleCheck,
      },
      {
        label: t('groups.metrics.restricted'),
        value: props.group.accountSummary.limited,
        tone: 'warning',
        icon: AlertTriangle,
        breakdown: props.group.accountSummary.limited > 0,
      },
      {
        label: t('groups.metrics.total'),
        value: props.group.accountSummary.total,
        tone: 'primary',
        icon: Users,
      },
    ]
  }

  if (props.kind === 'capacity') {
    return [
      {
        label: t('groups.metrics.concurrency'),
        value: `${props.group.capacity.usedSlots ?? '—'} / ${props.group.capacity.totalSlots ?? '∞'}`,
        tone: (props.group.capacity.usedSlots ?? 0) > 0
          ? 'active'
          : 'primary',
        icon: Grid2X2,
      },
    ]
  }

  return [
    {
      label: t('groups.metrics.today'),
      value: formatUsd(props.group.usage.todayUsd),
      tone: 'primary',
    },
    {
      label: t('groups.metrics.cumulative'),
      value: formatUsd(props.group.usage.retainedTotalUsd),
      tone: 'secondary',
    },
  ]
})
</script>

<template>
  <dl v-if="kind === 'usage'" class="m-0 grid grid-cols-[auto_auto] justify-start gap-x-2 gap-y-0.5 text-xs leading-4">
    <template v-for="metric in metrics" :key="metric.label">
      <dt class="text-z-text-quaternary">
        {{ metric.label }}
      </dt>
      <dd class="m-0 font-mono font-semibold tabular-nums" :class="toneClasses[metric.tone]">
        {{ metric.value }}
      </dd>
    </template>
  </dl>

  <dl v-else class="m-0 flex items-center gap-2.5 whitespace-nowrap text-xs leading-none">
    <div v-for="metric in metrics" :key="metric.label" class="inline-flex min-w-0 items-center gap-1">
      <dt class="flex items-center" :class="toneClasses[metric.tone]">
        <component :is="metric.icon" v-if="metric.icon" class="size-3 shrink-0" />
        <span class="sr-only">{{ metric.label }}</span>
      </dt>
      <dd class="m-0 font-mono font-semibold tabular-nums" :class="toneClasses[metric.tone]">
        <ZPopover v-if="metric.breakdown" :trigger="['hover', 'click']" placement="top">
          <template #reference="{ open }">
            <button type="button" :aria-expanded="open" aria-haspopup="dialog" :aria-label="`${metric.label} ${metric.value}`" class="cursor-pointer border-0 bg-transparent p-0 text-inherit underline decoration-dotted underline-offset-2">
              {{ metric.value }}
            </button>
          </template>
          <dl class="m-0 grid min-w-40 grid-cols-[1fr_auto] gap-x-4 gap-y-2 p-3 text-z-sm text-z-text">
            <template v-for="item in restrictions" :key="item.key">
              <dt>{{ item.label }}</dt>
              <dd class="m-0 text-right font-mono tabular-nums">
                {{ item.count }}
              </dd>
            </template>
          </dl>
        </ZPopover>
        <template v-else>
          {{ metric.value }}
        </template>
      </dd>
    </div>
  </dl>
</template>
