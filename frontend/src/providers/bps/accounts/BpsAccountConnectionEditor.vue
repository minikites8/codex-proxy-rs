<script setup lang="ts">
import type { BpsAccountOptions } from './connection'
import type { Account, AccountConnectionUpdate } from '@/api'
import { ZFormItem, ZSegmented } from '@codex-proxy/ui'
import { computed, ref, shallowRef, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { getAccountDetail } from '@/api'
import { useRequestState } from '@/composables/useRequestState'
import { notification } from '@/plugins/notification'
import { errorMessage } from '@/utils/operation'
import { bpsConnectionChanges, parseBpsAccountOptions } from './connection'
import OptionsFields from './OptionsFields.vue'

const props = defineProps<{ account: Account, open: boolean, disabled: boolean }>()
const { t } = useI18n({ useScope: 'global' })
const transportOptions = [
  { label: 'WS', value: 'prefer_websocket' },
  { label: 'SSE', value: 'http' },
]
const configurationRequest = useRequestState(cause => notification.error({
  message: errorMessage(cause, t('accounts.editor.loadError')),
}))
const options = ref<BpsAccountOptions>()
const savedOptions = shallowRef<BpsAccountOptions>()
const transport = shallowRef<NonNullable<AccountConnectionUpdate['transport']> | ''>('')
const savedTransport = shallowRef<NonNullable<AccountConnectionUpdate['transport']>>()
const canSave = computed(() => Boolean(savedOptions.value && savedTransport.value))
const formModel = computed(() => options.value ?? {})
const change = computed<AccountConnectionUpdate | undefined>(() => {
  if (!canSave.value || !transport.value)
    return undefined
  const changes = bpsConnectionChanges(options.value, savedOptions.value)
  return changes || transport.value !== savedTransport.value
    ? { transport: transport.value, ...changes }
    : undefined
})
defineExpose({ formModel, canSave, change })

watch([
  () => props.open,
  () => props.account.id,
], async ([open, accountId]) => {
  configurationRequest.invalidate()
  if (!open)
    return
  options.value = undefined
  savedOptions.value = undefined
  transport.value = ''
  savedTransport.value = undefined
  const requestId = configurationRequest.start()
  try {
    const detail = await getAccountDetail({ accountId }, { signal: configurationRequest.signal, silent: true })
    if (!configurationRequest.isCurrent(requestId))
      return
    const configuration = parseBpsAccountOptions(detail.credentialConfiguration)
    const saved = detail.credentialConfiguration?.transport
    if (!configuration || (saved !== 'http' && saved !== 'prefer_websocket'))
      throw new Error(t('accounts.editor.oauthUnavailable'))
    options.value = { ...configuration }
    savedOptions.value = configuration
    transport.value = saved
    savedTransport.value = saved
  }
  catch (error) {
    configurationRequest.fail(requestId, error)
  }
  finally {
    configurationRequest.finish(requestId)
  }
}, { immediate: true })
</script>

<template>
  <div class="col-span-full grid gap-4.5">
    <ZFormItem :label="t('accounts.editor.transportLabel')">
      <ZSegmented v-model="transport" class="w-40" :aria-label="t('accounts.editor.transportLabel')" :options="transportOptions" :disabled="disabled || !canSave" />
    </ZFormItem>
    <OptionsFields v-if="options" v-model="options" :disabled="disabled || !canSave" />
  </div>
</template>
