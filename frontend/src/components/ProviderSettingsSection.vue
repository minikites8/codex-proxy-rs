<script setup lang="ts">
import type { RequestProfileProvider } from '@/providers/catalog'
import { useI18n } from 'vue-i18n'
import ProviderSelect from '@/components/ProviderSelect.vue'
import { REQUEST_PROFILE_PROVIDER_IDS } from '@/providers/catalog'

defineProps<{ disabled?: boolean }>()
const provider = defineModel<RequestProfileProvider>({ required: true })
const { t } = useI18n({ useScope: 'global' })
</script>

<template>
  <section class="grid min-w-0 gap-4" :aria-label="t('common.providers.settings')">
    <div class="flex justify-end">
      <ProviderSelect
        v-model="provider"
        :providers="REQUEST_PROFILE_PROVIDER_IDS"
        :disabled="disabled"
        class="shrink-0"
      />
    </div>
    <slot />
  </section>
</template>
