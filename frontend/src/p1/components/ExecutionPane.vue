<script lang="ts" setup>
import { computed, ref, watch } from 'vue';
import type {
  CommittedMessage,
  StreamConnectionState,
  SupplementRecord,
  TaskSnapshot,
  ToolActivity
} from '../types/api';
import {
  formatDuration,
  formatTime,
  interactionIdOf,
  isTerminalDisplayStatus,
  messageText,
  shouldShowThresholdForm,
  supplementStateLabel
} from '../utils/view';

export interface PendingWriteInfo {
  requestId: string;
  label: string;
  commandQueryUrl?: string | null;
  canRetry: boolean;
}

const props = defineProps<{
  snapshot: TaskSnapshot | null;
  messages?: CommittedMessage[];
  tools?: ToolActivity[];
  temporaryText?: string;
  connection?: StreamConnectionState;
  busyAction?: string | null;
  actionError?: string | null;
  pendingWrite?: PendingWriteInfo | null;
  queryingCommand?: boolean;
  supplementResetNonce?: number;
  goal?: string | null;
}>();

const emit = defineEmits<{
  submitThreshold: [payload: { threshold: number }];
  appendInput: [payload: { text: string }];
  taskAction: [action: 'pause' | 'resume' | 'cancel' | 'retryDelivery'];
  copyAsNew: [];
  reconnectStream: [];
  queryPendingWrite: [];
  retryPendingWrite: [];
  dismissPendingWrite: [];
}>();

const thresholdText = ref<string | number>('');
const thresholdError = ref<string | null>(null);
const supplementText = ref('');
const supplementError = ref<string | null>(null);

const interactionKey = computed(() => {
  const snap = props.snapshot;
  if (!snap || !snap.pendingInteraction) {
    return null;
  }
  return `${snap.taskId}:${snap.pendingInteraction.id}:${snap.turnId}`;
});

watch(interactionKey, () => {
  thresholdText.value = '';
  thresholdError.value = null;
});

watch(
  () => props.snapshot?.taskId,
  () => {
    supplementText.value = '';
    supplementError.value = null;
  }
);

watch(
  () => props.supplementResetNonce,
  () => {
    supplementText.value = '';
    supplementError.value = null;
  }
);

const showThresholdForm = computed(() => shouldShowThresholdForm(props.snapshot));

const thresholdMin = computed(() => props.snapshot?.pendingInteraction?.min ?? 0);
const thresholdMax = computed(() => props.snapshot?.pendingInteraction?.max ?? 10000);

const canAppendInput = computed(() =>
  Boolean(props.snapshot?.allowedActions?.includes('appendInput'))
);

const isReconcileOnly = computed(() => {
  const status = props.snapshot?.displayStatus;
  return status === 'NEEDS_RECONCILIATION' || status === 'DEFINITION_MISSING';
});

const showResumeButton = computed(() => {
  const snap = props.snapshot;
  return Boolean(snap?.allowedActions.includes('resume')) && snap?.displayStatus !== 'CANCELING';
});

const showPauseButton = computed(() =>
  Boolean(props.snapshot?.allowedActions.includes('pause')) && props.snapshot?.displayStatus !== 'CANCELING'
);

const showCancelButton = computed(() =>
  Boolean(props.snapshot?.allowedActions.includes('cancel')) && props.snapshot?.displayStatus !== 'CANCELING'
);

const showRetryDeliveryButton = computed(() =>
  Boolean(props.snapshot?.allowedActions.includes('retryDelivery'))
);

const showCopyNewButton = computed(() =>
  Boolean(props.snapshot && (isTerminalDisplayStatus(props.snapshot.displayStatus) || props.snapshot.displayStatus === 'DELIVERY_ERROR'))
);

const mergedToolCards = computed<ToolActivity[]>(() => {
  const byKey = new Map<string, ToolActivity>();
  for (const item of props.snapshot?.toolEvidences ?? []) {
    const name = typeof item.name === 'string' && item.name ? item.name : 'check_batch';
    const summary = item.scannedCount != null && item.threshold != null
      ? `已登记核对证据：阈值 ${item.threshold}，扫描 ${item.scannedCount} 条，异常 ${item.anomalyCount ?? (item.anomalyIds?.length ?? 0)} 条${item.batchVersion ? `（批次 ${item.batchVersion}）` : ''}`
      : `已登记核对证据${item.batchVersion ? `（批次 ${item.batchVersion}）` : ''}（证据引用 ${item.toolCallId}）`;
    byKey.set(item.toolCallId, {
      key: item.toolCallId,
      toolCallId: item.toolCallId,
      name,
      state: 'SUCCESS',
      summary,
      durationMs: null,
      updatedAt: item.createdAt ?? 0
    });
  }
  for (const activity of props.tools ?? []) {
    const mergeKey = activity.toolCallId || activity.key;
    const prev = byKey.get(mergeKey);
    byKey.set(activity.key, prev
      ? {
          ...activity,
          name: activity.name && activity.name !== '工具调用' ? activity.name : prev.name,
          summary: activity.summary && activity.summary !== '状态更新' && !activity.summary.startsWith('{"')
            ? activity.summary
            : prev.summary,
          durationMs: activity.durationMs ?? prev.durationMs
        }
      : activity);
    if (activity.key !== mergeKey) {
      byKey.delete(mergeKey);
    }
  }
  return Array.from(byKey.values());
});

const displayMessages = computed(() => {
  if (props.messages && props.messages.length) {
    return props.messages;
  }
  return props.snapshot?.messages ?? [];
});

const streamState = computed<StreamConnectionState>(() =>
  props.connection ?? { mode: 'idle', degraded: false, consecutiveErrors: 0, label: '未连接' }
);

const supplements = computed<SupplementRecord[]>(() => props.snapshot?.supplements ?? []);

function submitThreshold(): void {
  thresholdError.value = null;
  const raw = String(thresholdText.value ?? '').trim();
  const value = Number(raw);
  if (!raw || !Number.isInteger(value) || value < thresholdMin.value || value > thresholdMax.value) {
    thresholdError.value = `阈值必须是 ${thresholdMin.value}..${thresholdMax.value} 的整数`;
    return;
  }
  emit('submitThreshold', { threshold: value });
}

function submitSupplement(): void {
  supplementError.value = null;
  const text = supplementText.value.trim();
  if (!text) {
    supplementError.value = '补充说明不能为空';
    return;
  }
  emit('appendInput', { text });
}

function onSupplementAccepted(): void {
  // Called only on explicit clear button; submission keeps text until server confirms via refresh.
  supplementText.value = '';
  supplementError.value = null;
}

defineExpose({ onSupplementAccepted, thresholdText, supplementText });

function supplementBadgeClass(state: string): string {
  if (state === 'APPLIED') {
    return 'badge-success';
  }
  if (state === 'NOT_APPLIED') {
    return 'badge-danger';
  }
  return 'badge-warn';
}
</script>

<template>
  <section class="pane execution-pane" data-testid="execution-pane">
    <div v-if="!snapshot" class="empty-state">
      <h2>尚未选择任务</h2>
      <p>在左侧选择一个核对任务，或新建一个核对任务开始。</p>
    </div>

    <template v-else>
      <div class="exec-header">
        <div class="exec-title-row">
          <h2>{{ snapshot.batchId }} 批次核对</h2>
          <span class="status-badge status-lg" :class="`status-${snapshot.displayStatus.toLowerCase()}`" data-testid="display-status-label">
            {{ snapshot.displayLabel }}
          </span>
        </div>
        <p class="exec-goal">目标：{{ goal || `核对 ${snapshot.batchId}，生成异常清单` }}（输入版本 {{ snapshot.inputRevision || '—' }}）</p>
        <div class="meta-line">
          <span>{{ snapshot.batchId }} / {{ snapshot.dataVersion }}</span>
          <span>· 输入版本 {{ snapshot.inputRevision || '—' }}</span>
          <span>· 更新 {{ formatTime(snapshot.updatedAt) }}</span>
        </div>

        <div class="connection-bar" :class="{ degraded: streamState.degraded }" data-testid="connection-bar">
          <span class="conn-dot" :class="`conn-${streamState.mode}`"></span>
          <span data-testid="connection-label">
            {{ streamState.degraded ? '实时连接已降级，当前采用定时快照轮询' : streamState.label }}
          </span>
          <button
            v-if="streamState.degraded || streamState.mode === 'closed'"
            type="button"
            class="btn btn-sm btn-outline"
            data-testid="reconnect-stream-btn"
            @click="emit('reconnectStream')"
          >
            重新连接实时流
          </button>
        </div>

        <div class="action-bar" data-testid="action-bar">
          <button v-if="showPauseButton" type="button" class="btn btn-outline" :disabled="!!busyAction" @click="emit('taskAction', 'pause')">
            {{ busyAction === 'pause' ? '暂停中…' : '暂停' }}
          </button>
          <button v-if="showResumeButton" type="button" class="btn btn-outline" :disabled="!!busyAction" @click="emit('taskAction', 'resume')">
            {{ busyAction === 'resume' ? '恢复中…' : '继续' }}
          </button>
          <button v-if="showCancelButton" type="button" class="btn btn-danger-outline" :disabled="!!busyAction" @click="emit('taskAction', 'cancel')">
            {{ busyAction === 'cancel' ? '取消中…' : '取消' }}
          </button>
          <button v-if="showRetryDeliveryButton" type="button" class="btn btn-primary" :disabled="!!busyAction" @click="emit('taskAction', 'retryDelivery')">
            {{ busyAction === 'retryDelivery' ? '重试中…' : '重试交付' }}
          </button>
          <button v-if="showCopyNewButton" type="button" class="btn btn-ghost" :disabled="!!busyAction" @click="emit('copyAsNew')">
            复制新任务
          </button>
          <span v-if="snapshot.displayStatus === 'CANCELING'" class="hint" data-testid="canceling-hint">取消指令已受理，等待安全边界，请勿重复提交。</span>
        </div>

        <div v-if="isReconcileOnly" class="inline-alert alert-warn" data-testid="reconcile-notice">
          当前任务需要人工核对（{{ snapshot.blockReason }}），不能盲目重发或一键继续。请展开右侧诊断区查看执行引用与证据。
        </div>
        <p v-if="actionError" class="inline-alert alert-error" data-testid="action-error">{{ actionError }}</p>

        <div v-if="pendingWrite" class="pending-write-box" data-testid="pending-write-box">
          <div>
            <strong>写请求受理结果待确认：</strong>{{ pendingWrite.label }}
            <div class="mono small">requestId: {{ pendingWrite.requestId }}</div>
            <div class="small muted">已保留原 requestId，不会盲目换新键重发。</div>
          </div>
          <div class="btn-row">
            <button type="button" class="btn btn-sm btn-primary" :disabled="queryingCommand" @click="emit('queryPendingWrite')">
              {{ queryingCommand ? '查询中…' : '查询受理状态' }}
            </button>
            <button v-if="pendingWrite.canRetry" type="button" class="btn btn-sm btn-outline" :disabled="!!busyAction" @click="emit('retryPendingWrite')">
              同键重试 (requestId 不变)
            </button>
            <button type="button" class="btn btn-sm btn-ghost" @click="emit('dismissPendingWrite')">关闭提示</button>
          </div>
        </div>
      </div>

      <section v-if="showThresholdForm" class="threshold-card" data-testid="threshold-form">
        <h3>等待你的确认</h3>
        <p class="threshold-question">绝对偏差超过多少计为异常？</p>
        <p class="hint">判定规则：abs(actual - expected) &gt; threshold，范围 {{ thresholdMin }}..{{ thresholdMax }} 整数。普通 WAITING 不会触发本表单。</p>
        <form class="threshold-form-row" novalidate @submit.prevent="submitThreshold">
          <input
            v-model="thresholdText"
            type="number"
            :min="thresholdMin"
            :max="thresholdMax"
            step="1"
            class="input threshold-input"
            placeholder="例如 2"
            aria-label="绝对偏差阈值"
          />
          <button type="submit" class="btn btn-primary" :disabled="!!busyAction || interactionIdOf(snapshot) === null">
            {{ busyAction === 'answer' ? '提交中…' : '确认阈值' }}
          </button>
        </form>
        <p v-if="thresholdError" class="inline-alert alert-error" data-testid="threshold-local-error">{{ thresholdError }}</p>
      </section>

      <section class="exec-block">
        <h3>已提交消息</h3>
        <div v-if="temporaryText" class="message-item temp-message" data-testid="temp-message">
          <div class="message-meta">实时输出增量（尚未提交）</div>
          <pre class="message-body">{{ temporaryText }}</pre>
        </div>
        <div v-for="(msg, idx) in displayMessages" :key="msg.logicalMessageId ? `${msg.logicalMessageId}` : (msg.eventId || idx)" class="message-item">
          <div class="message-meta">
            <span v-if="msg.logicalMessageId" class="mono">{{ msg.logicalMessageId }}</span>
            <span v-if="msg.messageVersion != null">v{{ msg.messageVersion }}</span>
            <span v-else>已提交</span>
          </div>
          <pre class="message-body">{{ messageText(msg) }}</pre>
        </div>
        <p v-if="!displayMessages.length && !temporaryText" class="empty-hint">暂无已提交消息。</p>
      </section>

      <section class="exec-block">
        <h3>工具进度</h3>
        <div v-if="mergedToolCards.length" class="tool-grid" data-testid="tool-cards">
          <div v-for="tool in mergedToolCards" :key="tool.key" class="tool-card" :data-tool-key="tool.key">
            <div class="tool-card-head">
              <strong class="mono">{{ tool.name }}</strong>
              <span class="mini-badge" :class="tool.state === 'SUCCESS' ? 'badge-success' : tool.state === 'ERROR' ? 'badge-danger' : 'badge-warn'">{{ tool.state }}</span>
            </div>
            <p class="tool-summary">{{ tool.summary }}</p>
            <div class="tool-meta mono">
              <span v-if="tool.toolCallId">call: {{ tool.toolCallId }}</span>
              <span v-if="tool.durationMs !== null"> · 耗时 {{ formatDuration(tool.durationMs) }}</span>
            </div>
          </div>
        </div>
        <p v-else class="empty-hint">尚未产生工具调用。</p>
      </section>

      <section class="exec-block supplement-section" data-testid="supplement-section">
        <h3>补充说明</h3>
        <p class="hint">仅追加说明，不可修改批次或已确认阈值。如需更换条件，请使用“复制新任务”。</p>
        <form @submit.prevent="submitSupplement">
          <textarea
            v-model="supplementText"
            class="input textarea"
            rows="2"
            :disabled="!canAppendInput"
            :placeholder="canAppendInput ? '输入对当前任务的补充说明…' : '当前状态不支持追加说明（仅运行中允许）'"
          ></textarea>
          <div class="btn-row supplement-actions">
            <button type="submit" class="btn btn-primary" :disabled="!canAppendInput || !!busyAction" data-testid="append-input-btn">
              {{ busyAction === 'appendInput' ? '提交中…' : '提交补充说明' }}
            </button>
          </div>
        </form>
        <p v-if="supplementError" class="inline-alert alert-error">{{ supplementError }}</p>

        <div v-if="supplements.length" class="supplement-history" data-testid="supplement-history">
          <div v-for="item in supplements" :key="item.requestId" class="supplement-row" :data-supplement-state="item.state">
            <div class="supplement-row-top">
              <span class="mini-badge" :class="supplementBadgeClass(item.state)">{{ supplementStateLabel(item.state) }}</span>
              <span class="small muted">{{ formatTime(item.updatedAt || item.createdAt) }}</span>
            </div>
            <p class="supplement-text">{{ item.text }}</p>
            <p v-if="item.reason" class="small muted">原因：{{ item.reason }}</p>
          </div>
        </div>
      </section>
    </template>
  </section>
</template>
