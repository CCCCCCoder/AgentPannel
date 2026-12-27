<script lang="ts" setup>
import { computed, ref } from 'vue';
import type { ArtifactItem, TaskSnapshot, ToolActivity } from '../types/api';
import { formatDuration, formatTime } from '../utils/view';
import { thresholdSourceLabel, type ParsedReportSummary } from '../utils/reportSummary';

const props = defineProps<{
  snapshot: TaskSnapshot | null;
  reportSummary?: ParsedReportSummary | null;
  reportPreview?: string | null;
  reportFilename?: string | null;
  reportLoading?: boolean;
  reportError?: string | null;
  downloading?: boolean;
  busyAction?: string | null;
  tools?: ToolActivity[];
  initialDiagnosticsOpen?: boolean;
}>();

const emit = defineEmits<{
  downloadReport: [artifact: ArtifactItem];
  loadReportPreview: [artifact: ArtifactItem];
  retryDelivery: [];
}>();

const diagnosticsOpen = ref(props.initialDiagnosticsOpen ?? false);
const previewOpen = ref(false);

const latestArtifact = computed<ArtifactItem | null>(() => {
  const list = props.snapshot?.artifacts ?? [];
  if (!list.length) {
    return null;
  }
  const published = list.filter(item => item.state === 'PUBLISHED' || item.state === 'REGISTERED');
  const pool = published.length ? published : list;
  return [...pool].sort((a, b) => (b.createdAt ?? 0) - (a.createdAt ?? 0))[0];
});

const confirmedThresholdSource = computed(() => {
  if (!props.reportSummary?.thresholdSource) {
    return props.snapshot?.confirmedThreshold != null ? '服务端已确认（来源见报告元信息）' : '尚未确认';
  }
  return thresholdSourceLabel(props.reportSummary.thresholdSource);
});

const usageText = computed(() => {
  const usage = props.snapshot?.usageSummary;
  if (!usage) {
    return { input: '未知', output: '未知', note: '无 Usage 记录' };
  }
  const fmt = (value: number | null, status: string) =>
    status === 'UNKNOWN' || value === null ? '未知' : status === 'PARTIAL' ? `${value}（部分已知）` : String(value);
  return {
    input: fmt(usage.totalInputTokens, usage.usageStatus),
    output: fmt(usage.totalOutputTokens, usage.usageStatus),
    note: `${usage.usageStatus} · 已知调用 ${usage.knownCallCount} 次 / 未知调用 ${usage.unknownCallCount} 次`
  };
});

const safeTools = computed(() =>
  (props.tools ?? []).map(item => ({
    name: item.name,
    state: item.state,
    durationMs: item.durationMs,
    toolCallId: item.toolCallId,
    summary: sanitizeDisplayText(item.summary)
  }))
);

function sanitizeDisplayText(text: string): string {
  return text
    .replace(/csrfToken[^\n]{0,120}/gi, '[REDACTED]')
    .replace(/AP_P1_SID[^\s;]{0,120}/gi, '[REDACTED]')
    .replace(/session-events\.[A-Za-z0-9._~+/=-]+/g, '[REDACTED]');
}

function togglePreview(artifact: ArtifactItem): void {
  const next = !previewOpen.value;
  previewOpen.value = next;
  if (next) {
    emit('loadReportPreview', artifact);
  }
}
</script>

<template>
  <aside class="pane diagnostics-pane" data-testid="diagnostics-pane">
    <div v-if="!snapshot" class="empty-state">
      <h2>结果与诊断</h2>
      <p>选择任务后展示核对口径、异常证据与报告交付状态。</p>
    </div>

    <template v-else>
      <section class="result-section" data-testid="result-section">
        <div class="pane-header">
          <h2>核对结果</h2>
          <span class="status-badge" :class="`status-${snapshot.displayStatus.toLowerCase()}`">{{ snapshot.displayLabel }}</span>
        </div>

        <div v-if="snapshot.planSynchronized === false" class="inline-alert alert-warn plan-sync-warning" data-testid="plan-sync-warning">
          {{ snapshot.planSyncWarning || '任务已完成，计划状态未同步' }}
        </div>

        <div class="spec-card">
          <div class="spec-row"><span>批次版本</span><strong>{{ snapshot.batchId }} / {{ snapshot.dataVersion }}</strong></div>
          <div class="spec-row"><span>判定规则</span><code class="rule-code">abs(actual - expected) &gt; threshold</code></div>
          <div class="spec-row">
            <span>已确认阈值</span>
            <strong data-testid="confirmed-threshold">
              {{ snapshot.confirmedThreshold !== null ? snapshot.confirmedThreshold : (reportSummary?.threshold ?? '待确认') }}
            </strong>
          </div>
          <div class="spec-row"><span>阈值来源</span><span>{{ confirmedThresholdSource }}</span></div>
        </div>

        <div class="stats-grid">
          <div class="stat-box">
            <div class="stat-value">{{ reportSummary?.scannedCount ?? '—' }}</div>
            <div class="stat-label">扫描总数</div>
          </div>
          <div class="stat-box" :class="{ highlight: (reportSummary?.anomalyCount ?? 0) > 0 }">
            <div class="stat-value">{{ reportSummary?.anomalyCount ?? '—' }}</div>
            <div class="stat-label">异常总数</div>
          </div>
        </div>
        <p v-if="reportSummary?.scannedCount == null" class="hint">
          扫描总数与异常总数以服务端最终报告为准；报告生成后可自动加载明细。工具证据区不展示占位列值。
        </p>

        <section class="anomaly-section" data-testid="anomaly-evidence-section">
          <div class="section-title-row">
            <h3>异常证据明细</h3>
            <button
              v-if="latestArtifact && reportSummary === null"
              type="button"
              class="btn btn-sm btn-outline"
              :disabled="reportLoading"
              @click="emit('loadReportPreview', latestArtifact)"
            >
              {{ reportLoading ? '加载中…' : '加载报告证据' }}
            </button>
          </div>
          <div v-if="reportSummary && reportSummary.anomalies.length" class="table-wrap">
            <table class="evidence-table">
              <thead>
                <tr>
                  <th>记录 ID</th>
                  <th>计划</th>
                  <th>实际</th>
                  <th>偏差</th>
                  <th>方向 / 证据引用</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="row in reportSummary.anomalies" :key="row.recordId">
                  <td class="mono"><strong>{{ row.recordId }}</strong></td>
                  <td>{{ row.expected }}</td>
                  <td>{{ row.actual }}</td>
                  <td>{{ row.difference }}</td>
                  <td>
                    <div>{{ row.direction }}</div>
                    <div class="tiny muted" :title="row.evidenceRef">{{ row.evidenceRef }}</div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
          <p v-else-if="reportSummary" class="empty-hint">报告中无异常记录（扫描 {{ reportSummary.scannedCount }} 条，异常 0 条）。</p>
          <p v-else class="empty-hint">异常证据明细来自服务端交付报告与工具证据，尚未加载报告正文。</p>
          <p v-if="reportError" class="inline-alert alert-error">{{ reportError }}</p>
        </section>

        <section class="artifact-section" data-testid="artifact-section">
          <h3>报告交付</h3>
          <div v-if="snapshot.displayStatus === 'DELIVERY_ERROR'" class="inline-alert alert-error" data-testid="delivery-error-box">
            <strong>报告交付异常</strong>（deliveryState: {{ snapshot.deliveryState }}，blockReason: {{ snapshot.blockReason }}）。
            已核验工具证据不丢失，可在确认原因后使用受控重试交付。
          </div>

          <div v-if="latestArtifact" class="artifact-card">
            <div class="artifact-title">
              <strong>{{ reportFilename || `${snapshot.batchId}-${latestArtifact.artifactId}.md` }}</strong>
              <span class="mini-badge badge-success">{{ latestArtifact.state }}</span>
            </div>
            <div class="small muted">文件大小：{{ latestArtifact.size }} 字节 · 类型：{{ latestArtifact.kind }}</div>
            <div class="sha-line mono" :title="latestArtifact.digest">SHA-256: {{ latestArtifact.digest }}</div>
            <div class="btn-row artifact-actions">
              <button
                type="button"
                class="btn btn-primary"
                :disabled="downloading"
                :data-download-url="`/api/tasks/${encodeURIComponent(snapshot.taskId)}/artifacts/${encodeURIComponent(latestArtifact.artifactId)}`"
                @click="emit('downloadReport', latestArtifact)"
              >
                {{ downloading ? '下载中…' : '下载 Markdown 报告' }}
              </button>
              <button type="button" class="btn btn-outline" @click="togglePreview(latestArtifact)">
                {{ previewOpen ? '收起报告预览' : '预览报告内容' }}
              </button>
            </div>
            <pre v-if="previewOpen && reportPreview" class="report-preview">{{ reportPreview }}</pre>
            <p v-else-if="previewOpen && reportLoading" class="hint">正在拉取报告预览…</p>
          </div>
          <p v-else class="empty-hint">报告尚未发布。Turn 成功且工具证据齐全后，服务端会生成唯一可核验报告。</p>

          <div v-if="snapshot.displayStatus === 'DELIVERY_ERROR' || snapshot.allowedActions.includes('retryDelivery')" class="btn-row retry-delivery-row">
            <button
              type="button"
              class="btn btn-danger-outline"
              :disabled="!!busyAction"
              data-testid="retry-delivery-btn"
              @click="emit('retryDelivery')"
            >
              {{ busyAction === 'retryDelivery' ? '重试中…' : '重试交付（不重复执行模型与工具）' }}
            </button>
          </div>
        </section>
      </section>

      <section class="diagnostic-collapse" data-testid="diagnostics-collapse">
        <button
          type="button"
          class="collapse-toggle"
          :aria-expanded="diagnosticsOpen"
          data-testid="diagnostics-toggle"
          @click="diagnosticsOpen = !diagnosticsOpen"
        >
          <span>{{ diagnosticsOpen ? '▾' : '▸' }} 执行与诊断明细</span>
          <span class="small muted">{{ diagnosticsOpen ? '收起' : '展开' }}</span>
        </button>

        <div v-if="diagnosticsOpen" class="collapse-body" data-testid="diagnostics-body">
          <dl class="diag-grid">
            <dt>taskId</dt><dd class="mono">{{ snapshot.taskId }}</dd>
            <dt>turnId</dt><dd class="mono">{{ snapshot.turnId || '—' }}</dd>
            <dt>revision</dt><dd class="mono">{{ snapshot.revision }}</dd>
            <dt>inputRevision</dt><dd class="mono">{{ snapshot.inputRevision || '—' }}</dd>
            <dt>definitionVersion</dt><dd class="mono">{{ snapshot.definitionVersion }}</dd>
            <dt>executionState</dt><dd class="mono">{{ snapshot.executionState }}</dd>
            <dt>blockReason</dt><dd class="mono">{{ snapshot.blockReason }}</dd>
            <dt>deliveryState</dt><dd class="mono">{{ snapshot.deliveryState }}</dd>
            <dt>已知输入 Token</dt><dd>{{ usageText.input }}</dd>
            <dt>已知输出 Token</dt><dd>{{ usageText.output }}</dd>
            <dt>Usage 状态</dt><dd class="mono">{{ usageText.note }}</dd>
            <dt>错误 / 阻塞标识</dt><dd class="mono">{{ snapshot.blockReason !== 'NONE' ? snapshot.blockReason : (snapshot.deliveryState === 'DELIVERY_FAILED' ? 'DELIVERY_FAILED' : '无') }}</dd>
          </dl>

          <h4>工具调用耗时与引用</h4>
          <div v-if="safeTools.length || snapshot.toolEvidences.length" class="diag-tool-list">
            <div v-for="item in safeTools" :key="`${item.name}-${item.toolCallId}`" class="diag-tool-row">
              <span class="mono">{{ item.name }} [{{ item.state }}]</span>
              <span>{{ formatDuration(item.durationMs) }}</span>
              <div class="tiny muted">callId: {{ item.toolCallId || '—' }} · {{ item.summary }}</div>
            </div>
            <div v-for="ev in snapshot.toolEvidences" :key="`ev-${ev.toolCallId}`" class="diag-tool-row">
              <span class="mono">{{ ev.name || 'check_batch' }} 证据<span v-if="ev.batchVersion"> · 批次 {{ ev.batchVersion }}</span><span v-if="ev.threshold != null"> · 阈值 {{ ev.threshold }}</span></span>
              <span class="tiny muted"><span v-if="ev.scannedCount != null">扫描 {{ ev.scannedCount }} · 异常 {{ ev.anomalyCount ?? 0 }} · </span>inputRevision: {{ ev.inputRevision }} · 证据引用 {{ ev.toolCallId }} · {{ formatTime(ev.createdAt) }}</span>
            </div>
          </div>
          <p v-else class="empty-hint">暂无工具调用明细。</p>
          <p class="hint">诊断区仅展示脱敏后的公开状态与标识；私有推理文本、完整请求体及会话令牌不在页面展示。</p>
        </div>
      </section>
    </template>
  </aside>
</template>
