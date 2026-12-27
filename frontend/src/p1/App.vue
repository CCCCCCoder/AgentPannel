<script lang="ts" setup>
import { computed, onBeforeUnmount, onMounted, ref, shallowRef } from 'vue';
import { ApiClientError, formatApiError, P1ApiClient, defaultApiClient, createRequestId, type PendingWriteContext } from './api/client';
import { TaskEventStream, type TaskStreamViewState } from './sse/taskStream';
import type { StreamConnectionState, TaskSnapshot } from './types/api';
import TaskListPane, { type CreateTaskDraft } from './components/TaskListPane.vue';
import ExecutionPane, { type PendingWriteInfo } from './components/ExecutionPane.vue';
import DiagnosticsPane from './components/DiagnosticsPane.vue';
import { parseReportSummary, type ParsedReportSummary } from './utils/reportSummary';
import { getSessionInfo } from './state/session';

const props = defineProps<{
  apiClient?: P1ApiClient;
  initialTaskId?: string | null;
}>();

const client = props.apiClient ?? defaultApiClient;

const tasks = ref<TaskSnapshot[]>([]);
const taskGoals = ref<Record<string, string>>({});
const selectedTaskId = ref<string | null>(props.initialTaskId ?? readTaskIdFromLocation());
const snapshot = shallowRef<TaskSnapshot | null>(null);
const streamView = shallowRef<TaskStreamViewState | null>(null);
const loadingList = ref(false);
const creating = ref(false);
const listError = ref<string | null>(null);
const createError = ref<string | null>(null);
const actionError = ref<string | null>(null);
const busyAction = ref<string | null>(null);
const bootstrapping = ref(true);
const bootstrapError = ref<string | null>(null);
const modelMode = ref<string | null>(null);
const draftSeed = ref<CreateTaskDraft | null>(null);
const pendingWriteContext = ref<PendingWriteContext | null>(null);
const pendingWriteInfo = ref<PendingWriteInfo | null>(null);
const queryingCommand = ref(false);
const reportSummary = ref<ParsedReportSummary | null>(null);
const reportPreview = ref<string | null>(null);
const reportFilename = ref<string | null>(null);
const reportLoading = ref(false);
const reportError = ref<string | null>(null);
const downloading = ref(false);
const supplementResetNonce = ref(0);
const notice = ref<string | null>(null);

let stream: TaskEventStream | null = null;
let lastLoadedReportId: string | null = null;
let listPollHandle: number | null = null;

const activeSnapshot = computed(() => snapshot.value);
const activeGoal = computed(() => {
  const snap = activeSnapshot.value;
  return snap ? taskGoals.value[snap.taskId] ?? null : null;
});

function readTaskIdFromLocation(): string | null {
  if (typeof window === 'undefined') {
    return null;
  }
  try {
    return new URL(window.location.href).searchParams.get('taskId');
  } catch {
    return null;
  }
}

function syncTaskIdToUrl(taskId: string | null): void {
  if (typeof window === 'undefined' || !window.history?.replaceState) {
    return;
  }
  try {
    const url = new URL(window.location.href);
    if (taskId) {
      url.searchParams.set('taskId', taskId);
    } else {
      url.searchParams.delete('taskId');
    }
    window.history.replaceState({}, '', url.toString());
  } catch {
    // Ignore history API failures (e.g. sandboxed iframe).
  }
}

async function refreshList(): Promise<void> {
  loadingList.value = true;
  listError.value = null;
  try {
    const result = await client.listTasks(50);
    tasks.value = result.items;
  } catch (error) {
    listError.value = formatApiError(error);
  } finally {
    loadingList.value = false;
  }
}

async function selectTask(taskId: string | null): Promise<void> {
  selectedTaskId.value = taskId;
  syncTaskIdToUrl(taskId);
  snapshot.value = null;
  streamView.value = null;
  reportSummary.value = null;
  reportPreview.value = null;
  reportFilename.value = null;
  reportError.value = null;
  lastLoadedReportId = null;
  actionError.value = null;
  notice.value = null;
  clearPendingWrite();
  stream?.stop();
  stream = null;
  if (!taskId) {
    return;
  }
  stream = new TaskEventStream({
    fetchSnapshot: id => client.getTask(id),
    ensureSession: () => client.ensureSession(),
    onSnapshot: snap => {
      if (selectedTaskId.value === snap.taskId) {
        snapshot.value = snap;
        mergeTaskIntoList(snap);
        maybeLoadReport(snap);
      }
    },
    onState: view => {
      if (view.taskId === selectedTaskId.value) {
        streamView.value = view;
        if (view.snapshot) {
          snapshot.value = view.snapshot;
        }
      }
    }
  });
  try {
    await stream.start(taskId);
  } catch (error) {
    actionError.value = formatApiError(error);
  }
}

function mergeTaskIntoList(snap: TaskSnapshot): void {
  const idx = tasks.value.findIndex(item => item.taskId === snap.taskId);
  if (idx >= 0) {
    const next = [...tasks.value];
    next[idx] = snap;
    tasks.value = next;
  } else {
    tasks.value = [snap, ...tasks.value];
  }
}

function handleSnapshotRefresh(snap: TaskSnapshot): void {
  snapshot.value = snap;
  mergeTaskIntoList(snap);
  maybeLoadReport(snap);
}

async function refreshActiveSnapshot(): Promise<TaskSnapshot | null> {
  if (!selectedTaskId.value) {
    return null;
  }
  const snap = await client.getTask(selectedTaskId.value);
  handleSnapshotRefresh(snap);
  await stream?.refreshNow().catch(() => undefined);
  return snap;
}

function clearPendingWrite(): void {
  pendingWriteContext.value = null;
  pendingWriteInfo.value = null;
}

function recordPendingWrite(ctx: PendingWriteContext, error: unknown): void {
  const apiErr = error instanceof ApiClientError ? error : null;
  pendingWriteContext.value = ctx;
  pendingWriteInfo.value = {
    requestId: ctx.requestId,
    label: ctx.label,
    commandQueryUrl: apiErr?.commandQueryUrl ?? `/api/commands/${encodeURIComponent(ctx.requestId)}`,
    canRetry: true
  };
}

async function handleWriteFailure(error: unknown, ctx: PendingWriteContext): Promise<void> {
  if (error instanceof ApiClientError) {
    if (error.status === 422) {
      actionError.value = formatApiError(error);
      return;
    }
    if (error.status === 409 || error.code === 'REVISION_CONFLICT') {
      actionError.value = formatApiError(error);
      notice.value = `已按服务端提示同步最新快照${error.snapshotUrl ? `（${error.snapshotUrl}）` : ''}，请核对后再操作。`;
      try {
        await refreshActiveSnapshot();
      } catch {
        await refreshList();
      }
      return;
    }
    if (error.status === 503 || error.uncertain || error.status === 403 || error.retriable) {
      recordPendingWrite(ctx, error);
      actionError.value = formatApiError(error);
      return;
    }
    actionError.value = formatApiError(error);
    return;
  }
  recordPendingWrite(ctx, error);
  actionError.value = formatApiError(error);
}

async function createTask(payload: { batchId: string; goal: string; threshold: number | null }): Promise<void> {
  creating.value = true;
  createError.value = null;
  actionError.value = null;
  const requestId = createRequestId();
  const body: Record<string, unknown> = { requestId, batchId: payload.batchId, goal: payload.goal };
  if (payload.threshold !== null) {
    body.threshold = payload.threshold;
  }
  const ctx: PendingWriteContext = { requestId, method: 'POST', path: '/api/tasks', body, label: `新建核对任务（${requestId}）` };
  try {
    const result = await client.createTask(payload, requestId);
    taskGoals.value = { ...taskGoals.value, [result.taskId]: payload.goal };
    clearPendingWrite();
    await refreshList();
    if (result.taskId) {
      await selectTask(result.taskId);
    }
  } catch (error) {
    if (error instanceof ApiClientError && (error.status === 503 || error.uncertain || error.status === 403)) {
      createError.value = formatApiError(error);
      recordPendingWrite(ctx, error);
    } else {
      createError.value = formatApiError(error);
    }
  } finally {
    creating.value = false;
  }
}

async function submitThreshold(payload: { threshold: number }): Promise<void> {
  const snap = activeSnapshot.value;
  const iid = snap?.pendingInteraction?.id;
  if (!snap || !iid || !snap.turnId) {
    actionError.value = '当前没有可回答的交互';
    return;
  }
  busyAction.value = 'answer';
  actionError.value = null;
  const requestId = createRequestId();
  const ctx: PendingWriteContext = {
    requestId,
    method: 'POST',
    path: `/api/tasks/${encodeURIComponent(snap.taskId)}/interactions/${encodeURIComponent(iid)}/answers`,
    body: {
      requestId,
      observedRevision: snap.revision,
      turnId: snap.turnId,
      answer: { threshold: payload.threshold }
    },
    label: `确认阈值 ${payload.threshold}（${requestId}）`
  };
  try {
    await client.answerInteraction(snap.taskId, iid, {
      threshold: payload.threshold,
      observedRevision: snap.revision,
      turnId: snap.turnId
    }, requestId);
    clearPendingWrite();
    notice.value = `阈值 ${payload.threshold} 已提交，等待任务继续执行。`;
    await refreshActiveSnapshot();
  } catch (error) {
    await handleWriteFailure(error, ctx);
  } finally {
    busyAction.value = null;
  }
}

async function appendInput(payload: { text: string }): Promise<void> {
  const snap = activeSnapshot.value;
  if (!snap) {
    return;
  }
  busyAction.value = 'appendInput';
  actionError.value = null;
  const requestId = createRequestId();
  const ctx: PendingWriteContext = {
    requestId,
    method: 'POST',
    path: `/api/tasks/${encodeURIComponent(snap.taskId)}/inputs`,
    body: { requestId, observedRevision: snap.revision, text: payload.text },
    label: `补充说明（${requestId}）`
  };
  try {
    await client.appendInput(snap.taskId, { text: payload.text, observedRevision: snap.revision }, requestId);
    supplementResetNonce.value++;
    clearPendingWrite();
    notice.value = '补充说明已提交（实际应用状态以服务端补充记录为准）。';
    await refreshActiveSnapshot();
  } catch (error) {
    await handleWriteFailure(error, ctx);
  } finally {
    busyAction.value = null;
  }
}

async function sendTaskAction(action: 'pause' | 'resume' | 'cancel' | 'retryDelivery'): Promise<void> {
  const snap = activeSnapshot.value;
  if (!snap || busyAction.value) {
    return;
  }
  busyAction.value = action;
  actionError.value = null;
  const requestId = createRequestId();
  const ctx: PendingWriteContext = {
    requestId,
    method: 'POST',
    path: `/api/tasks/${encodeURIComponent(snap.taskId)}/actions`,
    body: { requestId, action, observedRevision: snap.revision },
    label: `操作 ${action}（${requestId}）`
  };
  try {
    await client.sendAction(snap.taskId, action, snap.revision, requestId);
    clearPendingWrite();
    await refreshActiveSnapshot();
  } catch (error) {
    await handleWriteFailure(error, ctx);
  } finally {
    busyAction.value = null;
  }
}

async function queryPendingWrite(): Promise<void> {
  const ctx = pendingWriteContext.value;
  if (!ctx) {
    return;
  }
  queryingCommand.value = true;
  actionError.value = null;
  try {
    const cmd = await client.getCommand(ctx.requestId);
    clearPendingWrite();
    notice.value = `已查询到原请求受理记录：commandState=${cmd.commandState || cmd.state || cmd.status}，taskId=${cmd.taskId}`;
    await refreshList();
    if (cmd.taskId) {
      await selectTask(cmd.taskId);
    }
  } catch (error) {
    if (error instanceof ApiClientError && error.status === 404) {
      actionError.value = `按原 requestId=${ctx.requestId} 未查询到已受理记录；可在确认参数不变后点击“同键重试”。`;
    } else {
      actionError.value = formatApiError(error);
    }
  } finally {
    queryingCommand.value = false;
  }
}

async function retryPendingWrite(): Promise<void> {
  const ctx = pendingWriteContext.value;
  if (!ctx) {
    return;
  }
  actionError.value = null;
  try {
    await client.retryWrite(ctx);
    clearPendingWrite();
    await refreshList();
    if (selectedTaskId.value) {
      await refreshActiveSnapshot();
    }
  } catch (error) {
    await handleWriteFailure(error, ctx);
  }
}

function copyAsNew(): void {
  const snap = activeSnapshot.value;
  if (!snap) {
    return;
  }
  draftSeed.value = {
    batchId: snap.batchId,
    goal: `核对 ${snap.batchId}，生成异常清单`,
    thresholdText: snap.confirmedThreshold !== null ? String(snap.confirmedThreshold) : ''
  };
  notice.value = '已将批次与已确认阈值预填到左侧“新建核对任务”表单，可修改后作为新任务提交。';
}

function maybeLoadReport(snap: TaskSnapshot): void {
  const artifacts = snap.artifacts ?? [];
  if (!artifacts.length) {
    return;
  }
  const latest = [...artifacts].sort((a, b) => (b.createdAt ?? 0) - (a.createdAt ?? 0))[0];
  if (latest.artifactId === lastLoadedReportId) {
    return;
  }
  void loadReportPreview(latest);
}

async function loadReportPreview(artifact: TaskSnapshot['artifacts'][number]): Promise<void> {
  const snap = activeSnapshot.value;
  if (!snap) {
    return;
  }
  reportLoading.value = true;
  reportError.value = null;
  try {
    const result = await client.fetchArtifact(snap.taskId, artifact.artifactId);
    reportPreview.value = result.text;
    reportFilename.value = result.filename;
    reportSummary.value = parseReportSummary(result.text);
    lastLoadedReportId = artifact.artifactId;
  } catch (error) {
    reportError.value = `读取报告失败：${formatApiError(error)}`;
  } finally {
    reportLoading.value = false;
  }
}

async function downloadReport(artifact: TaskSnapshot['artifacts'][number]): Promise<void> {
  const snap = activeSnapshot.value;
  if (!snap) {
    return;
  }
  downloading.value = true;
  reportError.value = null;
  try {
    const result = await client.fetchArtifact(snap.taskId, artifact.artifactId);
    if (typeof window !== 'undefined' && typeof Blob !== 'undefined' && window.URL?.createObjectURL) {
      const blob = new Blob([result.text], { type: 'text/markdown;charset=utf-8' });
      const objectUrl = window.URL.createObjectURL(blob);
      const anchor = window.document.createElement('a');
      anchor.href = objectUrl;
      anchor.download = result.filename || `${snap.batchId}-report-${artifact.artifactId}.md`;
      window.document.body.appendChild(anchor);
      anchor.click();
      anchor.remove();
      window.setTimeout(() => window.URL.revokeObjectURL(objectUrl), 1000);
    }
  } catch (error) {
    reportError.value = `下载失败：${formatApiError(error)}`;
  } finally {
    downloading.value = false;
  }
}

async function bootstrapWorkspace(): Promise<void> {
  bootstrapping.value = true;
  bootstrapError.value = null;
  try {
    const boot = await client.bootstrap();
    modelMode.value = boot.capabilities?.modelMode ?? null;
    await refreshList();
    if (selectedTaskId.value) {
      await selectTask(selectedTaskId.value);
    }
  } catch (error) {
    bootstrapError.value = formatApiError(error);
  } finally {
    bootstrapping.value = false;
  }
}

const streamConnection = computed<StreamConnectionState>(() =>
  streamView.value?.connection ?? { mode: selectedTaskId.value ? 'connecting' : 'idle', degraded: false, consecutiveErrors: 0, label: selectedTaskId.value ? '正在连接实时流…' : '未连接' }
);

onMounted(() => {
  void bootstrapWorkspace();
  if (typeof window !== 'undefined') {
    listPollHandle = window.setInterval(() => {
      void refreshList();
    }, 8000);
  }
});

onBeforeUnmount(() => {
  stream?.stop();
  if (listPollHandle !== null) {
    window.clearInterval(listPollHandle);
    listPollHandle = null;
  }
});

function reconnectStream(): void {
  void stream?.reconnect();
}
</script>

<template>
  <div class="p1-shell" data-testid="p1-shell">
    <header class="topbar">
      <div class="brand">
        <span class="brand-mark">AP</span>
        <div>
          <h1>AgentPannel P1 核对工作台</h1>
          <p>单任务独立 Session · Durable 持久执行 · 工具证据核验交付</p>
        </div>
      </div>
      <div class="topbar-meta">
        <span v-if="modelMode" class="meta-pill">模型模式：{{ modelMode }}</span>
        <span class="meta-pill">会话：{{ getSessionInfo().ownerId || '建立中' }}</span>
      </div>
    </header>

    <div v-if="bootstrapError" class="global-banner banner-error" data-testid="bootstrap-error">
      初始化失败：{{ bootstrapError }}
      <button type="button" class="btn btn-sm btn-outline" @click="bootstrapWorkspace">重试初始化</button>
    </div>
    <div v-else-if="bootstrapping" class="global-banner banner-info">正在建立本机内存会话并加载任务…</div>
    <div v-if="notice" class="global-banner banner-info notice-banner" data-testid="global-notice">
      <span>{{ notice }}</span>
      <button type="button" class="btn btn-sm btn-ghost" @click="notice = null">关闭</button>
    </div>

    <main class="workspace-grid">
      <TaskListPane
        :tasks="tasks"
        :selected-task-id="selectedTaskId"
        :loading="loadingList"
        :creating="creating"
        :error="listError"
        :create-error="createError"
        :draft-seed="draftSeed"
        @select="id => selectTask(id)"
        @refresh="refreshList"
        @create="createTask"
      />
      <ExecutionPane
        :snapshot="activeSnapshot"
        :messages="streamView?.messages"
        :tools="streamView?.tools"
        :temporary-text="streamView?.temporaryText"
        :connection="streamConnection"
        :busy-action="busyAction"
        :action-error="actionError"
        :pending-write="pendingWriteInfo"
        :querying-command="queryingCommand"
        :supplement-reset-nonce="supplementResetNonce"
        :goal="activeGoal"
        @submit-threshold="submitThreshold"
        @append-input="appendInput"
        @task-action="sendTaskAction"
        @copy-as-new="copyAsNew"
        @reconnect-stream="reconnectStream"
        @query-pending-write="queryPendingWrite"
        @retry-pending-write="retryPendingWrite"
        @dismiss-pending-write="clearPendingWrite"
      />
      <DiagnosticsPane
        :snapshot="activeSnapshot"
        :report-summary="reportSummary"
        :report-preview="reportPreview"
        :report-filename="reportFilename"
        :report-loading="reportLoading"
        :report-error="reportError"
        :downloading="downloading"
        :busy-action="busyAction"
        :tools="streamView?.tools"
        @download-report="downloadReport"
        @load-report-preview="loadReportPreview"
        @retry-delivery="() => sendTaskAction('retryDelivery')"
      />
    </main>
  </div>
</template>
