import type {
  ClientStreamEvent,
  CommittedMessage,
  StreamConnectionState,
  StreamEventPayload,
  TaskSnapshot,
  ToolActivity
} from '../types/api';

export const PROJECTED_EVENT_TYPES = [
  'task.created',
  'command.updated',
  'interaction.pending',
  'interaction.confirmed',
  'message.committed',
  'tool.updated',
  'delivery.updated',
  'artifact.published',
  'artifact.retried',
  'task.state_changed'
] as const;

export const DELTA_EVENT_TYPES = ['message.delta', 'message.delta_partial', 'text.delta', 'run.text_delta'] as const;

export interface EventSourceLike {
  onopen: ((event: unknown) => void) | null;
  onerror: ((event: unknown) => void) | null;
  readyState: number;
  addEventListener(type: string, listener: (event: MessageEvent) => void): void;
  removeEventListener(type: string, listener: (event: MessageEvent) => void): void;
  close(): void;
}

export interface TaskStreamDeps {
  fetchSnapshot: (taskId: string) => Promise<TaskSnapshot>;
  ensureSession?: () => Promise<void>;
  eventSourceFactory?: (url: string) => EventSourceLike;
  setTimer?: (callback: () => void, ms: number) => ReturnType<typeof setTimeout>;
  clearTimer?: (handle: ReturnType<typeof setTimeout>) => void;
  maxConsecutiveErrors?: number;
  pollIntervalMs?: number;
  refreshDebounceMs?: number;
  onSnapshot?: (snapshot: TaskSnapshot) => void;
  onState?: (state: TaskStreamViewState) => void;
}

export interface TaskStreamViewState {
  taskId: string | null;
  snapshot: TaskSnapshot | null;
  messages: CommittedMessage[];
  tools: ToolActivity[];
  temporaryText: string;
  connection: StreamConnectionState;
}

interface TimerAdapter {
  set: (cb: () => void, ms: number) => ReturnType<typeof setTimeout>;
  clear: (handle: ReturnType<typeof setTimeout>) => void;
}

export class TaskEventStream {
  private readonly deps: TaskStreamDeps;
  private readonly timers: TimerAdapter;
  private readonly maxConsecutiveErrors: number;
  private readonly pollIntervalMs: number;
  private readonly refreshDebounceMs: number;
  private readonly listenersBound = new Map<string, (event: MessageEvent) => void>();

  private source: EventSourceLike | null = null;
  private pollHandle: ReturnType<typeof setTimeout> | null = null;
  private refreshHandle: ReturnType<typeof setTimeout> | null = null;
  private stopped = true;
  private generation = 0;
  private taskId: string | null = null;
  private snapshot: TaskSnapshot | null = null;
  private messages: CommittedMessage[] = [];
  private tools: ToolActivity[] = [];
  private temporaryText = '';
  private seenEventIds = new Set<string>();
  private seenOrder: string[] = [];
  private refreshInFlight = false;
  private resyncInFlight = false;

  private connection: StreamConnectionState = {
    mode: 'idle',
    degraded: false,
    consecutiveErrors: 0,
    label: '未连接'
  };

  constructor(deps: TaskStreamDeps) {
    this.deps = deps;
    this.timers = {
      set: deps.setTimer ?? ((cb, ms) => setTimeout(cb, ms)),
      clear: deps.clearTimer ?? (handle => clearTimeout(handle))
    };
    this.maxConsecutiveErrors = deps.maxConsecutiveErrors ?? 3;
    this.pollIntervalMs = deps.pollIntervalMs ?? 2500;
    this.refreshDebounceMs = deps.refreshDebounceMs ?? 350;
  }

  getViewState(): TaskStreamViewState {
    return {
      taskId: this.taskId,
      snapshot: this.snapshot,
      messages: [...this.messages],
      tools: [...this.tools],
      temporaryText: this.temporaryText,
      connection: { ...this.connection }
    };
  }

  async start(taskId: string): Promise<TaskSnapshot> {
    this.teardownStreams();
    const gen = ++this.generation;
    this.taskId = taskId;
    this.stopped = false;
    this.snapshot = null;
    this.messages = [];
    this.tools = [];
    this.temporaryText = '';
    this.seenEventIds = new Set();
    this.seenOrder = [];
    this.setConnection({ mode: 'connecting', degraded: false, consecutiveErrors: 0, label: '正在读取快照并连接实时流…' });

    if (this.deps.ensureSession) {
      await this.deps.ensureSession();
    }
    const initial = await this.deps.fetchSnapshot(taskId);
    if (this.stopped || gen !== this.generation) {
      return initial;
    }
    this.applySnapshot(initial);
    this.openSource(this.cursorOf(initial));
    return initial;
  }

  async reconnect(): Promise<void> {
    if (!this.taskId) {
      return;
    }
    const taskId = this.taskId;
    this.teardownStreams();
    const gen = ++this.generation;
    this.stopped = false;
    this.setConnection({ mode: 'connecting', degraded: false, consecutiveErrors: 0, label: '正在重新获取快照并连接实时流…' });
    try {
      if (this.deps.ensureSession) {
        await this.deps.ensureSession();
      }
      const snap = await this.deps.fetchSnapshot(taskId);
      if (this.stopped || gen !== this.generation) {
        return;
      }
      this.applySnapshot(snap);
      this.seenEventIds = new Set();
      this.seenOrder = [];
      this.openSource(this.cursorOf(snap));
    } catch (error) {
      if (this.stopped || gen !== this.generation) {
        return;
      }
      this.enterDegradedMode(`实时流重连准备失败：${(error as Error)?.message || '快照读取失败'}`);
    }
  }

  async refreshNow(): Promise<void> {
    if (!this.taskId || this.stopped || this.refreshInFlight) {
      return;
    }
    this.refreshInFlight = true;
    try {
      const snap = await this.deps.fetchSnapshot(this.taskId);
      if (!this.stopped) {
        this.applySnapshot(snap);
      }
    } finally {
      this.refreshInFlight = false;
    }
  }

  stop(): void {
    this.stopped = true;
    this.generation++;
    this.teardownStreams();
    this.setConnection({ mode: 'closed', degraded: false, consecutiveErrors: this.connection.consecutiveErrors, label: '已断开' });
  }

  dispose(): void {
    this.stop();
  }

  handleEvent(type: string, rawData: string): void {
    let parsed: StreamEventPayload;
    try {
      parsed = JSON.parse(rawData) as StreamEventPayload;
    } catch {
      return;
    }
    if (type === 'resync') {
      void this.handleResync(parsed);
      return;
    }

    const eventId = typeof parsed.eventId === 'string' && parsed.eventId ? parsed.eventId : undefined;
    if (eventId) {
      if (this.seenEventIds.has(eventId)) {
        return;
      }
      this.rememberEventId(eventId);
    }

    if (type === 'resync') {
      void this.handleResync(parsed);
      return;
    }

    const normalized = this.toClientEvent(type, parsed);
    const payload = normalized.payload;

    if (DELTA_EVENT_TYPES.includes(type as (typeof DELTA_EVENT_TYPES)[number])) {
      const delta = readString(payload, ['delta', 'textDelta', 'contentDelta', 'text', 'content']) ?? '';
      this.temporaryText += delta;
      this.emitView();
      return;
    }

    if (type === 'message.committed' || normalized.logicalMessageId) {
      const message: CommittedMessage = {
        eventId: normalized.eventId,
        logicalMessageId: normalized.logicalMessageId,
        messageVersion: normalized.messageVersion,
        occurredAt: normalized.occurredAt ?? Date.now(),
        payload: Object.keys(payload).length > 0 ? payload : {}
      };
      if (!message.logicalMessageId) {
        const body = readString(payload, ['content', 'text', 'message', 'summary']);
        message.payload = body ? { content: body } : payload;
      }
      this.messages = mergeMessagesByLogicalId(this.messages, [message]);
      if (type === 'message.committed') {
        this.temporaryText = '';
      }
    }

    if (type === 'tool.updated' || type === 'tool.call.updated' || type === 'tool.result' || /tool/i.test(String(payload.type ?? ''))) {
      const item = toToolActivity(normalized, payload);
      this.tools = mergeToolsById(this.tools, item);
    }

    if (this.connection.mode === 'connected' || this.connection.mode === 'reconnecting') {
      this.connection = { ...this.connection, mode: 'connected', degraded: false, consecutiveErrors: 0, label: '实时流已连接' };
    }
    this.emitView();

    if (type === 'task.state_changed' || type === 'delivery.updated' || type === 'artifact.published' || type === 'artifact.retried'
        || type === 'interaction.pending' || type === 'interaction.confirmed' || type === 'command.updated' || type === 'task.created') {
      this.scheduleAuthoritativeRefresh();
    } else if (type === 'message.committed' || type === 'tool.updated') {
      this.scheduleAuthoritativeRefresh();
    }
  }

  private openSource(clientCursor: string): void {
    if (this.stopped || !this.taskId) {
      return;
    }
    this.closeSourceOnly();
    const url =
      `/api/tasks/${encodeURIComponent(this.taskId)}/events?after=` + encodeURIComponent(clientCursor);
    const factory = this.deps.eventSourceFactory ?? ((target: string) => new EventSource(target) as unknown as EventSourceLike);
    const source = factory(url);
    this.source = source;

    source.onopen = () => {
      if (this.source !== source || this.stopped) {
        return;
      }
      this.stopPolling();
      this.connection = { mode: 'connected', degraded: false, consecutiveErrors: 0, label: '实时流已连接' };
      this.emitView();
    };
    source.onerror = () => {
      if (this.source !== source || this.stopped) {
        return;
      }
      const failures = this.connection.consecutiveErrors + 1;
      if (failures >= this.maxConsecutiveErrors) {
        this.enterDegradedMode('实时连接已降级，当前采用定时快照轮询');
      } else {
        this.connection = {
          mode: 'reconnecting',
          degraded: false,
          consecutiveErrors: failures,
          label: `实时连接中断，正在重试（${failures}/${this.maxConsecutiveErrors}）…`
        };
        this.emitView();
      }
    };

    this.listenersBound.clear();
    const allTypes: string[] = [...PROJECTED_EVENT_TYPES, ...DELTA_EVENT_TYPES, 'resync'];
    for (const type of allTypes) {
      const listener = (event: MessageEvent) => {
        if (this.source !== source || this.stopped) {
          return;
        }
        this.handleEvent(type, String(event.data ?? ''));
      };
      this.listenersBound.set(type, listener);
      source.addEventListener(type, listener);
    }
  }

  private async handleResync(parsed: StreamEventPayload): Promise<void> {
    if (this.stopped || this.resyncInFlight || !this.taskId) {
      return;
    }
    this.resyncInFlight = true;
    const taskId = this.taskId;
    const gen = this.generation;
    this.closeSourceOnly();
    this.setConnection({ mode: 'connecting', degraded: false, consecutiveErrors: 0, label: '游标已过期，正在从权威快照重建…' });
    try {
      const embedded = parsed.snapshot;
      const snap =
        embedded && embedded.taskId === taskId
          ? embedded
          : await this.deps.fetchSnapshot(taskId);
      if (this.stopped || gen !== this.generation) {
        return;
      }
      this.seenEventIds = new Set();
      this.seenOrder = [];
      this.temporaryText = '';
      this.applySnapshot(snap);
      this.openSource(this.cursorOf(snap));
    } catch {
      if (!this.stopped && gen === this.generation) {
        this.enterDegradedMode('实时连接已降级，当前采用定时快照轮询');
      }
    } finally {
      this.resyncInFlight = false;
    }
  }

  private enterDegradedMode(message: string): void {
    this.closeSourceOnly();
    this.connection = {
      mode: 'degraded',
      degraded: true,
      consecutiveErrors: this.connection.consecutiveErrors,
      label: message.includes('降级') ? message : `${message}；实时连接已降级，当前采用定时快照轮询`
    };
    this.emitView();
    this.startPolling();
  }

  private startPolling(): void {
    this.stopPolling();
    const tick = async () => {
      if (this.stopped || !this.connection.degraded || !this.taskId) {
        return;
      }
      try {
        await this.refreshNow();
      } catch {
        // Keep degraded polling; never replay any write request here.
      }
      if (!this.stopped && this.connection.degraded) {
        this.pollHandle = this.timers.set(() => void tick(), this.pollIntervalMs);
      }
    };
    this.pollHandle = this.timers.set(() => void tick(), this.pollIntervalMs);
  }

  private stopPolling(): void {
    if (this.pollHandle !== null) {
      this.timers.clear(this.pollHandle);
      this.pollHandle = null;
    }
  }

  private scheduleAuthoritativeRefresh(): void {
    if (this.stopped || this.refreshHandle !== null) {
      return;
    }
    this.refreshHandle = this.timers.set(() => {
      this.refreshHandle = null;
      void this.refreshNow().catch(() => undefined);
    }, this.refreshDebounceMs);
  }

  private applySnapshot(snap: TaskSnapshot): void {
    this.snapshot = snap;
    this.messages = mergeMessagesByLogicalId(this.messages, snap.messages ?? []);
    if (snap.messages?.length) {
      this.temporaryText = '';
    }
    this.emitView();
    this.deps.onSnapshot?.(snap);
  }

  private toClientEvent(type: string, parsed: StreamEventPayload): ClientStreamEvent {
    return {
      eventId: typeof parsed.eventId === 'string' ? parsed.eventId : '',
      eventType: type,
      logicalMessageId: parsed.logicalMessageId ?? null,
      messageVersion: parsed.messageVersion ?? null,
      clientCursor: parsed.clientCursor,
      occurredAt: parsed.occurredAt,
      payload: parsed.payload && typeof parsed.payload === 'object' ? parsed.payload : {}
    };
  }

  private rememberEventId(eventId: string): void {
    this.seenEventIds.add(eventId);
    this.seenOrder.push(eventId);
    if (this.seenOrder.length > 5000) {
      const removed = this.seenOrder.splice(0, 1000);
      for (const id of removed) {
        this.seenEventIds.delete(id);
      }
    }
  }

  private cursorOf(snap: TaskSnapshot): string {
    return typeof snap.clientCursor === 'string' ? snap.clientCursor : '';
  }

  private closeSourceOnly(): void {
    const source = this.source;
    this.source = null;
    if (source) {
      for (const [type, listener] of this.listenersBound.entries()) {
        source.removeEventListener(type, listener);
      }
      source.onopen = null;
      source.onerror = null;
      try {
        source.close();
      } catch {
        // Ignore close errors.
      }
    }
    this.listenersBound.clear();
  }

  private teardownStreams(): void {
    this.closeSourceOnly();
    this.stopPolling();
    if (this.refreshHandle !== null) {
      this.timers.clear(this.refreshHandle);
      this.refreshHandle = null;
    }
  }

  private setConnection(connection: StreamConnectionState): void {
    this.connection = connection;
    this.emitView();
  }

  private emitView(): void {
    this.deps.onState?.(this.getViewState());
  }
}

export function mergeMessagesByLogicalId(existing: CommittedMessage[], incoming: CommittedMessage[]): CommittedMessage[] {
  const result: CommittedMessage[] = existing.map(item => ({ ...item, payload: { ...item.payload } }));
  const indexByKey = new Map<string, number>();
  result.forEach((item, index) => {
    indexByKey.set(messageKey(item, index), index);
  });

  for (const next of incoming) {
    const key = messageKey(next, result.length);
    const existingIndex = next.logicalMessageId
      ? indexByKey.get(`logical:${next.logicalMessageId}`)
      : undefined;
    if (existingIndex !== undefined) {
      const prev = result[existingIndex];
      const prevVersion = prev.messageVersion ?? 0;
      const nextVersion = next.messageVersion ?? 0;
      if (prevVersion <= nextVersion || next.messageVersion == null) {
        result[existingIndex] = {
          ...next,
          payload: { ...next.payload }
        };
      }
      continue;
    }
    if (!next.logicalMessageId && result.some(item => item.eventId && item.eventId === next.eventId)) {
      continue;
    }
    indexByKey.set(key.startsWith('logical:') ? key : `pos:${result.length}`, result.length);
    result.push({ ...next, payload: { ...next.payload } });
  }
  return result;
}

function messageKey(message: CommittedMessage, fallbackIndex: number): string {
  return message.logicalMessageId ? `logical:${message.logicalMessageId}` : `pos:${fallbackIndex}`;
}

function toToolActivity(event: ClientStreamEvent, payload: Record<string, unknown>): ToolActivity {
  const toolCallId = readString(payload, ['toolCallId', 'callId', 'tool_call_id', 'id']);
  const name = readString(payload, ['toolName', 'name', 'tool', 'tool_name']) ?? '工具调用';
  const state = readString(payload, ['state', 'status', 'toolState', 'phase']) ?? 'RUNNING';
  const summary =
    readString(payload, ['summary', 'content', 'result', 'output', 'message']) ??
    (payload.content !== undefined ? JSON.stringify(payload.content).slice(0, 400) : '状态更新');
  const durationRaw = payload.durationMs ?? payload.duration_ms ?? payload.elapsedMs;
  return {
    key: toolCallId ?? `${event.eventId || event.logicalMessageId || name}`,
    toolCallId,
    name,
    state: String(state).toUpperCase(),
    summary: String(summary).slice(0, 600),
    durationMs: typeof durationRaw === 'number' ? durationRaw : null,
    updatedAt: event.occurredAt ?? Date.now()
  };
}

function mergeToolsById(existing: ToolActivity[], incoming: ToolActivity): ToolActivity[] {
  const next = [...existing];
  const index = next.findIndex(item => item.key === incoming.key);
  if (index >= 0) {
    next[index] = { ...next[index], ...incoming };
  } else {
    next.push(incoming);
  }
  return next;
}

function readString(payload: Record<string, unknown>, keys: string[]): string | null {
  for (const key of keys) {
    const value = payload[key];
    if (typeof value === 'string' && value) {
      return value;
    }
  }
  return null;
}
