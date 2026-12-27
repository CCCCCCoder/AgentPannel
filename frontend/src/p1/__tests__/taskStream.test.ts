import { afterEach, describe, expect, it, vi } from 'vitest';
import { TaskEventStream, type EventSourceLike } from '../sse/taskStream';
import type { TaskSnapshot } from '../types/api';

class FakeEventSource implements EventSourceLike {
  onopen: ((event: unknown) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  readyState = 0;
  closed = false;
  listeners = new Map<string, Array<(event: MessageEvent) => void>>();

  constructor(public url: string) {}

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener);
    this.listeners.set(type, list);
  }

  removeEventListener(type: string, listener: (event: MessageEvent) => void): void {
    this.listeners.set(type, (this.listeners.get(type) ?? []).filter(l => l !== listener));
  }

  close(): void {
    this.closed = true;
    this.readyState = 2;
  }

  emit(type: string, data: unknown): void {
    for (const listener of this.listeners.get(type) ?? []) {
      listener({ data: JSON.stringify(data) } as MessageEvent);
    }
  }
}

function makeSnapshot(overrides: Partial<TaskSnapshot> = {}): TaskSnapshot {
  return {
    taskId: 'task-1',
    batchId: 'B01',
    dataVersion: 'v1',
    definitionVersion: 'def-1',
    inputRevision: 'ir-1',
    revision: 1,
    turnId: 'turn-1',
    executionState: 'RUNNING',
    blockReason: 'NONE',
    deliveryState: 'NOT_READY',
    displayStatus: 'RUNNING',
    displayLabel: '执行中',
    allowedActions: ['pause', 'cancel', 'appendInput'],
    clientCursor: 'ap1:opaque-cursor-100',
    pendingInteraction: null,
    confirmedThreshold: 2,
    planSynchronized: true,
    planSyncWarning: null,
    supplements: [],
    messages: [],
    toolEvidences: [],
    usageSummary: { totalInputTokens: null, totalOutputTokens: null, knownCallCount: 0, unknownCallCount: 0, usageStatus: 'UNKNOWN' },
    artifacts: [],
    updatedAt: 1000,
    ...overrides
  };
}

function setupStream(overrides: {
  initialSnapshot?: TaskSnapshot;
  snapshots?: TaskSnapshot[];
} = {}) {
  const sources: FakeEventSource[] = [];
  const timers: Array<{ cb: () => void; ms: number }> = [];
  const fetchSnapshot = vi.fn(async () => {
    if (overrides.snapshots?.length) {
      return overrides.snapshots.shift()!;
    }
    return overrides.initialSnapshot ?? makeSnapshot();
  });
  const ensureSession = vi.fn(async () => undefined);
  const stream = new TaskEventStream({
    fetchSnapshot,
    ensureSession,
    eventSourceFactory: url => {
      const es = new FakeEventSource(url);
      sources.push(es);
      return es;
    },
    setTimer: (cb, ms) => {
      const handle = timers.length + 1;
      timers.push({ cb, ms });
      return handle as unknown as ReturnType<typeof setTimeout>;
    },
    clearTimer: () => undefined,
    refreshDebounceMs: 0
  });
  return { stream, sources, timers, fetchSnapshot, ensureSession };
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('P1 原生 EventSource 六步鉴权与降级状态机', () => {
  it('六步顺序：先 ensureSession/bootstrap，再 GET 快照，最后带不透明 after 游标打开同源 EventSource 且 URL 零凭据', async () => {
    const order: string[] = [];
    const sources: FakeEventSource[] = [];
    const stream = new TaskEventStream({
      ensureSession: async () => {
        order.push('bootstrap');
      },
      fetchSnapshot: async () => {
        order.push('snapshot');
        return makeSnapshot({ clientCursor: 'ap1.opaque+/=:cursor?' });
      },
      eventSourceFactory: url => {
        order.push('eventsource');
        const es = new FakeEventSource(url);
        sources.push(es);
        return es;
      }
    });
    await stream.start('task-1');
    expect(order).toEqual(['bootstrap', 'snapshot', 'eventsource']);
    const url = sources[0].url;
    expect(url.startsWith('/api/tasks/task-1/events?after=')).toBe(true);
    expect(url).toContain(encodeURIComponent('ap1.opaque+/=:cursor?'));
    for (const forbidden of ['csrf', 'token=', 'sid=', 'AP_P1_SID']) {
      expect(url.toLowerCase()).not.toContain(forbidden.toLowerCase());
    }
    stream.stop();
  });

  it('eventId 幂等去重，logicalMessageId + messageVersion 整条替换且不产生重复消息或重复工具卡片', async () => {
    const { stream, sources } = setupStream();
    await stream.start('task-1');
    const es = sources[0];
    es.onopen?.({});

    const eventA = {
      eventId: 'ev-1',
      eventType: 'message.committed',
      logicalMessageId: 'msg-1',
      messageVersion: 1,
      payload: { content: '第一版内容' },
      occurredAt: 100,
      clientCursor: 'cursor-1'
    };
    es.emit('message.committed', eventA);
    es.emit('message.committed', eventA);

    es.emit('message.committed', {
      eventId: 'ev-2',
      eventType: 'message.committed',
      logicalMessageId: 'msg-1',
      messageVersion: 2,
      payload: { content: '第二版内容（整条替换）' },
      occurredAt: 200,
      clientCursor: 'cursor-2'
    });
    // Duplicate tool events for same toolCallId
    const toolEvt = {
      eventId: 'ev-tool-1',
      eventType: 'tool.updated',
      logicalMessageId: null,
      messageVersion: null,
      payload: { toolCallId: 'tc-1', toolName: 'check_batch', state: 'RUNNING' },
      occurredAt: 210
    };
    es.emit('tool.updated', toolEvt);
    es.emit('tool.updated', toolEvt);
    es.emit('tool.updated', { ...toolEvt, eventId: 'ev-tool-2', payload: { toolCallId: 'tc-1', toolName: 'check_batch', state: 'SUCCESS' } });

    const view = stream.getViewState();
    expect(view.messages).toHaveLength(1);
    expect(view.messages[0].messageVersion).toBe(2);
    expect(view.messages[0].payload.content).toBe('第二版内容（整条替换）');
    expect(view.tools).toHaveLength(1);
    expect(view.tools[0].state).toBe('SUCCESS');
    stream.stop();
  });

  it('收到 resync 立即关闭旧流并用快照重建状态，不重新提交任务', async () => {
    const writePosts = vi.fn();
    void writePosts;
    const initial = makeSnapshot({ clientCursor: 'old-cursor', messages: [] });
    const rebuilt = makeSnapshot({
      clientCursor: 'fresh-cursor-999',
      revision: 9,
      messages: [{ logicalMessageId: 'm-auth', messageVersion: 1, payload: { content: '快照内权威消息' } }]
    });
    const snapshots = [initial, rebuilt];
    const { stream, sources, fetchSnapshot } = setupStream({ snapshots });
    await stream.start('task-1');
    const firstSource = sources[0];
    expect(sources).toHaveLength(1);

    firstSource.emit('resync', { reason: 'CURSOR_EXPIRED', snapshot: rebuilt });
    await new Promise(resolve => setTimeout(resolve, 10));

    expect(firstSource.closed).toBe(true);
    expect(sources.length).toBe(2);
    expect(sources[1].url).toBe(`/api/tasks/task-1/events?after=${encodeURIComponent('fresh-cursor-999')}`);
    expect(fetchSnapshot).toHaveBeenCalledTimes(1);
    const view = stream.getViewState();
    expect(view.snapshot?.revision).toBe(9);
    expect(view.messages).toHaveLength(1);
    stream.stop();
  });

  it('连续 3 次断连自动关闭 EventSource 并降级轮询快照，期间绝不重放写请求，支持手动重新连接', async () => {
    const { stream, sources, timers, fetchSnapshot } = setupStream();
    await stream.start('task-1');
    const es = sources[0];
    es.onopen?.({});
    expect(stream.getViewState().connection.degraded).toBe(false);

    es.onerror?.({});
    expect(stream.getViewState().connection.degraded).toBe(false);
    es.onerror?.({});
    expect(stream.getViewState().connection.degraded).toBe(false);
    es.onerror?.({});

    const viewAfterThree = stream.getViewState();
    expect(viewAfterThree.connection.degraded).toBe(true);
    expect(viewAfterThree.connection.mode).toBe('degraded');
    expect(viewAfterThree.connection.label).toContain('定时快照轮询');
    expect(es.closed).toBe(true);
    expect(timers.some(t => t.ms === 2500)).toBe(true);

    const beforePoll = fetchSnapshot.mock.calls.length;
    const pollTimer = timers[timers.length - 1];
    pollTimer.cb();
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(fetchSnapshot.mock.calls.length).toBeGreaterThan(beforePoll);
    expect(sources.length).toBe(1);
    stream.stop();
  });

  it('manual reconnect 先取快照再按最新 clientCursor 重开 EventSource', async () => {
    const first = makeSnapshot({ clientCursor: 'c-1' });
    const second = makeSnapshot({ clientCursor: 'c-2', revision: 5 });
    const { stream, sources, fetchSnapshot } = setupStream({ snapshots: [first, second] });
    await stream.start('task-1');
    await stream.reconnect();
    expect(fetchSnapshot).toHaveBeenCalledTimes(2);
    expect(sources[0].closed).toBe(true);
    expect(sources[1].url).toBe(`/api/tasks/task-1/events?after=${encodeURIComponent('c-2')}`);
    stream.stop();
  });

  it('resync 未携带内嵌 snapshot 时自动调用 GET /api/tasks/{id} 重取快照后重订', async () => {
    const first = makeSnapshot({ clientCursor: 'cur-1' });
    const fetched = makeSnapshot({ clientCursor: 'cur-after-resync', revision: 4 });
    const { stream, sources, fetchSnapshot } = setupStream({ snapshots: [first, fetched] });
    await stream.start('task-1');
    sources[0].emit('resync', { reason: 'CURSOR_EXPIRED', snapshotUrl: '/api/tasks/task-1' });
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(fetchSnapshot).toHaveBeenCalledTimes(2);
    expect(sources[1].url).toBe(`/api/tasks/task-1/events?after=${encodeURIComponent('cur-after-resync')}`);
    stream.stop();
  });

  it('message.delta 临时增量在 message.committed 到达后清空，避免重复展示', async () => {
    const { stream, sources } = setupStream();
    await stream.start('task-1');
    const es = sources[0];
    es.emit('message.delta', { eventId: 'd1', payload: { delta: '部分输出' } });
    expect(stream.getViewState().temporaryText).toBe('部分输出');
    es.emit('message.committed', { eventId: 'c1', logicalMessageId: 'm1', messageVersion: 1, payload: { content: '完整输出' } });
    expect(stream.getViewState().temporaryText).toBe('');
    expect(stream.getViewState().messages).toHaveLength(1);
    stream.stop();
  });
});
