import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ApiClientError, P1ApiClient } from '../api/client';
import { clearSession, getCsrfToken } from '../state/session';

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' }
  });
}

const BOOT = {
  ownerId: 'local-owner',
  csrfToken: 'csrf-123456',
  csrfHeader: 'X-XSRF-TOKEN',
  sessionCookie: 'AP_P1_SID',
  capabilities: { sse: true, modelMode: 'fixture', definitionVersion: 'def-1' },
  cursorSpec: { opaque: true, headerPriority: 'Last-Event-ID' }
};

describe('P1 API client', () => {
  beforeEach(() => {
    clearSession();
  });

  it('bootstrap 同源获取会话，POST 自动附带 X-XSRF-TOKEN 与 same-origin', async () => {
    const calls: Array<[string, RequestInit]> = [];
    const fetchImpl = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      calls.push([String(input), init ?? {}]);
      if (String(input) === '/api/bootstrap') {
        return jsonResponse(200, BOOT);
      }
      if (String(input) === '/api/commands/req-fixed-1') {
        return jsonResponse(200, { requestId: 'req-fixed-1', taskId: 'task-9', state: 'ACCEPTED' });
      }
      return jsonResponse(202, { requestId: 'req-fixed-1', taskId: 'task-9', commandState: 'ACCEPTED' });
    });
    const client = new P1ApiClient({ fetchImpl });
    await client.bootstrap();
    expect(getCsrfToken()).toBe('csrf-123456');
    await client.createTask({ batchId: 'B01', goal: '核对 B01', threshold: null }, 'req-fixed-1');

    const post = calls.find(([, init]) => init.method === 'POST')!;
    expect(post[0]).toBe('/api/tasks');
    expect(post[1].credentials).toBe('same-origin');
    expect((post[1].headers as Record<string, string>)['X-XSRF-TOKEN']).toBe('csrf-123456');
    expect((post[1].headers as Record<string, string>)['Content-Type']).toBe('application/json');
    const parsedBody = JSON.parse(String(post[1].body));
    expect(parsedBody.requestId).toBe('req-fixed-1');
    expect('threshold' in parsedBody).toBe(false);
  });

  it('503 WRITE_QUEUE_FULL 保留原 requestId 与 commandQueryUrl，且不会自动重投写请求', async () => {
    let postCount = 0;
    const fetchImpl = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      if (String(input) === '/api/bootstrap') {
        return jsonResponse(200, BOOT);
      }
      if (init?.method === 'POST') {
        postCount++;
        return jsonResponse(503, {
          code: 'WRITE_QUEUE_FULL',
          error: 'write queue full',
          requestId: 'req-full-1',
          commandQueryUrl: '/api/commands/req-full-1',
          retriable: true
        });
      }
      return jsonResponse(200, { requestId: 'req-full-1', taskId: 'task-full', state: 'ACCEPTED' });
    });
    const client = new P1ApiClient({ fetchImpl });
    let caught: unknown;
    try {
      await client.createTask({ batchId: 'B01', goal: '核对 B01' }, 'req-full-1');
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(ApiClientError);
    const err = caught as ApiClientError;
    expect(err.status).toBe(503);
    expect(err.code).toBe('WRITE_QUEUE_FULL');
    expect(err.requestId).toBe('req-full-1');
    expect(err.commandQueryUrl).toBe('/api/commands/req-full-1');
    expect(err.retriable).toBe(true);
    expect(postCount).toBe(1);

    await expect(client.retryWrite({
      requestId: 'req-full-1',
      method: 'POST',
      path: '/api/tasks',
      body: { requestId: 'req-full-1', batchId: 'B01', goal: '核对 B01' },
      label: 'retry'
    })).rejects.toBeInstanceOf(ApiClientError);
    expect(postCount).toBe(2);
  });

  it('网络异常标记 uncertain=true 并给出 commandQueryUrl，保留原 requestId', async () => {
    const fetchImpl = vi.fn(async (_input: string | URL | Request, init?: RequestInit) => {
      if (init?.method !== 'POST') {
        return jsonResponse(200, BOOT);
      }
      throw new TypeError('socket closed');
    });
    const client = new P1ApiClient({ fetchImpl });
    await expect(client.sendAction('t1', 'pause', 3, 'req-net-9')).rejects.toMatchObject({
      status: 0,
      code: 'NETWORK_UNCERTAIN',
      uncertain: true,
      requestId: 'req-net-9',
      commandQueryUrl: '/api/commands/req-net-9'
    });
  });

  it('409 REVISION_CONFLICT 解析 snapshotUrl 与 currentRevision，不盲目重投', async () => {
    let postCount = 0;
    const fetchImpl = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      if (String(input) === '/api/bootstrap') {
        return jsonResponse(200, BOOT);
      }
      postCount++;
      return jsonResponse(409, {
        code: 'REVISION_CONFLICT',
        error: 'stale observedRevision',
        currentRevision: 8,
        snapshotUrl: '/api/tasks/t-2'
      });
    });
    const client = new P1ApiClient({ fetchImpl });
    await expect(client.sendAction('t-2', 'pause', 5, 'req-c-1')).rejects.toMatchObject({
      status: 409,
      code: 'REVISION_CONFLICT',
      snapshotUrl: '/api/tasks/t-2',
      currentRevision: 8
    });
    expect(postCount).toBe(1);
  });

  it('422 返回校验错误并保留调用方输入（不抛通用模糊文案）', async () => {
    const fetchImpl = vi.fn(async (input: string | URL | Request) => {
      if (String(input) === '/api/bootstrap') {
        return jsonResponse(200, BOOT);
      }
      return jsonResponse(422, { code: 'BATCH_NOT_FOUND', stage: 'ENTRY_VALIDATION', error: 'requested batch was not found' });
    });
    const client = new P1ApiClient({ fetchImpl });
    const input = { batchId: 'B99', goal: '核对不存在批次', threshold: 2 };
    await expect(client.createTask(input, 'req-v-1')).rejects.toMatchObject({
      status: 422,
      code: 'BATCH_NOT_FOUND',
      message: 'requested batch was not found'
    });
    expect(input).toEqual({ batchId: 'B99', goal: '核对不存在批次', threshold: 2 });
  });

  it('403 对写请求只刷新内存会话不自动重投；对只读请求刷新会话后安全重试', async () => {
    let posts = 0;
    let gets = 0;
    let bootCount = 0;
    const fetchImpl = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      if (String(input) === '/api/bootstrap') {
        bootCount++;
        return jsonResponse(200, { ...BOOT, csrfToken: `csrf-v${bootCount}` });
      }
      if (init?.method === 'POST') {
        posts++;
        if (posts === 1) {
          return jsonResponse(403, { code: 'FORBIDDEN', error: 'access forbidden' });
        }
        return jsonResponse(202, { requestId: 'req-403', taskId: 't1' });
      }
      gets++;
      if (gets === 1) {
        return jsonResponse(403, { code: 'FORBIDDEN' });
      }
      return jsonResponse(200, { taskId: 't1', displayStatus: 'COMPLETED' });
    });
    const client = new P1ApiClient({ fetchImpl });
    await expect(client.sendAction('t1', 'pause', 1, 'req-403')).rejects.toMatchObject({ status: 403 });
    expect(posts).toBe(1);
    expect(getCsrfToken()).toBe('csrf-v2');

    await client.getTask('t1');
    expect(bootCount).toBe(3);
    expect(gets).toBe(2);
  });

  it('404 统一处理为 resource not found 语义且 code=NOT_FOUND', async () => {
    const fetchImpl = vi.fn(async (input: string | URL | Request) => {
      if (String(input) === '/api/bootstrap') {
        return jsonResponse(200, BOOT);
      }
      return jsonResponse(404, { code: 'NOT_FOUND', error: 'resource not found' });
    });
    const client = new P1ApiClient({ fetchImpl });
    await expect(client.getTask('other-owner-task')).rejects.toMatchObject({
      status: 404,
      code: 'NOT_FOUND',
      message: 'resource not found'
    });
  });
});
