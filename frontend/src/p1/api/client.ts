import {
  clearSession,
  getCsrfHeaderName,
  getCsrfToken,
  hasSession,
  setSessionFromBootstrap
} from '../state/session';
import type {
  ApiErrorBody,
  ArtifactItem,
  BootstrapResponse,
  CommandResponse,
  TaskListResponse,
  TaskSnapshot
} from '../types/api';

export type FetchLike = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

export interface ApiClientOptions {
  fetchImpl?: FetchLike;
  baseUrl?: string;
}

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body: ApiErrorBody;
  readonly snapshotUrl: string | null;
  readonly currentRevision: number | null;
  readonly commandQueryUrl: string | null;
  readonly requestId: string | null;
  readonly retriable: boolean;
  readonly uncertain: boolean;

  constructor(status: number, code: string, message: string, body: ApiErrorBody = {}, uncertain = false) {
    super(message);
    this.name = 'ApiClientError';
    this.status = status;
    this.code = code;
    this.body = body;
    this.snapshotUrl = typeof body.snapshotUrl === 'string' ? body.snapshotUrl : null;
    this.currentRevision = typeof body.currentRevision === 'number' ? body.currentRevision : null;
    this.commandQueryUrl = typeof body.commandQueryUrl === 'string'
      ? body.commandQueryUrl
      : this.requestIdFrom(body)
        ? `/api/commands/${encodeURIComponent(this.requestIdFrom(body)!)}`
        : null;
    this.requestId = typeof body.requestId === 'string'
      ? body.requestId
      : this.requestIdFrom(body);
    this.retriable = body.retriable === true || status === 503 || uncertain;
    this.uncertain = uncertain;
  }

  private requestIdFrom(body: ApiErrorBody): string | null {
    return typeof body.requestId === 'string' ? body.requestId : null;
  }
}

export interface PendingWriteContext {
  requestId: string;
  method: 'POST';
  path: string;
  body: Record<string, unknown>;
  label: string;
}

export function createRequestId(): string {
  const cryptoObj = globalThis.crypto as Crypto | undefined;
  const uuid = cryptoObj?.randomUUID
    ? cryptoObj.randomUUID()
    : 'xxxxxxxxxxxx4xxxyxxxxxxxxxxxxxxx'.replace(/[xy]/g, c => {
        const r = Math.floor(Math.random() * 16);
        const v = c === 'x' ? r : (r & 0x3) | 0x8;
        return v.toString(16);
      });
  return `req-${uuid}`;
}

export interface ArtifactFetchResult {
  text: string;
  filename: string | null;
  sha256: string | null;
  contentType: string | null;
}

export class P1ApiClient {
  private readonly fetchImpl: FetchLike;
  private readonly baseUrl: string;
  private bootstrapPromise: Promise<BootstrapResponse> | null = null;

  constructor(options: ApiClientOptions = {}) {
    this.fetchImpl = options.fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
    this.baseUrl = options.baseUrl ?? '';
  }

  async bootstrap(force = false): Promise<BootstrapResponse> {
    if (force) {
      this.bootstrapPromise = null;
      clearSession();
    }
    if (!this.bootstrapPromise) {
      this.bootstrapPromise = this.doBootstrap().catch(error => {
        this.bootstrapPromise = null;
        throw error;
      });
    }
    return this.bootstrapPromise;
  }

  async ensureSession(): Promise<void> {
    if (!hasSession()) {
      await this.bootstrap();
    }
  }

  private async doBootstrap(): Promise<BootstrapResponse> {
    const response = await this.fetchImpl(this.url('/api/bootstrap'), {
      method: 'GET',
      credentials: 'same-origin',
      headers: { Accept: 'application/json' }
    });
    const data = (await parseJsonBody(response)) as ApiErrorBody;
    if (!response.ok) {
      throw this.toError(response.status, data);
    }
    const payload = data as unknown as BootstrapResponse;
    if (typeof payload.csrfToken !== 'string' || !payload.csrfToken) {
      throw new ApiClientError(500, 'INVALID_BOOTSTRAP', '服务端 bootstrap 响应缺少 csrfToken');
    }
    setSessionFromBootstrap(payload);
    return payload;
  }

  async listTasks(limit = 50, cursor?: string | null): Promise<TaskListResponse> {
    await this.ensureSession();
    const params = new URLSearchParams({ limit: String(limit) });
    if (cursor) {
      params.set('cursor', cursor);
    }
    return this.getReadWithSessionRetry<TaskListResponse>(`/api/tasks?${params.toString()}`);
  }

  async getTask(taskId: string): Promise<TaskSnapshot> {
    await this.ensureSession();
    return this.getReadWithSessionRetry<TaskSnapshot>(
      `/api/tasks/${encodeURIComponent(taskId)}`
    );
  }

  async getCommand(requestId: string): Promise<CommandResponse> {
    await this.ensureSession();
    return this.getReadWithSessionRetry<CommandResponse>(
      `/api/commands/${encodeURIComponent(requestId)}`
    );
  }

  async queryCommandUrl(commandQueryUrl: string): Promise<CommandResponse> {
    await this.ensureSession();
    const safePath = sanitizeInternalApiPath(commandQueryUrl);
    return this.getReadWithSessionRetry<CommandResponse>(safePath);
  }

  private async getReadWithSessionRetry<T>(path: string): Promise<T> {
    await this.ensureSession();
    const first = await this.rawFetch('GET', path, undefined, true);
    if (first.status === 403) {
      await this.bootstrap(true);
      const retry = await this.rawFetch('GET', path, undefined, true);
      return this.unwrap<T>(retry);
    }
    return this.unwrap<T>(first);
  }

  createTask(input: { batchId: string; goal: string; threshold?: number | null }, requestId = createRequestId()): Promise<CommandResponse> {
    const body: Record<string, unknown> = {
      requestId,
      batchId: input.batchId,
      goal: input.goal
    };
    if (input.threshold !== undefined && input.threshold !== null) {
      body.threshold = input.threshold;
    }
    return this.postWrite('/api/tasks', body, `新建核对任务（${requestId}）`);
  }

  appendInput(taskId: string, input: { text: string; observedRevision: number }, requestId = createRequestId()): Promise<CommandResponse> {
    const body: Record<string, unknown> = {
      requestId,
      observedRevision: input.observedRevision,
      text: input.text
    };
    return this.postWrite(
      `/api/tasks/${encodeURIComponent(taskId)}/inputs`,
      body,
      `补充说明（${requestId}）`
    );
  }

  answerInteraction(
    taskId: string,
    interactionId: string,
    input: { threshold: number; observedRevision: number; turnId: string },
    requestId = createRequestId()
  ): Promise<CommandResponse> {
    const body: Record<string, unknown> = {
      requestId,
      observedRevision: input.observedRevision,
      turnId: input.turnId,
      answer: { threshold: input.threshold }
    };
    return this.postWrite(
      `/api/tasks/${encodeURIComponent(taskId)}/interactions/${encodeURIComponent(interactionId)}/answers`,
      body,
      `确认阈值（${requestId}）`
    );
  }

  sendAction(
    taskId: string,
    action: 'pause' | 'resume' | 'cancel' | 'retryDelivery',
    observedRevision: number,
    requestId = createRequestId()
  ): Promise<CommandResponse> {
    const body: Record<string, unknown> = { requestId, action, observedRevision };
    return this.postWrite(
      `/api/tasks/${encodeURIComponent(taskId)}/actions`,
      body,
      `控制操作 ${action}（${requestId}）`
    );
  }

  async retryWrite(context: PendingWriteContext): Promise<CommandResponse> {
    return this.postWrite(context.path, context.body, context.label, false);
  }

  private async postWrite(
    path: string,
    body: Record<string, unknown>,
    label: string,
    allowBootstrap = true
  ): Promise<CommandResponse> {
    const requestId = String(body.requestId ?? createRequestId());
    body.requestId = requestId;
    if (allowBootstrap) {
      await this.ensureSession();
    }
    let response: Response;
    try {
      response = await this.rawFetch('POST', path, body, false);
    } catch (error) {
      throw new ApiClientError(
        0,
        'NETWORK_UNCERTAIN',
        `${label}网络结果不确定，已保留原 requestId=${requestId}，请先查询受理状态或确认后同键重试。`,
        { requestId, commandQueryUrl: `/api/commands/${encodeURIComponent(requestId)}`, error: (error as Error)?.message },
        true
      );
    }
    const data = (await parseJsonBody(response)) as ApiErrorBody;
    if (response.status === 403 && allowBootstrap) {
      await this.bootstrap(true);
      throw new ApiClientError(
        403,
        data.code ?? 'FORBIDDEN',
        '会话已刷新（服务可能已重启）。写请求未自动重投，请核对任务状态后确认是否同键重试。',
        { ...data, requestId, commandQueryUrl: `/api/commands/${encodeURIComponent(requestId)}` }
      );
    }
    if (!response.ok) {
      const merged: ApiErrorBody = {
        ...data,
        requestId: typeof data.requestId === 'string' ? data.requestId : requestId,
        commandQueryUrl:
          typeof data.commandQueryUrl === 'string'
            ? data.commandQueryUrl
            : response.status === 503 || response.status >= 500
              ? `/api/commands/${encodeURIComponent(requestId)}`
              : data.commandQueryUrl
      };
      throw this.toError(response.status, merged);
    }
    return data as unknown as CommandResponse;
  }

  async fetchArtifact(taskId: string, artifactId: string): Promise<ArtifactFetchResult> {
    await this.ensureSession();
    const path = `/api/tasks/${encodeURIComponent(taskId)}/artifacts/${encodeURIComponent(artifactId)}`;
    let response = await this.rawFetch('GET', path, undefined, false);
    if (response.status === 403) {
      await this.bootstrap(true);
      response = await this.rawFetch('GET', path, undefined, false);
    }
    if (!response.ok) {
      const data = (await parseJsonBody(response)) as ApiErrorBody;
      throw this.toError(response.status, data);
    }
    const text = await response.text();
    const disposition = response.headers.get('Content-Disposition') ?? '';
    const match = disposition.match(/filename="?([^";]+)"?/i);
    return {
      text,
      filename: match ? decodeFilename(match[1]) : null,
      sha256: response.headers.get('X-Content-SHA256'),
      contentType: response.headers.get('Content-Type')
    };
  }

  artifactDownloadUrl(taskId: string, artifactId: string): string {
    return `/api/tasks/${encodeURIComponent(taskId)}/artifacts/${encodeURIComponent(artifactId)}`;
  }

  private async rawFetch(method: 'GET' | 'POST', path: string, body: Record<string, unknown> | undefined, isRead: boolean): Promise<Response> {
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (method === 'POST') {
      headers['Content-Type'] = 'application/json';
      const token = getCsrfToken();
      if (token) {
        headers[getCsrfHeaderName()] = token;
      }
    }
    return this.fetchImpl(this.url(path), {
      method,
      credentials: 'same-origin',
      headers,
      ...(body !== undefined ? { body: JSON.stringify(body) } : {})
    }).catch(error => {
      if (isRead) {
        throw new ApiClientError(0, 'NETWORK_ERROR', `读取失败：${(error as Error)?.message || '网络连接失败'}`);
      }
      throw error;
    });
  }

  private async unwrap<T>(response: Response): Promise<T> {
    const data = await parseJsonBody(response);
    if (!response.ok) {
      throw this.toError(response.status, data as ApiErrorBody);
    }
    return data as T;
  }

  private toError(status: number, body: ApiErrorBody | null): ApiClientError {
    const safe = body && typeof body === 'object' ? body : {};
    const code = typeof safe.code === 'string'
      ? safe.code
      : status === 404
        ? 'NOT_FOUND'
        : status === 403
          ? 'FORBIDDEN'
          : `HTTP_${status}`;
    const fallbackByStatus: Record<number, string> = {
      400: '请求参数不合法',
      403: '访问被拒绝或会话已失效',
      404: '资源不存在或不可访问',
      409: code === 'REVISION_CONFLICT' ? '任务状态已更新，正在同步最新快照' : '请求与当前状态冲突',
      422: '输入未通过校验，请检查批次或阈值',
      503: '写队列繁忙或受理状态不确定'
    };
    const message = typeof safe.error === 'string' && safe.error ? safe.error : fallbackByStatus[status] ?? `请求失败 (HTTP ${status})`;
    return new ApiClientError(status, code, message, safe);
  }

  private url(path: string): string {
    return `${this.baseUrl}${path}`;
  }
}

function sanitizeInternalApiPath(raw: string): string {
  if (raw.startsWith('/api/')) {
    return raw;
  }
  throw new ApiClientError(400, 'INVALID_URL', '拒绝访问非 /api 内部路径');
}

function decodeFilename(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    return raw;
  }
}

async function parseJsonBody(response: Response): Promise<Record<string, unknown>> {
  const text = await response.text();
  if (!text) {
    return {};
  }
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : { value: parsed };
  } catch {
    return { error: text.slice(0, 200) };
  }
}

export function formatApiError(error: unknown): string {
  if (error instanceof ApiClientError) {
    if (error.status === 422) {
      return `校验未通过（已保留表单输入）：${error.message}`;
    }
    if (error.code === 'REVISION_CONFLICT' || error.status === 409) {
      return `状态冲突：${error.message}${error.currentRevision !== null ? `（最新 revision=${error.currentRevision}）` : ''}`;
    }
    if (error.status === 404) {
      return `未找到对应资源：${error.message}`;
    }
    if (error.status === 503 || error.uncertain) {
      return `${error.message}${error.commandQueryUrl ? ` 查询入口：${error.commandQueryUrl}` : ''}`;
    }
    return error.message;
  }
  return error instanceof Error ? error.message : String(error);
}

export const defaultApiClient = new P1ApiClient();
export type { ArtifactItem };
