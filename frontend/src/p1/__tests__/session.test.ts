import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clearSession, getCsrfToken, hasSession } from '../state/session';
import { P1ApiClient } from '../api/client';

describe('P1 内存会话与 CSRF 安全', () => {
  beforeEach(() => {
    clearSession();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    clearSession();
  });

  it('CSRF 仅驻留内存，绝不触碰 localStorage / sessionStorage / document.cookie / URL / console', async () => {
    const fakeStorageSet = vi.fn();
    const fakeStorage = {
      setItem: fakeStorageSet,
      getItem: vi.fn(() => null),
      removeItem: vi.fn(),
      clear: vi.fn(),
      key: vi.fn(() => null),
      length: 0
    };
    const cookieDescriptor = {
      configurable: true,
      get: vi.fn(() => 'existing=1'),
      set: vi.fn()
    };
    const replaceState = vi.fn();
    const pushState = vi.fn();
    const fakeLocation = { href: 'http://127.0.0.1:15173/p1/?taskId=keep', search: '?taskId=keep' };
    const fakeWindow = {
      location: fakeLocation,
      history: { replaceState, pushState }
    };
    const fakeDocument = { cookie: '' };

    vi.stubGlobal('localStorage', fakeStorage);
    vi.stubGlobal('sessionStorage', fakeStorage);
    vi.stubGlobal('window', fakeWindow);
    vi.stubGlobal('document', fakeDocument);
    Object.defineProperty(fakeDocument, 'cookie', cookieDescriptor);
    const logSpy = vi.spyOn(console, 'log');
    const warnSpy = vi.spyOn(console, 'warn');
    const infoSpy = vi.spyOn(console, 'info');

    const fetchImpl = vi.fn(async () => new Response(JSON.stringify({
      ownerId: 'local-owner',
      csrfToken: 'super-secret-csrf-value',
      csrfHeader: 'X-XSRF-TOKEN',
      sessionCookie: 'AP_P1_SID',
      capabilities: { sse: true, modelMode: 'fixture', definitionVersion: 'def-v1' },
      cursorSpec: { opaque: true, headerPriority: 'Last-Event-ID' }
    }), {
      status: 200,
      headers: { 'Content-Type': 'application/json', 'Set-Cookie': 'AP_P1_SID=abc; HttpOnly; SameSite=Strict; Path=/api' }
    }));

    const client = new P1ApiClient({ fetchImpl });
    await client.bootstrap();

    expect(getCsrfToken()).toBe('super-secret-csrf-value');
    expect(hasSession()).toBe(true);
    expect(fetchImpl).toHaveBeenCalledWith('/api/bootstrap', expect.objectContaining({ credentials: 'same-origin' }));

    fetchImpl.mockImplementationOnce(async () => new Response(JSON.stringify({
      requestId: 'req-test', taskId: 't-1', commandState: 'ACCEPTED', snapshotUrl: '/api/tasks/t-1'
    }), { status: 202, headers: { 'Content-Type': 'application/json' } }));
    await client.createTask({ batchId: 'B01', goal: '核对 B01', threshold: 2 }, 'req-test');
    const [, init] = fetchImpl.mock.calls[1] as unknown as [string, RequestInit];
    expect(init.credentials).toBe('same-origin');
    expect((init.headers as Record<string, string>)['X-XSRF-TOKEN']).toBe('super-secret-csrf-value');
    expect((fetchImpl.mock.calls[1] as unknown as [string])[0]).not.toContain('super-secret-csrf-value');

    expect(fakeStorageSet).not.toHaveBeenCalled();
    expect(cookieDescriptor.set).not.toHaveBeenCalled();
    expect(replaceState).not.toHaveBeenCalled();
    expect(pushState).not.toHaveBeenCalled();
    expect(logSpy).not.toHaveBeenCalled();
    expect(warnSpy).not.toHaveBeenCalled();
    expect(infoSpy).not.toHaveBeenCalled();

    clearSession();
    expect(getCsrfToken()).toBeNull();
  });
});
