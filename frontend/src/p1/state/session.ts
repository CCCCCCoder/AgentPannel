import type { BootstrapCapabilities } from '../types/api';

interface MemorySessionState {
  csrfToken: string | null;
  csrfHeader: string;
  ownerId: string | null;
  capabilities: BootstrapCapabilities | null;
  bootstrappedAt: number | null;
}

const state: MemorySessionState = {
  csrfToken: null,
  csrfHeader: 'X-XSRF-TOKEN',
  ownerId: null,
  capabilities: null,
  bootstrappedAt: null
};

export function setSessionFromBootstrap(payload: {
  csrfToken: string;
  csrfHeader?: string;
  ownerId?: string;
  capabilities?: BootstrapCapabilities;
}): void {
  state.csrfToken = payload.csrfToken;
  state.csrfHeader = payload.csrfHeader || 'X-XSRF-TOKEN';
  state.ownerId = payload.ownerId ?? null;
  state.capabilities = payload.capabilities ?? null;
  state.bootstrappedAt = Date.now();
}

export function getCsrfToken(): string | null {
  return state.csrfToken;
}

export function getCsrfHeaderName(): string {
  return state.csrfHeader;
}

export function hasSession(): boolean {
  return state.csrfToken !== null;
}

export function getSessionInfo(): Readonly<{
  hasSession: boolean;
  ownerId: string | null;
  capabilities: BootstrapCapabilities | null;
  bootstrappedAt: number | null;
}> {
  return {
    hasSession: state.csrfToken !== null,
    ownerId: state.ownerId,
    capabilities: state.capabilities,
    bootstrappedAt: state.bootstrappedAt
  };
}

export function clearSession(): void {
  state.csrfToken = null;
  state.csrfHeader = 'X-XSRF-TOKEN';
  state.ownerId = null;
  state.capabilities = null;
  state.bootstrappedAt = null;
}
