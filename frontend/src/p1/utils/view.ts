import type { TaskSnapshot } from '../types/api';

export function shouldShowThresholdForm(snapshot: TaskSnapshot | null): boolean {
  if (!snapshot) {
    return false;
  }
  return snapshot.displayStatus === 'WAITING_INPUT' && snapshot.pendingInteraction != null;
}

export function interactionIdOf(snapshot: TaskSnapshot): string | null {
  return snapshot.pendingInteraction?.id ?? snapshot.interaction?.id ?? null;
}

export function isTerminalDisplayStatus(displayStatus: string): boolean {
  return displayStatus === 'COMPLETED' || displayStatus === 'FAILED' || displayStatus === 'CANCELED';
}

export function supplementStateLabel(state: string): string {
  switch (state) {
    case 'APPLIED':
      return '已应用 (APPLIED)';
    case 'SUBMITTED':
      return '已提交 (SUBMITTED)';
    case 'NOT_APPLIED':
      return '未应用 (NOT_APPLIED)';
    default:
      return state || '未知';
  }
}

export function formatTime(epochMs: number | undefined | null): string {
  if (!epochMs || !Number.isFinite(epochMs)) {
    return '—';
  }
  const date = new Date(epochMs);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) {
    return '—';
  }
  return ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${ms} ms`;
}

export function messageText(message: { payload: Record<string, unknown> }): string {
  const p = message.payload;
  for (const key of ['content', 'text', 'message', 'summary', 'output']) {
    const value = p[key];
    if (typeof value === 'string' && value) {
      return value;
    }
    if (Array.isArray(value)) {
      const parts = value
        .map(part => (typeof part === 'string' ? part : typeof (part as Record<string, unknown>)?.text === 'string' ? (part as Record<string, unknown>).text as string : null))
        .filter((part): part is string => Boolean(part));
      if (parts.length) {
        return parts.join('');
      }
    }
  }
  const role = typeof p.role === 'string' ? p.role : null;
  const remaining = Object.keys(p).filter(k => !['eventType', 'type', 'role'].includes(k));
  if (!remaining.length) {
    return role ? `[${role} 消息已提交]` : '消息已提交（无文本负载）';
  }
  return JSON.stringify(p).slice(0, 800);
}
