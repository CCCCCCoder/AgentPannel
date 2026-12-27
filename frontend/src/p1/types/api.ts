export type DisplayStatus =
  | 'NEEDS_RECONCILIATION'
  | 'DEFINITION_MISSING'
  | 'DELIVERY_ERROR'
  | 'DELIVERING'
  | 'CANCELING'
  | 'CANCELED'
  | 'WAITING_INPUT'
  | 'PAUSED'
  | 'WAITING_AUTO_TOOL'
  | 'WAITING_RECOVERY'
  | 'COMPLETED'
  | 'ACCEPTED'
  | 'QUEUED'
  | 'RUNNING'
  | 'FAILED'
  | (string & {});

export type TaskAction =
  | 'pause'
  | 'resume'
  | 'cancel'
  | 'retryDelivery'
  | 'appendInput'
  | 'answer'
  | 'read-report'
  | 'reconcile'
  | 'inspect'
  | (string & {});

export interface BootstrapCapabilities {
  sse: boolean;
  modelMode: string;
  definitionVersion: string;
}

export interface BootstrapResponse {
  ownerId: string;
  csrfToken: string;
  csrfHeader: string;
  sessionCookie: string;
  capabilities: BootstrapCapabilities;
  cursorSpec: {
    opaque: boolean;
    headerPriority: string;
  };
}

export interface PendingInteraction {
  id: string;
  turnId?: string;
  kind?: string;
  field?: string;
  min?: number;
  max?: number;
}

export interface SupplementRecord {
  requestId: string;
  turnId?: string | null;
  text: string;
  state: string;
  reason?: string | null;
  createdAt?: number;
  updatedAt?: number;
}

export interface CommittedMessage {
  eventId?: string;
  logicalMessageId?: string | null;
  messageVersion?: number | null;
  occurredAt?: number;
  payload: Record<string, unknown>;
}

export interface ToolEvidenceItem {
  toolCallId: string;
  name?: string;
  inputRevision?: string;
  batchId?: string;
  batchVersion?: string;
  threshold?: number;
  scannedCount?: number | null;
  anomalyCount?: number | null;
  anomalyIds?: string[];
  counts?: string | Record<string, unknown>;
  createdAt?: number;
  [key: string]: unknown;
}

export interface UsageSummary {
  totalInputTokens: number | null;
  totalOutputTokens: number | null;
  knownCallCount: number;
  unknownCallCount: number;
  usageStatus: 'KNOWN' | 'PARTIAL' | 'UNKNOWN' | string;
}

export interface ArtifactItem {
  artifactId: string;
  kind: string;
  inputRevision?: string;
  digest: string;
  size: number;
  state: string;
  createdAt?: number;
}

export interface TaskSnapshot {
  taskId: string;
  ownerId?: string;
  batchId: string;
  dataVersion: string;
  definitionVersion: string;
  inputRevision: string;
  revision: number;
  turnId: string | null;
  executionState: string;
  blockReason: string;
  deliveryState: string;
  status?: string;
  displayStatus: DisplayStatus;
  displayLabel: string;
  allowedActions: string[];
  clientCursor: string;
  interaction?: PendingInteraction | null;
  pendingInteraction: PendingInteraction | null;
  confirmedThreshold: number | null;
  planSynchronized: boolean;
  planSyncWarning: string | null;
  supplements: SupplementRecord[];
  messages: CommittedMessage[];
  toolEvidences: ToolEvidenceItem[];
  usageSummary: UsageSummary;
  artifacts: ArtifactItem[];
  updatedAt: number;
}

export interface TaskListResponse {
  items: TaskSnapshot[];
  nextCursor: string | null;
}

export interface CommandResponse {
  requestId: string;
  taskId: string;
  kind?: string;
  commandState?: string;
  state?: string;
  status?: string;
  displayStatus?: string;
  revision?: number;
  resultRef?: string | null;
  replayed?: boolean;
  snapshotUrl?: string;
  createdAt?: number;
  updatedAt?: number;
}

export interface ApiErrorBody {
  code?: string;
  error?: string;
  stage?: string;
  currentRevision?: number;
  snapshotUrl?: string;
  requestId?: string;
  commandQueryUrl?: string;
  retriable?: boolean;
  [key: string]: unknown;
}

export interface StreamEventPayload {
  eventId?: string;
  taskId?: string;
  eventType?: string;
  logicalMessageId?: string | null;
  messageVersion?: number | null;
  payload?: Record<string, unknown>;
  occurredAt?: number;
  clientCursor?: string;
  snapshot?: TaskSnapshot;
  snapshotUrl?: string;
  reason?: string;
  [key: string]: unknown;
}

export interface ClientStreamEvent {
  eventId: string;
  eventType: string;
  logicalMessageId: string | null;
  messageVersion: number | null;
  clientCursor?: string;
  occurredAt?: number;
  payload: Record<string, unknown>;
  raw?: StreamEventPayload;
}

export interface ToolActivity {
  key: string;
  toolCallId: string | null;
  name: string;
  state: string;
  summary: string;
  durationMs: number | null;
  updatedAt: number;
}

export type StreamConnectionMode = 'idle' | 'connecting' | 'connected' | 'reconnecting' | 'degraded' | 'closed';

export interface StreamConnectionState {
  mode: StreamConnectionMode;
  degraded: boolean;
  consecutiveErrors: number;
  label: string;
}
