import { createSSRApp, h } from 'vue';
import { renderToString } from 'vue/server-renderer';
import { describe, expect, it } from 'vitest';
import ExecutionPane from '../components/ExecutionPane.vue';
import DiagnosticsPane from '../components/DiagnosticsPane.vue';
import TaskListPane from '../components/TaskListPane.vue';
import { shouldShowThresholdForm } from '../utils/view';
import { parseReportSummary } from '../utils/reportSummary';
import type { TaskSnapshot } from '../types/api';

function snapshotOf(overrides: Partial<TaskSnapshot> = {}): TaskSnapshot {
  return {
    taskId: 'task-ui-1',
    batchId: 'B01',
    dataVersion: 'v1',
    definitionVersion: 'def-2026.1',
    inputRevision: 'input-r1',
    revision: 7,
    turnId: 'turn-abc',
    executionState: 'WAITING',
    blockReason: 'AUTO_TOOL',
    deliveryState: 'NOT_READY',
    displayStatus: 'WAITING_AUTO_TOOL',
    displayLabel: '等待自动结果',
    allowedActions: ['cancel'],
    clientCursor: 'ap1.cursor.opaque',
    pendingInteraction: null,
    confirmedThreshold: null,
    planSynchronized: true,
    planSyncWarning: null,
    supplements: [],
    messages: [],
    toolEvidences: [],
    usageSummary: { totalInputTokens: null, totalOutputTokens: null, knownCallCount: 0, unknownCallCount: 1, usageStatus: 'UNKNOWN' },
    artifacts: [],
    updatedAt: 1700000000000,
    ...overrides
  };
}

async function renderPane(component: object, props: Record<string, unknown>): Promise<string> {
  const app = createSSRApp({ render: () => h(component, props) });
  return renderToString(app);
}

describe('P1 三栏工作页 UI 契约', () => {
  it('框架普通 WAITING（无 USER_INPUT / 无 pendingInteraction）不展示阈值表单', async () => {
    const bareWaiting = snapshotOf({
      displayStatus: 'NEEDS_RECONCILIATION',
      executionState: 'WAITING',
      blockReason: 'NONE',
      pendingInteraction: null
    });
    expect(shouldShowThresholdForm(bareWaiting)).toBe(false);
    const html = await renderPane(ExecutionPane, { snapshot: bareWaiting });
    expect(html).not.toContain('data-testid="threshold-form"');
    expect(html).not.toContain('绝对偏差超过多少计为异常？');
    expect(html).not.toContain('确认阈值</button>');

    // Even if a test fixture sets non-WAITING_INPUT status with interaction, it must NOT render.
    const wrongStatus = snapshotOf({
      displayStatus: 'WAITING_AUTO_TOOL',
      blockReason: 'AUTO_TOOL',
      pendingInteraction: { id: 'i-x', field: 'threshold' }
    });
    const html2 = await renderPane(ExecutionPane, { snapshot: wrongStatus });
    expect(html2).not.toContain('data-testid="threshold-form"');
  });

  it('WAITING_INPUT + pendingInteraction 展示固定问题阈值表单与动作栏', async () => {
    const waitingInput = snapshotOf({
      displayStatus: 'WAITING_INPUT',
      displayLabel: '等待回答',
      executionState: 'WAITING',
      blockReason: 'USER_INPUT',
      pendingInteraction: { id: 'i-threshold-1', kind: 'number', field: 'threshold', min: 0, max: 10000 },
      allowedActions: ['answer', 'cancel']
    });
    const html = await renderPane(ExecutionPane, { snapshot: waitingInput });
    expect(html).toContain('data-testid="threshold-form"');
    expect(html).toContain('绝对偏差超过多少计为异常？');
    expect(html).toContain('确认阈值');
    // Cancel allowed, resume NOT allowed in WAITING_INPUT
    expect(html).toContain('取消');
    expect(html).not.toContain('>继续</button>');
  });

  it('补充说明状态 APPLIED / SUBMITTED / NOT_APPLIED 如实展示，非运行中禁用补充提交', async () => {
    const snap = snapshotOf({
      displayStatus: 'RUNNING',
      executionState: 'RUNNING',
      blockReason: 'NONE',
      allowedActions: ['pause', 'cancel', 'appendInput'],
      supplements: [
        { requestId: 'req-s1', text: '请注意核对偏差方向', state: 'APPLIED', reason: null, updatedAt: 1700000001000 },
        { requestId: 'req-s2', text: '稍后核对第二批', state: 'NOT_APPLIED', reason: 'Turn 已进入收尾阶段', updatedAt: 1700000002000 },
        { requestId: 'req-s3', text: '排队中的说明', state: 'SUBMITTED', reason: null, updatedAt: 1700000003000 }
      ]
    });
    const html = await renderPane(ExecutionPane, { snapshot: snap });
    expect(html).toContain('已应用 (APPLIED)');
    expect(html).toContain('未应用 (NOT_APPLIED)');
    expect(html).toContain('已提交 (SUBMITTED)');
    expect(html).toContain('Turn 已进入收尾阶段');
    expect(html).toContain('仅追加说明，不可修改批次或已确认阈值');

    const paused = snapshotOf({ displayStatus: 'PAUSED', displayLabel: '已暂停', allowedActions: ['resume', 'cancel'] });
    const htmlPaused = await renderPane(ExecutionPane, { snapshot: paused });
    expect(htmlPaused).toMatch(/<button[^>]*data-testid="append-input-btn"[^>]*>/);
    const btnTag = htmlPaused.match(/<button[^>]*data-testid="append-input-btn"[^>]*>/)![0];
    expect(btnTag).toContain('disabled');
    expect(htmlPaused).toContain('已暂停');
  });

  it('planSynchronized=false 时醒目展示 planSyncWarning，诊断区默认折叠且展开不泄露凭据/框架游标', async () => {
    const snap = snapshotOf({
      displayStatus: 'COMPLETED',
      displayLabel: '已完成',
      executionState: 'SUCCEEDED',
      deliveryState: 'DELIVERED',
      planSynchronized: false,
      planSyncWarning: '任务已完成，计划状态未同步',
      allowedActions: ['read-report'],
      clientCursor: 'ap1.client.cursor.secret-ish',
      artifacts: [{
        artifactId: 'art-1',
        kind: 'MARKDOWN_REPORT',
        digest: 'a'.repeat(64),
        size: 1234,
        state: 'PUBLISHED',
        createdAt: 1700000005000
      }]
    });
    const html = await renderPane(DiagnosticsPane, {
      snapshot: snap,
      initialDiagnosticsOpen: true,
      tools: [{ key: 't1', toolCallId: 'tc-1', name: 'check_batch', state: 'SUCCESS', summary: '正常摘要 session-events.framework.cursor', durationMs: 120, updatedAt: 1 }]
    });
    expect(html).toContain('data-testid="plan-sync-warning"');
    expect(html).toContain('任务已完成，计划状态未同步');
    expect(html).toContain('下载 Markdown 报告');
    expect(html).toContain('aaaaaaaa');
    expect(html).toContain('data-testid="diagnostics-body"');
    expect(html).not.toContain('ap1.client.cursor.secret-ish');
    expect(html).not.toContain('session-events.');
    expect(html).not.toContain('csrfToken');
    expect(html).not.toContain('AP_P1_SID');
    // Default collapsed
    const htmlCollapsed = await renderPane(DiagnosticsPane, { snapshot: snap });
    expect(htmlCollapsed).not.toContain('data-testid="diagnostics-body"');
  });

  it('左栏高亮待回答/待核对并提供新建表单（区别于补充说明）', async () => {
    const items = [
      snapshotOf({ taskId: 't-wait', displayStatus: 'WAITING_INPUT', displayLabel: '等待回答' }),
      snapshotOf({ taskId: 't-run', displayStatus: 'RUNNING', displayLabel: '执行中' })
    ];
    const html = await renderPane(TaskListPane, { tasks: items, selectedTaskId: 't-wait' });
    expect(html).toContain('新建核对任务');
    expect(html).toContain('需要你的回答');
    expect(html).toContain('data-task-id="t-wait"');
  });

  it('报告摘要解析准确还原异常证据表中的记录 ID、计划、实际与偏差', () => {
    const md = [
      '# AgentPannel P1 核对报告',
      '- threshold: 2',
      '- thresholdSource: CONFIRMED_INTERACTION',
      '- 核对规则: `abs(actual - expected) > threshold`',
      '- 扫描总数: 4 条',
      '- 异常总数: 2 条',
      '- evidenceRef: ev-b01-123',
      '## 异常明细清单',
      '| 记录 ID | 计划数量 | 实际数量 | 绝对偏差 | 方向 |',
      '|---|---|---|---|---|',
      '| R03 | 76 | 80 | 4 | 偏低 |',
      '| R04 | 53 | 50 | 3 | 偏高 |'
    ].join('\n');
    const parsed = parseReportSummary(md);
    expect(parsed.threshold).toBe(2);
    expect(parsed.scannedCount).toBe(4);
    expect(parsed.anomalyCount).toBe(2);
    expect(parsed.anomalies).toHaveLength(2);
    expect(parsed.anomalies[0]).toMatchObject({ recordId: 'R03', expected: '76', actual: '80', difference: '4', evidenceRef: 'ev-b01-123' });
  });

  it('工具卡片按 toolCallId 合并快照证据与 SSE 活动，展示真实工具名与核对指标且不重复', async () => {
    const snap = snapshotOf({
      toolEvidences: [{
        toolCallId: 'call-check-1',
        name: 'check_batch',
        batchVersion: 'v1',
        threshold: 2,
        scannedCount: 4,
        anomalyCount: 2,
        anomalyIds: ['R03', 'R04'],
        counts: { scannedCount: 4, anomalyCount: 2 },
        createdAt: 1700000001000
      }]
    });
    const html = await renderPane(ExecutionPane, {
      snapshot: snap,
      tools: [{
        key: 'call-check-1', toolCallId: 'call-check-1', name: 'check_batch', state: 'SUCCESS',
        summary: '状态更新', durationMs: 45, updatedAt: 1700000001100
      }]
    });
    const cardCount = (html.match(/class="tool-card"/g) || []).length;
    expect(cardCount).toBe(1);
    expect(html).toContain('阈值 2，扫描 4 条，异常 2 条');
    expect(html).toContain('批次 v1');
  });
});
