<script lang="ts" setup>
import { reactive, watch } from 'vue';
import type { TaskSnapshot } from '../types/api';
import { formatTime } from '../utils/view';

export interface CreateTaskDraft {
  batchId: string;
  goal: string;
  thresholdText: string | number;
}

const props = defineProps<{
  tasks: TaskSnapshot[];
  selectedTaskId: string | null;
  loading?: boolean;
  creating?: boolean;
  error?: string | null;
  createError?: string | null;
  draftSeed?: CreateTaskDraft | null;
}>();

const emit = defineEmits<{
  select: [taskId: string];
  refresh: [];
  create: [payload: { batchId: string; goal: string; threshold: number | null }];
}>();

const form = reactive<CreateTaskDraft>({
  batchId: 'B01',
  goal: '核对 B01，生成异常清单',
  thresholdText: ''
});

const localError = reactive<{ value: string | null }>({ value: null });

watch(
  () => props.draftSeed,
  seed => {
    if (seed) {
      form.batchId = seed.batchId;
      form.goal = seed.goal;
      form.thresholdText = seed.thresholdText;
      localError.value = null;
    }
  }
);

function onBatchChange(): void {
  if (!form.goal || form.goal.startsWith('核对 B01') || form.goal.startsWith('核对 ')) {
    form.goal = `核对 ${form.batchId || 'B01'}，生成异常清单`;
  }
}

function submitCreate(): void {
  localError.value = null;
  const batchId = String(form.batchId ?? '').trim();
  const goal = String(form.goal ?? '').trim();
  const thresholdTextRaw = String(form.thresholdText ?? '').trim();
  if (!batchId) {
    localError.value = '批次编号不能为空';
    return;
  }
  if (!goal) {
    localError.value = '任务目标不能为空';
    return;
  }
  let threshold: number | null = null;
  if (thresholdTextRaw !== '') {
    const value = Number(thresholdTextRaw);
    if (!Number.isInteger(value) || value < 0 || value > 10000) {
      localError.value = '阈值必须为 0..10000 的整数；留空则进入缺阈值确认流程';
      return;
    }
    threshold = value;
  }
  emit('create', {
    batchId,
    goal,
    threshold
  });
}

function isAttention(item: TaskSnapshot): boolean {
  return item.displayStatus === 'WAITING_INPUT'
    || item.displayStatus === 'NEEDS_RECONCILIATION'
    || item.displayStatus === 'DEFINITION_MISSING';
}
</script>

<template>
  <aside class="pane task-list-pane" data-testid="task-list-pane">
    <div class="pane-header">
      <div>
        <h2>任务列表</h2>
        <p class="pane-subtitle">待回答与待核对置顶 · 最近活动倒序</p>
      </div>
      <button type="button" class="btn btn-ghost btn-sm" :disabled="loading" @click="emit('refresh')">
        {{ loading ? '刷新中…' : '刷新' }}
      </button>
    </div>

    <p v-if="error" class="inline-alert alert-error" data-testid="task-list-error">{{ error }}</p>

    <div class="task-items" role="list">
      <button
        v-for="item in tasks"
        :key="item.taskId"
        type="button"
        class="task-item"
        :class="{ active: item.taskId === selectedTaskId, attention: isAttention(item) }"
        :data-task-id="item.taskId"
        :data-display-status="item.displayStatus"
        @click="emit('select', item.taskId)"
      >
        <div class="task-item-top">
          <strong class="task-batch">{{ item.batchId }} <span class="muted">/ {{ item.dataVersion }}</span></strong>
          <span class="status-badge" :class="`status-${item.displayStatus.toLowerCase()}`">{{ item.displayLabel }}</span>
        </div>
        <div v-if="isAttention(item)" class="attention-flag">
          {{ item.displayStatus === 'WAITING_INPUT' ? '● 需要你的回答' : '● 需要人工核对' }}
        </div>
        <div class="task-item-meta">
          <span class="mono">{{ item.taskId }}</span>
        </div>
        <div class="task-item-meta">更新于 {{ formatTime(item.updatedAt) }}</div>
      </button>
      <p v-if="!tasks.length && !loading" class="empty-hint">当前尚无核对任务，可在下方创建第一个任务。</p>
    </div>

    <section class="create-section" data-testid="create-task-section">
      <h3>新建核对任务</h3>
      <p class="hint">创建全新任务与 Turn。改条件重跑旧任务时也在这里发起。</p>
      <form @submit.prevent="submitCreate">
        <label class="field-label">
          批次编号 (batchId)
          <input v-model="form.batchId" type="text" class="input" placeholder="B01" @change="onBatchChange" />
        </label>
        <label class="field-label">
          任务目标 (goal)
          <textarea v-model="form.goal" class="input textarea" rows="2"></textarea>
        </label>
        <label class="field-label">
          阈值 threshold（可选，整数 0..10000）
          <input
            v-model="form.thresholdText"
            type="number"
            min="0"
            max="10000"
            step="1"
            class="input"
            placeholder="留空则由任务向你确认"
          />
        </label>
        <p class="hint">留空阈值：创建后任务进入“等待回答”，由你确认绝对偏差阈值。</p>
        <p v-if="localError.value || createError" class="inline-alert alert-error" data-testid="create-error">
          {{ localError.value || createError }}
        </p>
        <button type="submit" class="btn btn-primary btn-block" :disabled="creating">
          {{ creating ? '正在提交…' : '新建核对任务' }}
        </button>
      </form>
    </section>
  </aside>
</template>
