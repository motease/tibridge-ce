// Copyright 2026 TenSafe, Inc.
// The policies of a new synchronization task that depend on how it captures
// changes: a watermark task isolates no object, and follows structure
// changes only once the log capture took it over (hybrid). The form keeps them across engine and mode switches, so they are
// normalized after every switch and derived again when the task is
// submitted, whatever hidden field a previous switch left.

export type CaptureMode = 'log' | 'watermark' | 'hybrid' | 'snapshot';
export type ObjectFailurePolicy = 'stop' | 'isolate';
export type SchemaRecovery = 'off' | 'follow';

export interface CapturePolicyForm {
  engine: string;
  captureMode: CaptureMode;
  objectFailurePolicy: ObjectFailurePolicy;
  schemaRecovery: SchemaRecovery;
}

export function orderedCommitDisabledReason(
  form: CapturePolicyForm & { targetEngine: string },
  tableCount: number,
  ready?: boolean,
): string {
  if (form.engine !== 'postgres' || form.targetEngine !== 'tidb') return '仅适用于 PostgreSQL 到 TiDB。';
  if (form.captureMode !== 'log') return '请选择全量接增量模式。';
  if (tableCount !== 1) return '仅支持单表任务，请选择一张普通表。';
  if (form.schemaRecovery === 'follow') return '请先在上一步将结构恢复策略设为“停止并等待人工确认”。';
  if (ready === false) return '当前引擎不支持按源端事务顺序提交，请升级引擎。';
  if (!ready) return '尚未确认引擎支持，请重新检测。';
  return '';
}

// normalizeCapturePolicies applies the constraints of the capture mode to
// the form.
export function normalizeCapturePolicies(form: CapturePolicyForm): void {
  if (form.captureMode !== 'log' || form.engine !== 'oracle') {
    form.objectFailurePolicy = 'stop';
  }
  if (!followsSchema(form)) {
    form.schemaRecovery = 'off';
  }
}

// submittedPolicies are the policies a new task is created with.
export function submittedPolicies(form: CapturePolicyForm): { objectFailurePolicy: ObjectFailurePolicy; schemaRecovery: SchemaRecovery } {
  const watermark = form.captureMode !== 'log';
  return {
    objectFailurePolicy: form.engine === 'oracle' && !watermark ? form.objectFailurePolicy : 'stop',
    schemaRecovery: followsSchema(form) ? form.schemaRecovery : 'off',
  };
}

// followsSchema tells whether a task captured so may follow structure
// changes: a log capture, or a watermark one the log capture takes over.
function followsSchema(form: CapturePolicyForm): boolean {
  return form.engine !== 'tidb' && (form.captureMode === 'log' || form.captureMode === 'hybrid');
}

// resetCapturePolicies sets the policies a new task starts with.
export function resetCapturePolicies(form: CapturePolicyForm): void {
  form.captureMode = 'log';
  form.objectFailurePolicy = 'stop';
  form.schemaRecovery = 'off';
}
