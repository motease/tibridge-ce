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
