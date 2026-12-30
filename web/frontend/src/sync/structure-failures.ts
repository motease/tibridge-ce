// Copyright 2026 TenSafe, Inc.
export interface StructureFailure {
  object: string;
  reason: string;
}

function failureLabel({ object, reason }: StructureFailure): string {
  // Old tasks keep the original bootstrap wording even in incremental mode.
  if (reason.includes('secondary unique keys are outside first bootstrap scope')) return '存在额外的唯一索引';
  if (reason.includes('target generated and identity columns are outside first bootstrap scope')) return '目标表包含生成列或标识列';
  if (reason.includes('first bootstrap requires an exact numeric primary key')) return '主键不符合数值键要求';
  if (/uuid cannot hold upstream char\(36\)/i.test(reason)) return 'CHAR(36) 与目标 UUID 类型不兼容';
  if (reason.includes('incremental unique keys do not match:')) return '两端唯一键不匹配';
  if (reason.includes('incremental keys require full columns,')) return '增量同步需要完整的索引列';
  if (reason.includes('secondary unique keys require a conflict-protected incremental sink:')) return '二级唯一索引需要目标端支持冲突保护';
  if (reason.includes('incremental target requires ordinary, non-filtered unique indexes:')) return '目标端需要无筛选条件的普通唯一索引';
  if (reason.includes('incremental mode requires an exact numeric, character or binary primary key:')) return '增量主键仅支持精确数值、字符或二进制类型';
  if (reason.includes('target generated or non-overridable identity column is not writable in incremental mode:')) return '目标生成列或标识列不允许直接写入';
  // Remove only a table identifier echoed by the engine. Keep column names
  // and type details separate so distinct failures aren't folded together.
  const message = reason.replace(/^\[[^\]]+\](?:external source invalid config: TiDB bootstrap: )?/, '')
    .replace(/^SQL target table \S+ does not match the upstream table: /, '');
  const suffix = ': ' + object;
  return (message.endsWith(suffix) ? message.slice(0, -suffix.length) : message) || reason;
}

// Both task.error and Check.detail use the server's structureFailureSummary.
// If a message was truncated or has ambiguous line breaks, show it intact.
export function structureFailureReport(message?: string) {
  if (!message?.includes('结构同步失败（')) return null;
  const [heading, ...lines] = message.trim().split(/\r?\n/);
  const count = heading.match(/结构同步失败（(\d+) 项）$/);
  if (!count || !lines.length || lines.length !== Number(count[1])) return null;
  const groups = new Map<string, StructureFailure[]>();
  for (const line of lines) {
    const separator = line.indexOf('：');
    if (separator < 1 || separator === line.length - 1) return null;
    const failure = { object: line.slice(0, separator), reason: line.slice(separator + 1) };
    const label = failureLabel(failure);
    const group = groups.get(label) ?? [];
    group.push(failure);
    groups.set(label, group);
  }
  return { heading, groups: Array.from(groups, ([label, failures]) => ({ label, failures }))
    .sort((a, b) => b.failures.length - a.failures.length) };
}
