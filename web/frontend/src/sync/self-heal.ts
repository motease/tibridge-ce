// Copyright 2026 TenSafe, Inc.
export type SelfHealMode = 'off' | 'auto' | 'legacy';

// Keep legacy tasks unchanged until the user explicitly chooses a mode.
// Hidden settings from another capture mode must never enable data repair.
export function selfHealConfig(engine: string, capture: string, mode: SelfHealMode, schema: string, interval: number) {
  const supported = engine === 'oracle' && (capture === 'log' || capture === 'hybrid');
  const effective = supported ? mode : 'off';
  return {
    self_heal_mode: engine === 'oracle' ? effective : undefined,
    self_heal_interval_minutes: effective === 'auto' || schema === 'follow' && (engine !== 'oracle' || effective !== 'off') ? interval || 0 : 0,
  };
}
