// Copyright 2026 TenSafe, Inc.
const systemTimeZone = Intl.DateTimeFormat().resolvedOptions().timeZone;

const dateTimeOptions: Intl.DateTimeFormatOptions = {
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
};
const systemDateTimeFormatter = new Intl.DateTimeFormat('zh-CN', { ...dateTimeOptions, timeZone: systemTimeZone });

export function formatSystemTime(value?: string | null, fallback = '—') {
  if (!value) return fallback;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : systemDateTimeFormatter.format(date);
}

export function formatServiceTime(value: string, timeZone: string) {
  if (!value) return '—';
  if (timeZone) {
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return value;
    try {
      return new Intl.DateTimeFormat('zh-CN', { ...dateTimeOptions, timeZone }).format(date);
    } catch (error) {
      if (!(error instanceof RangeError)) throw error;
      // A server can report "Local", which Intl cannot resolve on the client.
    }
  }
  return value.replace('T', ' ');
}
