// Copyright 2026 TenSafe, Inc.
//
// Chinese is the source language of the console: every label, message and
// generated script is written in Chinese where it is used. An English
// dictionary keyed by that Chinese text translates it at display time, so the
// sync modules keep producing the text their tests pin down and nothing has to
// thread a locale through them.
//
// Keys are either exact text or templates whose `{0}`, `{1}` … placeholders
// stand for the `${…}` parts of a template literal. A placeholder's value is
// translated recursively, so a label nested inside a sentence is translated
// too. Keys prefixed `context|` apply only inside an element marked with
// `data-i18n-context="context"`. This module has no imports so tests can load
// it on its own.

export type Dictionary = Record<string, string>;

const HAN = /[㐀-鿿豈-﫿]/;
const PLACEHOLDER = /\{(\d+)\}/g;
const MAX_DEPTH = 4;
const CACHE_LIMIT = 5000;

interface Template {
  pattern: RegExp;
  anchor: string;
  slots: number[];
  value: string;
  weight: number;
}

export function hasHan(text: string | null | undefined): boolean {
  return !!text && HAN.test(text);
}

function collapse(text: string) {
  return text.replace(/\s+/g, ' ').trim();
}

function escapeRegExp(text: string) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function compileTemplate(key: string, value: string): Template | null {
  const literals = key.split(PLACEHOLDER).filter((_, index) => index % 2 === 0);
  if (!literals.some(hasHan)) return null;
  const slots: number[] = [];
  let source = '';
  let last = 0;
  for (const match of Array.from(key.matchAll(PLACEHOLDER))) {
    source += escapeRegExp(key.slice(last, match.index)).replace(/ /g, '\\s*');
    source += '([\\s\\S]*?)';
    slots.push(Number(match[1]));
    last = match.index! + match[0].length;
  }
  source += escapeRegExp(key.slice(last)).replace(/ /g, '\\s*');
  const anchor = literals.reduce((best, part) => part.trim().length > best.length ? part.trim() : best, '');
  return { pattern: new RegExp(`^${source}$`), anchor, slots, value, weight: literals.join('').length };
}

const SENTENCE_BREAK = /([。；！？，、：]|\n)/;
const BREAK_TEXT: Record<string, string> = { '。': '. ', '；': '; ', '！': '! ', '？': '? ', '，': ', ', '、': ', ', '：': ': ', '\n': '\n' };

export function createTranslator(dictionary: Dictionary) {
  const exact = new Map<string, string>();
  const templates: Template[] = [];
  for (const [key, value] of Object.entries(dictionary)) {
    if (!value) continue;
    if (/\{\d+\}/.test(key)) {
      const template = compileTemplate(collapse(key), value);
      if (template) templates.push(template);
    } else {
      exact.set(key, value);
      exact.set(collapse(key), value);
    }
  }
  // the most specific template wins: "已同步 {0} 行" before "{0} 行"
  templates.sort((left, right) => right.weight - left.weight);
  // single characters would turn unknown sentences into word salad
  const glossary = Array.from(exact.keys()).filter(key => key.length >= 2 && key.length <= 12 && !/[\s|]/.test(key)).sort((left, right) => right.length - left.length);
  const cache = new Map<string, string>();

  function direct(text: string, depth: number): string | undefined {
    const hit = exact.get(text) ?? exact.get(collapse(text));
    if (hit !== undefined) return hit;
    const flat = collapse(text);
    for (const template of templates) {
      if (!flat.includes(template.anchor)) continue;
      const match = template.pattern.exec(flat);
      if (!match) continue;
      const values = new Map<number, string>();
      template.slots.forEach((slot, index) => values.set(slot, translateText(match[index + 1], depth + 1)));
      return template.value.replace(PLACEHOLDER, (whole, slot) => values.get(Number(slot)) ?? whole);
    }
    return undefined;
  }

  // Composed sentences ("A，B。") translate piece by piece when no key holds
  // the whole. A piece that still has Chinese leaves the text untouched: a
  // half translated sentence reads worse than the original.
  function bySentence(text: string, depth: number): string | undefined {
    const parts = text.split(SENTENCE_BREAK);
    if (parts.length < 3) return undefined;
    let output = '';
    for (let index = 0; index < parts.length; index += 1) {
      const part = parts[index];
      if (index % 2 === 1) {
        output += BREAK_TEXT[part] ?? part;
        continue;
      }
      if (!hasHan(part)) {
        output += part.trim() ? part : '';
        continue;
      }
      const lead = /^\s*/.exec(part)![0];
      const translated = direct(part.trim(), depth + 1)
        ?? (parts[index + 1] ? direct(part.trim() + parts[index + 1], depth + 1)?.replace(/[.;!?,:]\s*$/, '') : undefined)
        ?? byGlossary(part.trim());
      if (translated === undefined) return undefined;
      output += (index > 0 && parts[index - 1] === '\n' ? lead : '') + translated;
    }
    return output.replace(/[ \t]+\n/g, '\n').replace(/ {2,}/g, ' ').replace(/\s+([.;!?,:])(?=\s|$)/g, '$1').trimEnd();
  }

  function byGlossary(text: string): string | undefined {
    let output = text;
    for (const term of glossary) {
      if (!output.includes(term)) continue;
      output = output.split(term).join(` ${exact.get(term)} `);
      if (!hasHan(output)) break;
    }
    if (hasHan(output)) return undefined;
    return output.replace(/\s{2,}/g, ' ').replace(/\s+([,.;:!?)\]])/g, '$1').replace(/([([])\s+/g, '$1').trim();
  }

  function translateText(text: string, depth = 0): string {
    if (!hasHan(text) || depth > MAX_DEPTH) return text;
    const cached = cache.get(text);
    if (cached !== undefined) return cached;
    const [, lead, core, trail] = /^(\s*)([\s\S]*?)(\s*)$/.exec(text)!;
    let result = direct(core, depth);
    if (result === undefined && core.includes('\n')) {
      const lines = core.split('\n').map(line => translateText(line, depth + 1));
      result = lines.join('\n');
    }
    if (result === undefined) result = bySentence(core, depth);
    if (result === undefined) result = byGlossary(core);
    const output = result === undefined ? text : lead + result + trail;
    if (cache.size >= CACHE_LIMIT) cache.clear();
    cache.set(text, output);
    return output;
  }

  // A short word can mean different things: "关闭" is "Off" in a select but
  // "Close" on a dialog button. Elements name a context and the
  // `context|text` key wins over the plain one.
  function translate(text: string, context?: string | null) {
    if (context && hasHan(text)) {
      const [, lead, core, trail] = /^(\s*)([\s\S]*?)(\s*)$/.exec(text)!;
      const hit = exact.get(`${context}|${core}`);
      if (hit !== undefined) return lead + hit + trail;
    }
    return translateText(text);
  }

  return { translate, has: (text: string) => !hasHan(translateText(text)) };
}
