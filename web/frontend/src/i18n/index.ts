// Copyright 2026 TenSafe, Inc.
import { ref, watch } from 'vue';
import en from './en';
import { createTranslator, hasHan } from './translate';

export type Locale = 'zh-CN' | 'en';

export const localeOptions: Array<{ id: Locale; label: string; short: string }> = [
  { id: 'zh-CN', label: '简体中文', short: '中' },
  { id: 'en', label: 'English', short: 'EN' },
];

const storageKey = 'tibridge.locale';
const translator = createTranslator(en);

function initialLocale(): Locale {
  try {
    const saved = window.localStorage.getItem(storageKey);
    if (saved === 'en' || saved === 'zh-CN') return saved;
  } catch {
    // storage may be blocked; fall through to the default
  }
  return 'zh-CN';
}

export const locale = ref<Locale>(initialLocale());

export function setLocale(next: Locale) {
  locale.value = next;
  try {
    window.localStorage.setItem(storageKey, next);
  } catch {
    // the choice still applies to this page
  }
}

/** Translates Chinese source text for the current locale; reactive in templates and computeds. */
export function t(text: string): string {
  return locale.value === 'en' ? translator.translate(text) : text;
}

/** BCP 47 tag for Intl formatters. */
export function intlLocale(): string {
  return locale.value === 'en' ? 'en-GB' : 'zh-CN';
}

// Rendered text is translated in the DOM. Every text node and labelled
// attribute that Vue writes is swapped for its English form and remembered,
// so switching back restores the exact Chinese and a later Vue update (which
// writes fresh Chinese) is translated again. Form fields, `<pre>`/`<code>`
// blocks and anything inside `[translate="no"]` are left alone: they hold user
// data, generated SQL and logs, which must read the same as what is copied or
// downloaded.

const ATTRIBUTES = ['title', 'placeholder', 'aria-label', 'alt', 'data-mobile-label'];
const SKIP_TAGS = new Set(['SCRIPT', 'STYLE', 'TEXTAREA', 'INPUT', 'NOSCRIPT', 'PRE', 'CODE']);

interface Swap {
  source: string;
  output: string;
}

const textSwaps = new WeakMap<Node, Swap>();
const attributeSwaps = new WeakMap<Element, Map<string, Swap>>();

function skipped(element: Element | null) {
  for (let current = element; current; current = current.parentElement) {
    if (SKIP_TAGS.has(current.tagName) || current.getAttribute('translate') === 'no') return true;
  }
  return false;
}

function swapText(node: Node) {
  const value = node.nodeValue ?? '';
  const swap = textSwaps.get(node);
  if (swap && value === swap.output) {
    if (locale.value !== 'en') node.nodeValue = swap.source;
    else return;
  }
  textSwaps.delete(node);
  if (locale.value !== 'en' || !hasHan(value) || skipped(node.parentElement)) return;
  const output = translator.translate(value, node.parentElement?.closest('[data-i18n-context]')?.getAttribute('data-i18n-context'));
  if (output === value) return;
  textSwaps.set(node, { source: value, output });
  node.nodeValue = output;
}

function swapAttribute(element: Element, name: string) {
  const value = element.getAttribute(name);
  let swaps = attributeSwaps.get(element);
  const swap = swaps?.get(name);
  if (swap && value === swap.output) {
    if (locale.value !== 'en') element.setAttribute(name, swap.source);
    else return;
  }
  swaps?.delete(name);
  // form fields keep their value but their placeholder is still a label
  if (value === null || locale.value !== 'en' || !hasHan(value) || element.getAttribute('translate') === 'no' || skipped(element.parentElement)) return;
  const output = translator.translate(value);
  if (output === value) return;
  if (!swaps) attributeSwaps.set(element, swaps = new Map());
  swaps.set(name, { source: value, output });
  element.setAttribute(name, output);
}

function swapTree(root: Node) {
  if (root.nodeType === Node.TEXT_NODE) {
    swapText(root);
    return;
  }
  if (root.nodeType !== Node.ELEMENT_NODE && root.nodeType !== Node.DOCUMENT_NODE) return;
  if (root.nodeType === Node.ELEMENT_NODE) {
    const element = root as Element;
    for (const name of ATTRIBUTES) if (element.hasAttribute(name)) swapAttribute(element, name);
    if (SKIP_TAGS.has(element.tagName)) return;
  }
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    if (node.nodeType === Node.TEXT_NODE) swapText(node);
    else for (const name of ATTRIBUTES) if ((node as Element).hasAttribute(name)) swapAttribute(node as Element, name);
  }
}

let installed = false;

export function installDomTranslator() {
  if (installed) return;
  installed = true;
  const observer = new MutationObserver(records => {
    if (locale.value !== 'en') return;
    for (const record of records) {
      if (record.type === 'characterData') swapText(record.target);
      else if (record.type === 'attributes') swapAttribute(record.target as Element, record.attributeName!);
      else record.addedNodes.forEach(swapTree);
    }
  });
  const options: MutationObserverInit = { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: ATTRIBUTES };
  observer.observe(document.head, options);
  observer.observe(document.body, options);
  const apply = () => {
    document.documentElement.lang = locale.value;
    swapTree(document.head);
    swapTree(document.body);
  };
  watch(locale, apply);
  apply();
}
