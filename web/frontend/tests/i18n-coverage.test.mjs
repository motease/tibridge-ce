// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile, readdir } from 'node:fs/promises';
import { join, posix } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import { parse } from 'vue/compiler-sfc';

const root = fileURLToPath(new URL('..', import.meta.url));

async function load(path) {
  const source = await readFile(join(root, path), 'utf8');
  const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
  return import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);
}

const { createTranslator, hasHan } = await load('src/i18n/translate.ts');
const { default: en } = await load('src/i18n/en.ts');
const translator = createTranslator(en);

// Generated SQL scripts are shown in <pre> blocks the DOM translator skips, so
// what DBAs copy, download and preview stays identical.
const untranslated = /\/sync\/(oracle|mysql|mssql)-grant-script\.ts$/;
const sqlLine = /^(--|PRINT |IF |INSERT |UPDATE |SET |SELECT |CONCAT\(|IF\(|N'|'|\+ CASE|\|\| CASE|c_[a-z]+ CONSTANT|DBMS_OUTPUT|check_fix|BEGIN|END)/;

function collect(text, file, found) {
  const flat = text.replace(/\s+/g, ' ').trim();
  if (!hasHan(flat) || sqlLine.test(flat)) return;
  if (!found.has(flat)) found.set(flat, file);
}

function scanScript(code, file, found) {
  const source = ts.createSourceFile('x.ts', code, ts.ScriptTarget.Latest, true);
  const visit = node => {
    if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) {
      node.text.split('\n').forEach(line => collect(line, file, found));
    } else if (ts.isTemplateExpression(node)) {
      let text = node.head.text;
      node.templateSpans.forEach((span, index) => { text += `{${index}}` + span.literal.text; });
      // one sentence spread over lines stays one key: placeholders number across it
      collect(text, file, found);
      node.templateSpans.forEach(span => visit(span.expression));
      return;
    } else if (ts.isRegularExpressionLiteral(node) || ts.isCallExpression(node) && /\.(includes|startsWith|endsWith|test|match|replace)$/.test(node.expression.getText())) {
      // patterns that recognize backend text are inputs, not display text
      if (ts.isCallExpression(node)) node.arguments.slice(1).forEach(visit);
      return;
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
}

function scanTemplate(node, file, found, skipped = false) {
  const skip = skipped || ['pre', 'code', 'textarea'].includes(node.tag) || node.props?.some(prop => prop.type === 6 && prop.name === 'translate' && prop.value?.content === 'no');
  for (const prop of node.props ?? []) {
    if (prop.type === 6 && prop.value && !skip) collect(prop.value.content, file, found);
    if (prop.type === 7 && prop.exp && !skip) scanScript(prop.exp.content, file, found);
  }
  if (!node.children) return;
  // Vue renders adjacent text and {{ }} as one DOM text node
  let run = [];
  const flush = () => {
    if (!skip) {
      if (run.some(child => child.type === 5) && run.some(child => child.type === 2 && hasHan(child.content))) {
        let index = 0;
        collect(run.map(child => child.type === 2 ? child.content : `{${index++}}`).join(''), file, found);
      } else {
        run.filter(child => child.type === 2).forEach(child => collect(child.content, file, found));
      }
      run.filter(child => child.type === 5).forEach(child => scanScript(child.content.content, file, found));
    }
    run = [];
  };
  for (const child of node.children) {
    if (child.type === 2 || child.type === 5) run.push(child);
    else if (child.type !== 3) {
      flush();
      scanTemplate(child, file, found, skip);
    }
  }
  flush();
}

async function sourceFiles(directory) {
  const entries = await readdir(join(root, directory), { withFileTypes: true });
  const nested = await Promise.all(entries.map(entry => entry.isDirectory() ? sourceFiles(posix.join(directory, entry.name)) : [posix.join(directory, entry.name)]));
  return nested.flat().filter(file => /\.(ts|vue)$/.test(file) && !file.includes('/i18n/'));
}

test('every Chinese UI text has an English translation', async () => {
  const found = new Map();
  for (const file of await sourceFiles('src')) {
    if (untranslated.test(file)) continue;
    const code = await readFile(join(root, file), 'utf8');
    if (file.endsWith('.ts')) {
      scanScript(code, file, found);
      continue;
    }
    const { descriptor } = parse(code);
    for (const block of [descriptor.script, descriptor.scriptSetup]) if (block) scanScript(block.content, file, found);
    if (descriptor.template) scanTemplate(descriptor.template.ast, file, found);
  }
  const missing = [...found].filter(([text]) => !translator.has(text)).map(([text, file]) => `${file}: ${text}`);
  assert.deepEqual(missing, [], `add these to src/i18n/en.ts:\n${missing.join('\n')}`);
});

test('templates translate their placeholders and keep their order', () => {
  const { translate } = createTranslator({
    '共 {0} 个任务 · 显示 {1}–{2} 项': '{0} tasks · showing {1}–{2}',
    '{0} 已关闭定时校验': '{0} scheduled validation disabled',
    '源库': 'Source',
    '{0} 行数': '{0} rows',
  });
  assert.equal(translate('共 12 个任务 · 显示 1–10 项'), '12 tasks · showing 1–10');
  assert.equal(translate('  订单同步 已关闭定时校验 '), '  订单同步 scheduled validation disabled ');
  assert.equal(translate('源库 行数'), 'Source rows');
});

test('composed sentences translate only when every piece is known', () => {
  const { translate } = createTranslator({ '任务已删除': 'Task deleted', '请稍后重试': 'Please try again later' });
  assert.equal(translate('任务已删除。请稍后重试。'), 'Task deleted. Please try again later.');
  assert.equal(translate('任务已删除。未知的说明。'), '任务已删除。未知的说明。');
  assert.equal(translate('plain text'), 'plain text');
});

test('dictionary values are English and keep every placeholder', () => {
  const placeholders = text => [...text.matchAll(/\{(\d+)\}/g)].map(match => match[1]).sort().join();
  for (const [key, value] of Object.entries(en)) {
    assert.equal(placeholders(value), placeholders(key), key);
    assert.equal(hasHan(value), false, key);
  }
});

test('a context key wins only inside its context', () => {
  const { translate } = createTranslator({ '关闭': 'Off', 'dialog|关闭': 'Close' });
  assert.equal(translate(' 关闭 ', 'dialog'), ' Close ');
  assert.equal(translate('关闭', 'other'), 'Off');
  assert.equal(translate('关闭'), 'Off');
});
