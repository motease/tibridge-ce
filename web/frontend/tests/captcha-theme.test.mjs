// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

const styles = await readFile(new URL('../src/styles.css', import.meta.url), 'utf8');

function rule(selector) {
  const start = styles.indexOf(`${selector} {`);
  assert.notEqual(start, -1, `missing ${selector} rule`);
  const end = styles.indexOf('\n}', start);
  assert.notEqual(end, -1, `unterminated ${selector} rule`);
  return styles.slice(start, end);
}

test('captcha refresh surface follows the active theme', () => {
  assert.match(rule('.captcha-image'), /background:\s*var\(--panel-3\)/);
  assert.doesNotMatch(rule('.captcha-image'), /#101b21/i);
  assert.match(rule(":root[data-theme='corporate-gray'] .captcha-image"), /background:\s*#ffffff/i);
});

test('the login form waits for the captcha with a neutral line and retries a failed load', async () => {
  const app = await readFile(new URL('../src/App.vue', import.meta.url), 'utf8');
  assert.match(app, /<div v-if="!captcha" class="captcha-pending"/);
  assert.match(app, /验证码加载失败，点击重试/);
  assert.match(app, /await loadCaptcha\(4\)/);
  assert.match(rule('.captcha-pending'), /background:\s*var\(--panel-3\)/);
});

test('a light theme turns the light captcha drawing dark', () => {
  assert.match(rule(":root[data-theme='corporate-gray'] .captcha-image img"), /filter:\s*invert\(1\)\s*hue-rotate\(180deg\)/);
});
