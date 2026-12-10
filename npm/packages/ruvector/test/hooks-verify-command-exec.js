#!/usr/bin/env node
/**
 * `ruvector hooks verify` check 3 ("Command execution") runs the CLI's own `hooks stats` with the running
 * node and this file, not `npx ruvector`. Before: it ran `npx ruvector hooks stats` with a 5 s timeout, which
 * fails whenever npx cannot resolve a `ruvector` binary quickly (no global install, a cold npx cache, a
 * pinned fork build run by path) even though the CLI works: a permanent "Commands failed to execute".
 * Here PATH holds only an `npx` that always fails, so the old check fails and the fixed one passes.
 */
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawnSync } = require('child_process');

const CLI = path.join(__dirname, '..', 'bin', 'cli.js');
const work = fs.mkdtempSync(path.join(os.tmpdir(), 'ruvector-verify-exec-'));
const shims = path.join(work, 'shims');
fs.mkdirSync(shims);
fs.mkdirSync(path.join(work, '.claude'));
fs.mkdirSync(path.join(work, '.ruvector'));
fs.writeFileSync(path.join(work, '.claude', 'settings.json'), '{}');
fs.writeFileSync(path.join(shims, 'npx'), '#!/bin/sh\necho "npx: could not determine executable to run" >&2\nexit 1\n', { mode: 0o755 });
const run = () => spawnSync(process.execPath, [CLI, 'hooks', 'verify'], {
  cwd: work, encoding: 'utf8',
  env: { PATH: shims + path.delimiter + '/usr/bin:/bin', HOME: work, NO_COLOR: '1' },
}).stdout;

try {
  const out = run();
  assert.match(out, /✓ Command execution: Hooks commands work/, out);
  assert.doesNotMatch(out, /Commands failed to execute/, out);
  console.log('hooks-verify-command-exec: ok');
} finally {
  fs.rmSync(work, { recursive: true, force: true });
}
