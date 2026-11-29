/**
 * End-to-end local verification, fully deterministic (fixed seed).
 *
 * Scenario coverage:
 *   1. fixture sanity: >=1 MiB incompressible initial large values;
 *   2. batched gating with per-instance fold ("later release wins");
 *   3. pause blocks later batches, resume allows them; already-gated
 *      batches keep delivering while paused;
 *   4. withdraw removes only that release's effects;
 *   5. config reads work while an instance is disconnected and each read
 *      is one complete versioned configuration;
 *   6. a late/rollback delivery is rejected by the instance;
 *   7. 103 target changes while disconnected, then reconnect: the full
 *      target converges with <=32 KiB of bidirectional application bytes;
 *   8. final state: every large value restored, exactly 1-4 real short diffs;
 *   9. SIGKILL recovery of both server and an instance;
 *  10. readable batch progress and per-instance config checks throughout.
 *
 * svc-c is deliberately kept at version 0 until phase 7 so the disconnect
 * scenario is clean: its reconnect baseline is the untouched initial config.
 *
 * Exits non-zero on any failed check. Designed to finish within 80 seconds.
 */
import { ChildProcess, spawn } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import {
  BatchProgress,
  Config,
  ConfigOp,
  ProgressResponse,
  ReadConfigResponse,
} from './protocol';
import { callServer } from './control-client';
import { buildFixtures, FIXTURE_SEED, INSTANCE_IDS } from './fixtures';
import { digestConfig, ensureDir, readJsonFile } from './util';

const HOST = '127.0.0.1';
const PORT = 7817;
const ROOT = path.resolve(process.cwd(), 'verify-run');
const SERVER_DIR = path.join(ROOT, 'server');
const INSTANCE_DIR = path.join(ROOT, 'instances');
const SERVER_ENTRY = path.join(__dirname, 'server-main.js');
const INSTANCE_ENTRY = path.join(__dirname, 'instance-main.js');
const BYTE_BUDGET = 32 * 1024;
const KILL = 'SIGKILL';

// ---------------------------------------------------------------------------
// Tiny test harness
// ---------------------------------------------------------------------------

let passed = 0;
let failed = 0;
const failures: string[] = [];

function check(name: string, cond: boolean, detail = ''): void {
  if (cond) {
    passed++;
    console.log(`  ✓ ${name}`);
  } else {
    failed++;
    failures.push(`${name} ${detail}`);
    console.log(`  ✗ ${name} ${detail}`);
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(
  desc: string,
  fn: () => Promise<boolean>,
  timeoutMs = 10000,
  intervalMs = 80,
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      if (await fn()) return true;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`timeout waiting for ${desc}${lastErr ? ` (${(lastErr as Error).message})` : ''}`);
}

// ---------------------------------------------------------------------------
// Process supervision
// ---------------------------------------------------------------------------

interface ManagedProc {
  proc: ChildProcess;
  lines: string[];
  dead: boolean;
}

const children: ManagedProc[] = [];

function startServer(): ManagedProc {
  const proc = spawn(
    process.execPath,
    [SERVER_ENTRY, '--data-dir', SERVER_DIR, '--port', String(PORT), '--host', HOST],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  return manage(proc, 'server');
}

function startInstance(id: string): ManagedProc {
  const proc = spawn(
    process.execPath,
    [
      INSTANCE_ENTRY,
      '--id',
      id,
      '--host',
      HOST,
      '--port',
      String(PORT),
      '--state-dir',
      INSTANCE_DIR,
    ],
    { stdio: ['pipe', 'pipe', 'pipe'] },
  );
  return manage(proc, id);
}

function manage(proc: ChildProcess, label: string): ManagedProc {
  const mp: ManagedProc = { proc, lines: [], dead: false };
  children.push(mp);
  proc.stdout!.on('data', (chunk: Buffer) => {
    for (const line of chunk.toString('utf8').split('\n')) {
      if (line.trim()) mp.lines.push(line);
    }
  });
  proc.stderr!.on('data', (chunk: Buffer) => {
    process.stderr.write(`[${label}:stderr] ${chunk.toString('utf8')}`);
  });
  proc.on('exit', (code, signal) => {
    mp.dead = true;
    mp.lines.push(JSON.stringify({ event: 'proc-exit', code, signal }));
  });
  return mp;
}

function findLine(mp: ManagedProc, predicate: (obj: Record<string, unknown>) => boolean):
  Record<string, unknown> | undefined {
  for (const line of mp.lines) {
    try {
      const obj = JSON.parse(line) as Record<string, unknown>;
      if (predicate(obj)) return obj;
    } catch {
      // non-JSON line
    }
  }
  return undefined;
}

function latestStatus(mp: ManagedProc): Record<string, unknown> | undefined {
  let found: Record<string, unknown> | undefined;
  for (const line of mp.lines) {
    try {
      const obj = JSON.parse(line) as Record<string, unknown>;
      if (obj.event === 'status') found = obj;
    } catch {
      // ignore
    }
  }
  return found;
}

function hardKill(mp: ManagedProc): void {
  if (!mp.dead) mp.proc.kill(KILL);
}

async function progress(): Promise<ProgressResponse> {
  const res = await callServer(HOST, PORT, { kind: 'progress' });
  if (res.kind !== 'progress-response') throw new Error('unexpected progress response');
  return res;
}

async function readConfig(instanceId: string, live = false): Promise<ReadConfigResponse> {
  const res = await callServer(HOST, PORT, { kind: 'read-config', instanceId, live });
  if (res.kind !== 'read-config-response') throw new Error('unexpected read response');
  return res;
}

async function createRelease(ops: ConfigOp[], note: string): Promise<string> {
  const res = await callServer(HOST, PORT, { kind: 'create-release', ops, note });
  if (res.kind !== 'release-response') throw new Error('create failed');
  return res.releaseId;
}

async function gate(releaseId: string, instanceIds: string[]): Promise<void> {
  const res = await callServer(HOST, PORT, { kind: 'gate', releaseId, instanceIds });
  if (res.kind !== 'ok') throw new Error('gate failed');
}

async function waitAcked(instanceId: string): Promise<void> {
  await waitFor(
    `${instanceId} converged`,
    async () => {
      const p = await progress();
      const ins = p.instances.find((i) => i.id === instanceId);
      return !!ins && ins.ackedVersion === ins.targetVersion;
    },
    10000,
  );
}

function instanceStateFile(id: string): string {
  return path.join(INSTANCE_DIR, `state-${id}.json`);
}

function readInstanceState(id: string): { version: number; digest: string; config: Config } {
  return readJsonFile(instanceStateFile(id), { version: -1, digest: '', config: {} });
}

async function printProgress(title: string): Promise<void> {
  const p = await progress();
  console.log(`\n--- ${title} ---`);
  for (const ins of p.instances) {
    console.log(
      `  instance ${ins.id}: connected=${ins.connected} acked=v${ins.ackedVersion} target=v${ins.targetVersion}`,
    );
  }
  for (const b of p.batches as BatchProgress[]) {
    const parts = b.gatedInstances.map(
      (id) => `${id}=${b.acked[id] === null ? 'PENDING' : `v${b.acked[id]}`}`,
    );
    console.log(
      `  ${b.releaseId} [${b.status}] ${b.note} :: ${parts.join(', ') || '(no gates yet)'}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Scenario
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  const startedAt = Date.now();
  fs.rmSync(ROOT, { recursive: true, force: true });
  ensureDir(ROOT);
  const fixtures = buildFixtures(FIXTURE_SEED);
  const procs: Record<string, ManagedProc> = {};

  console.log('================ config-distributor verification ================');
  console.log(`seed=${fixtures.seed} instances=${INSTANCE_IDS.join(',')}`);

  // --- 0. fixture sanity ---------------------------------------------------
  console.log('\n[0] fixture sanity');
  check(
    'initial hard-to-compress large values total >= 1 MiB',
    fixtures.largeValueTotalBytes >= 1024 * 1024,
    `${fixtures.largeValueTotalBytes} bytes`,
  );
  check('rotation releases exceed 100 target changes', fixtures.rotationReleases.length > 100);
  check(
    'final fixture leaves 1..4 real short-key diffs',
    fixtures.finalShortDiffs.length >= 1 && fixtures.finalShortDiffs.length <= 4,
  );

  // --- 1. boot server + instances -----------------------------------------
  console.log('\n[1] boot middleware and three independent instances');
  const server = startServer();
  await waitFor('server start', async () =>
    !!findLine(server, (o) => o.event === 'server-started'), 5000);

  for (const id of INSTANCE_IDS) procs[id] = startInstance(id);
  await waitFor(
    'all three instances connected at v0',
    async () => {
      const p = await progress();
      return (
        p.instances.length === 3 &&
        p.instances.every((i) => i.connected && i.ackedVersion === 0 && i.targetVersion === 0)
      );
    },
    8000,
  );
  check('three instances registered and connected on v0', true);

  const initialDigest = digestConfig(fixtures.initialConfig);
  const initialKeyCount = Object.keys(fixtures.initialConfig).length;
  const read0 = await readConfig('svc-a');
  check(
    'durable read returns the complete v0 initial config',
    read0.version === 0 && (read0.digestV2 ?? read0.digest) === initialDigest
      && Object.keys(read0.config).length === initialKeyCount,
  );
  const live0 = await readConfig('svc-a', true);
  check(
    'live read comes directly from the running instance',
    live0.source === 'instance-live' && (live0.digestV2 ?? live0.digest) === initialDigest,
  );

  // --- 2. batched gating + later-release-wins (svc-a / svc-b only) ---------
  console.log('\n[2] batched gating and fold ordering');
  const r1 = await createRelease(
    [{ key: 'short/setting-00', value: 'r1-wins' }],
    'batch test r1',
  );
  const r2 = await createRelease(
    [{ key: 'short/setting-00', value: 'r2-wins' }],
    'batch test r2 (created later)',
  );
  await gate(r1, ['svc-a']);
  await waitAcked('svc-a');
  await gate(r2, ['svc-a']);
  await waitAcked('svc-a');
  check(
    'later-created release wins on the same key',
    readInstanceState('svc-a').config['short/setting-00'] === 'r2-wins',
  );

  await gate(r1, ['svc-b']);
  await waitAcked('svc-b');
  check(
    'batches are per-instance: svc-b only sees r1',
    readInstanceState('svc-b').config['short/setting-00'] === 'r1-wins',
  );
  await gate(r2, ['svc-b']);
  await waitAcked('svc-b');
  check(
    'svc-b converges after its own r2 batch',
    readInstanceState('svc-b').config['short/setting-00'] === 'r2-wins',
  );

  // --- 2b. special keys delivered verbatim --------------------------------
  console.log('\n[2b] special keys: __proto__ and delimiter/NUL bearing keys/values');
  const trickyKey = '__proto__';
  const trickyValue = 'a=b&c;d\t e\u0000f%20g/\\h';
  const separatorKey = 'weird/key=with&separators;';
  const nulValueKey = 'short/nul-value';
  const rTricky = await createRelease(
    [
      { key: trickyKey, value: trickyValue },
      { key: separatorKey, value: 'v=1&x=2' },
      { key: nulValueKey, value: 'line1\nline2' },
    ],
    'special-key fidelity',
  );
  await gate(rTricky, ['svc-a']);
  await waitAcked('svc-a');
  const trickyState = readInstanceState('svc-a');
  check(
    '__proto__ is stored as an ordinary own key, not on Object.prototype',
    Object.prototype.hasOwnProperty.call(trickyState.config, '__proto__')
      && trickyState.config['__proto__'] === trickyValue
      && !Object.prototype.hasOwnProperty.call({}, '__proto__')
      && ({} as Record<string, unknown>).polluted === undefined,
  );
  check(
    'a key containing separator characters round-trips verbatim',
    Object.prototype.hasOwnProperty.call(trickyState.config, separatorKey)
      && trickyState.config[separatorKey] === 'v=1&x=2',
  );
  check(
    'a value containing NUL/newline bytes round-trips verbatim',
    trickyState.config[nulValueKey] === 'line1\nline2',
  );
  // Delete the special key again; the delete op must target the own entry.
  const rTrickyDel = await createRelease(
    [
      { key: trickyKey },
      { key: separatorKey },
    ],
    'special-key delete',
  );
  await gate(rTrickyDel, ['svc-a']);
  await waitAcked('svc-a');
  const afterDelete = readInstanceState('svc-a');
  check(
    'deleting __proto__ and the separator key removes only those own entries',
    !Object.prototype.hasOwnProperty.call(afterDelete.config, '__proto__')
      && !Object.prototype.hasOwnProperty.call(afterDelete.config, separatorKey)
      && afterDelete.config[nulValueKey] === 'line1\nline2'
      && !Object.prototype.hasOwnProperty.call({}, '__proto__'),
  );
  // The durable server snapshot must carry the same verbatim entries.
  const trickyRead = await readConfig('svc-a');
  check(
    'durable snapshot preserves the surviving special entries value-for-value',
    trickyRead.config[nulValueKey] === 'line1\nline2'
      && digestConfig(trickyRead.config) === (trickyRead.digestV2 ?? trickyRead.digest),
  );

  // --- 3. pause / resume ----------------------------------------------------
  console.log('\n[3] pause blocks later batches; already-gated batches continue');
  const r3 = await createRelease(
    [{ key: 'short/setting-01', value: 'paused-release' }],
    'will be paused',
  );
  const r4 = await createRelease(
    [{ key: 'short/setting-02', value: 'after-resume' }],
    'gated before pause',
  );
  await callServer(HOST, PORT, { kind: 'pause', releaseId: r3 });
  let pauseRejected = false;
  try {
    await gate(r3, ['svc-a']);
  } catch {
    pauseRejected = true;
  }
  check('gating a paused release is rejected', pauseRejected);

  // r4 is active: gate it to svc-a, then pause it. The pre-pause gate must
  // still deliver, while a later gate to svc-b must be blocked.
  await gate(r4, ['svc-a']);
  await waitAcked('svc-a');
  await callServer(HOST, PORT, { kind: 'pause', releaseId: r4 });
  let gatePausedBlocked = false;
  try {
    await gate(r4, ['svc-b']);
  } catch {
    gatePausedBlocked = true;
  }
  check('paused release accepts no new batches', gatePausedBlocked);
  check(
    'batch gated before pause kept delivering',
    readInstanceState('svc-a').config['short/setting-02'] === 'after-resume',
  );
  await callServer(HOST, PORT, { kind: 'resume', releaseId: r4 });
  await gate(r4, ['svc-b']);
  await waitAcked('svc-b');
  check(
    'resume allows the held-back batch to flow',
    readInstanceState('svc-b').config['short/setting-02'] === 'after-resume',
  );
  await callServer(HOST, PORT, { kind: 'resume', releaseId: r3 });
  await gate(r3, ['svc-a']);
  await waitAcked('svc-a');
  check(
    'paused-then-resumed release delivers when gated',
    readInstanceState('svc-a').config['short/setting-01'] === 'paused-release',
  );

  // --- 4. withdraw ----------------------------------------------------------
  console.log('\n[4] withdraw removes only one release');
  await callServer(HOST, PORT, { kind: 'withdraw', releaseId: r2 });
  await waitFor(
    'withdraw converges on svc-a/svc-b',
    async () => {
      const p = await progress();
      return p.instances
        .filter((i) => i.id === 'svc-a' || i.id === 'svc-b')
        .every((i) => i.ackedVersion === i.targetVersion);
    },
  );
  check(
    'withdrawing r2 makes r1 effective again on svc-a',
    readInstanceState('svc-a').config['short/setting-00'] === 'r1-wins',
  );
  check(
    'withdrawing r2 makes r1 effective again on svc-b',
    readInstanceState('svc-b').config['short/setting-00'] === 'r1-wins',
  );
  check(
    'unrelated releases stay effective after withdraw',
    readInstanceState('svc-a').config['short/setting-02'] === 'after-resume'
      && readInstanceState('svc-a').config['short/setting-01'] === 'paused-release',
  );

  // --- 5. offline reads (svc-c still untouched at v0) ----------------------
  console.log('\n[5] reads while disconnected always return a complete version');
  hardKill(procs['svc-c']!);
  await waitFor(
    'svc-c marked disconnected',
    async () => !(await progress()).instances.find((i) => i.id === 'svc-c')?.connected,
    5000,
  );
  const offline = await readConfig('svc-c');
  check(
    'offline read uses durable snapshot with the full key set',
    offline.source === 'server-snapshot'
      && Object.keys(offline.config).length === initialKeyCount
      && digestConfig(offline.config) === (offline.digestV2 ?? offline.digest)
      && (offline.digestV2 ?? offline.digest) === initialDigest,
  );

  // --- 6. rollback / late delivery rejection -------------------------------
  console.log('\n[6] late delivery causing a rollback is rejected');
  const c2 = startInstance('svc-c');
  procs['svc-c'] = c2;
  await waitFor(
    'svc-c reconnected',
    async () => !!((await progress()).instances.find((i) => i.id === 'svc-c')?.connected),
    5000,
  );
  const cVersion = readInstanceState('svc-c').version;
  await callServer(HOST, PORT, {
    kind: 'stale-push',
    instanceId: 'svc-c',
    version: cVersion,
  });
  await waitFor('svc-c logged a rejection', async () =>
    !!findLine(c2, (o) => o.event === 'rejected'), 5000);
  const rejection = findLine(c2, (o) => o.event === 'rejected');
  check(
    'stale lower-version delivery rejected',
    !!rejection && String(rejection.reason).includes('rejected'),
  );
  check(
    'effective version unchanged after rejection',
    readInstanceState('svc-c').version === cVersion,
  );

  // --- 7. long disconnect, >100 changes, bounded reconnect ------------------
  console.log('\n[7] 103 target changes while disconnected then bounded reconnect');
  hardKill(c2);
  await waitFor(
    'svc-c disconnected again',
    async () => !(await progress()).instances.find((i) => i.id === 'svc-c')?.connected,
    5000,
  );

  const rotationIds: string[] = [];
  for (const rel of fixtures.rotationReleases) {
    const id = await createRelease(rel.ops, rel.note);
    rotationIds.push(id);
    await gate(id, ['svc-c']);
  }
  const restoreId = await createRelease(fixtures.restoreRelease.ops, fixtures.restoreRelease.note);
  await gate(restoreId, ['svc-c']);
  const prog7 = await progress();
  const cInfo7 = prog7.instances.find((i) => i.id === 'svc-c')!;
  check(
    'disconnected instance accumulated >100 pending target versions',
    cInfo7.targetVersion - cInfo7.ackedVersion > 100,
    `target=v${cInfo7.targetVersion} acked=v${cInfo7.ackedVersion}`,
  );

  const reconnectStart = Date.now();
  const c3 = startInstance('svc-c');
  procs['svc-c'] = c3;
  // Fresh accounting window: measure only this reconnect's application bytes.
  c3.proc.stdin?.write(JSON.stringify({ cmd: 'reset-counters' }) + '\n');
  await waitFor(
    'svc-c converges to the final target after reconnect',
    async () => {
      const p = await progress();
      const ins = p.instances.find((i) => i.id === 'svc-c');
      return !!ins && ins.connected && ins.ackedVersion === ins.targetVersion;
    },
    15000,
  );
  const reconnectMs = Date.now() - reconnectStart;
  c3.proc.stdin?.write(JSON.stringify({ cmd: 'status' }) + '\n');
  await sleep(200);
  const c3status = latestStatus(c3);
  const totalBytes =
    Number(c3status?.totalSent ?? 0) + Number(c3status?.totalReceived ?? 0);
  check(
    'reconnect bidirectional application bytes <= 32 KiB',
    totalBytes <= BYTE_BUDGET,
    `${totalBytes} bytes (instance sent ${c3status?.totalSent}, server sent ${c3status?.totalReceived})`,
  );
  check(
    'the large payload never crossed the wire: transfer stays tiny vs 1 MiB config',
    totalBytes < 8 * 1024,
    `${totalBytes} bytes for a ${(fixtures.largeValueTotalBytes / 1024).toFixed(0)} KiB config`,
  );
  check('convergence finished quickly', reconnectMs < 10000, `${reconnectMs}ms`);

  // --- 8. final config correctness ------------------------------------------
  console.log('\n[8] final config: large values restored, only 1-4 real short diffs');
  const finalState = readInstanceState('svc-c');
  let largeOk = true;
  for (const k of fixtures.largeKeyNames) {
    if (finalState.config[k] !== fixtures.initialConfig[k]) {
      largeOk = false;
      break;
    }
  }
  check('all large values restored to their exact initial bytes', largeOk);

  const expectedFinal: Config = { ...fixtures.initialConfig };
  delete expectedFinal[fixtures.shortKeyNames[2]!];
  expectedFinal[fixtures.shortKeyNames[0]!] = 'restored-alpha';
  expectedFinal[fixtures.shortKeyNames[1]!] = 'restored-beta';
  expectedFinal['short/added-extra'] = 'final-only';
  check(
    'final config equals the predicted fixture outcome',
    digestConfig(finalState.config) === digestConfig(expectedFinal),
  );
  let realDiffs = 0;
  for (const k of Object.keys(expectedFinal)) {
    if (expectedFinal[k] !== fixtures.initialConfig[k]) realDiffs++;
  }
  for (const k of Object.keys(fixtures.initialConfig)) {
    if (!(k in expectedFinal)) realDiffs++;
  }
  check(
    'the real difference count is within 1..4 short keys',
    realDiffs >= 1 && realDiffs <= 4,
    `${realDiffs} diffs`,
  );
  const offlineFinal = await readConfig('svc-c');
  check(
    'durable read after reconnect matches the instance file',
    (offlineFinal.digestV2 ?? offlineFinal.digest) === finalState.digest
      && offlineFinal.version === finalState.version,
  );

  // --- 9. SIGKILL recovery ---------------------------------------------------
  console.log('\n[9] forced-kill recovery of server and instance');
  hardKill(procs['svc-a']!);
  hardKill(server);
  await sleep(300);
  let stateFileIntact = true;
  try {
    JSON.parse(fs.readFileSync(path.join(SERVER_DIR, 'state.json'), 'utf8'));
  } catch {
    stateFileIntact = false;
  }
  check('SIGKILL left no torn state file', stateFileIntact);

  const server2 = startServer();
  await waitFor('server recovered from the event log', async () =>
    !!findLine(server2, (o) => o.event === 'server-started'), 8000);
  const recoveredProgress = await progress();
  // r1, r2, r3, r4, two special-key releases + 102 rotations + 1 restore.
  const expectedBatchCount = rotationIds.length + 7;
  check(
    'recovered server remembers every release and target',
    recoveredProgress.batches.length === expectedBatchCount,
    `${recoveredProgress.batches.length} batches (expected ${expectedBatchCount})`,
  );
  const a2 = startInstance('svc-a');
  procs['svc-a'] = a2;
  await waitFor(
    'restarted instance reconverges to its target',
    async () => {
      const p = await progress();
      const ins = p.instances.find((i) => i.id === 'svc-a');
      return !!ins && ins.connected && ins.ackedVersion === ins.targetVersion;
    },
    10000,
  );
  const aState = readInstanceState('svc-a');
  const aRead = await readConfig('svc-a');
  check(
    'restarted instance kept and re-reported its persisted effective config',
    digestConfig(aState.config) === (aRead.digestV2 ?? aRead.digest)
      && aState.version === aRead.version,
  );

  await printProgress('final batch progress');

  // --- summary --------------------------------------------------------------
  const elapsed = Date.now() - startedAt;
  console.log('\n================ summary ================');
  console.log(`checks passed=${passed} failed=${failed}`);
  console.log(
    `reconnect bytes for svc-c: ${totalBytes} total ` +
      `(instance->server ${c3status?.totalSent} B, server->instance ${c3status?.totalReceived} B; budget ${BYTE_BUDGET})`,
  );
  console.log(`elapsed=${elapsed}ms (budget 80000ms)`);
  console.log(`artifacts retained at ${ROOT}`);
  if (failures.length) {
    console.log('failures:');
    for (const f of failures) console.log(`  - ${f}`);
  }

  for (const mp of children) hardKill(mp);
  setTimeout(() => process.exit(failed === 0 ? 0 : 1), 200);
}

main().catch((err) => {
  console.error('verifier crashed:', err);
  for (const mp of children) hardKill(mp);
  setTimeout(() => process.exit(1), 200);
});
