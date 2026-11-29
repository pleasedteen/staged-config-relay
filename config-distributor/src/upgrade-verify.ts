/**
 * Mixed-version and in-place migration verification.
 *
 * This verifier drives real OS processes built from TWO generations of the
 * codebase:
 *   - legacy/  : the original generation-1 implementation (ambiguous v1
 *                digest, plain-object configs), exported verbatim from the
 *                pre-upgrade git history;
 *   - dist/    : the current generation-2 implementation.
 *
 * It proves, end to end, that:
 *
 *  A. history produced by the old code - including the digest-ambiguity the
 *     old code could not represent - migrates in place purely by replaying
 *     the event log: no instance reset, persisted version numbers keep
 *     pointing at the original configs, and distinct configs that shared an
 *     old digest become distinct, content-driven versions;
 *
 *  B. either side may be upgraded first. While the fleet is mixed, ordinary
 *     (non-colliding) configs are still delivered value-for-value and full
 *     snapshots are byte-identical;
 *
 *  C. targets that the old digest merged apart converge in the original
 *     release creation order, and old releases remain selectively
 *     withdrawable in that same order;
 *
 *  D. reconnect after the known-old-config small-diff scenario stays inside
 *     the original 32 KiB bidirectional application-layer budget under BOTH
 *     upgrade orders.
 */
import { ChildProcess, spawn } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import {
  Config,
  ConfigOp,
  ControlResponse,
  ProgressResponse,
  ReadConfigResponse,
} from './protocol';
import { callServer } from './control-client';
import { buildFixtures, FIXTURE_SEED, INSTANCE_IDS } from './fixtures';
import { digestConfigV1, digestConfigV2, normalizeConfig } from './util';

const HOST = '127.0.0.1';
const PORT = 7831;
const ROOT = path.resolve(process.cwd(), 'upgrade-run');
const NEW_SERVER_ENTRY = path.join(__dirname, 'server-main.js');
const NEW_INSTANCE_ENTRY = path.join(__dirname, 'instance-main.js');
const LEGACY_SERVER_ENTRY = path.resolve(__dirname, '..', 'legacy', 'dist', 'server-main.js');
const LEGACY_INSTANCE_ENTRY = path.resolve(__dirname, '..', 'legacy', 'dist', 'instance-main.js');
const BYTE_BUDGET = 32 * 1024;
const KILL = 'SIGKILL';

// Two configs that are distinct but share the legacy v1 digest EVEN when the
// fixed fixture base keys are present. X carries one key whose name embeds
// the old framing markers; Y carries two ordinary keys. The "!" prefix makes
// these keys sort before every fixture key (which start with letters), so
// the collision is independent of the shared base. Hand-verified below.
const COLLIDE_KEY = '!a\u0000V:v1\u0000K:!b';
const SPLIT_KEY_1 = '!a';
const SPLIT_KEY_2 = '!b';
const C1: Config = normalizeConfig({ [COLLIDE_KEY]: 'v2' });
const C2: Config = normalizeConfig({ '!a': 'v1', '!b': 'v2' });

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
  timeoutMs = 12000,
  intervalMs = 80,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      if (await fn()) return;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(
    `timeout waiting for ${desc}${lastErr ? ` (${(lastErr as Error).message})` : ''}`,
  );
}

interface ManagedProc {
  proc: ChildProcess;
  lines: string[];
  dead: boolean;
}

const children: ManagedProc[] = [];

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

function startServer(generation: 1 | 2, dir: string, port: number): ManagedProc {
  const entry = generation === 1 ? LEGACY_SERVER_ENTRY : NEW_SERVER_ENTRY;
  const proc = spawn(
    process.execPath,
    [entry, '--data-dir', dir, '--port', String(port), '--host', HOST],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  return manage(proc, `server-g${generation}`);
}

function startInstance(generation: 1 | 2, id: string, stateDir: string, port: number): ManagedProc {
  const entry = generation === 1 ? LEGACY_INSTANCE_ENTRY : NEW_INSTANCE_ENTRY;
  const proc = spawn(
    process.execPath,
    [entry, '--id', id, '--host', HOST, '--port', String(port), '--state-dir', stateDir],
    { stdio: ['pipe', 'pipe', 'pipe'] },
  );
  return manage(proc, `${id}-g${generation}`);
}

function hardKill(mp: ManagedProc): void {
  if (!mp.dead) mp.proc.kill(KILL);
}

async function call(port: number, request: unknown): Promise<ControlResponse> {
  return callServer(HOST, port, request as never);
}

async function progress(port: number): Promise<ProgressResponse> {
  const res = await call(port, { kind: 'progress' });
  if (res.kind !== 'progress-response') throw new Error('unexpected progress response');
  return res as ProgressResponse;
}

async function readConfig(port: number, instanceId: string, live = false): Promise<ReadConfigResponse> {
  const res = await call(port, { kind: 'read-config', instanceId, live });
  if (res.kind !== 'read-config-response') throw new Error('unexpected read response');
  return res as ReadConfigResponse;
}

async function createRelease(port: number, ops: ConfigOp[], note: string): Promise<string> {
  const res = await call(port, { kind: 'create-release', ops, note });
  if (res.kind !== 'release-response') throw new Error('create failed');
  return (res as { releaseId: string }).releaseId;
}

async function gate(port: number, releaseId: string, instanceIds: string[]): Promise<void> {
  const res = await call(port, { kind: 'gate', releaseId, instanceIds });
  if (res.kind !== 'ok') throw new Error('gate failed');
}

async function waitConverged(port: number, instanceIds: string[]): Promise<void> {
  await waitFor(
    `instances ${instanceIds.join(',')} converged`,
    async () => {
      const p = await progress(port);
      return p.instances
        .filter((i) => instanceIds.includes(i.id))
        .every((i) => i.ackedVersion === i.targetVersion);
    },
  );
}

function waitServerStarted(mp: ManagedProc): Promise<void> {
  return waitFor(
    'server started',
    async () => mp.lines.some((l) => l.includes('"server-started"')),
    8000,
  );
}

function waitConnected(mp: ManagedProc): Promise<void> {
  return waitFor(
    'instance connected',
    async () => mp.lines.some((l) => l.includes('"event":"connected"')),
    8000,
  );
}

function instanceStateFile(stateDir: string, id: string): string {
  return path.join(stateDir, `state-${id}.json`);
}

function readInstanceState(stateDir: string, id: string): {
  version: number;
  digest: string;
  digestV1?: string;
  schemaVersion?: number;
  config: Config;
} {
  const raw = JSON.parse(fs.readFileSync(instanceStateFile(stateDir, id), 'utf8')) as {
    version: number;
    digest: string;
    digestV1?: string;
    schemaVersion?: number;
    config: unknown;
  };
  return {
    version: raw.version,
    digest: raw.digest,
    digestV1: raw.digestV1,
    schemaVersion: raw.schemaVersion,
    config: normalizeConfig(raw.config),
  };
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

async function measureReconnect(
  generation: 1 | 2,
  id: string,
  stateDir: string,
  port: number,
): Promise<{ bytes: number; sent: number; received: number; proc: ManagedProc }> {
  const mp = startInstance(generation, id, stateDir, port);
  mp.proc.stdin?.write(JSON.stringify({ cmd: 'reset-counters' }) + '\n');
  await waitConnected(mp);
  await waitConverged(port, [id]);
  await sleep(150);
  mp.proc.stdin?.write(JSON.stringify({ cmd: 'status' }) + '\n');
  await sleep(200);
  const st = latestStatus(mp);
  return {
    bytes: Number(st?.totalSent ?? 0) + Number(st?.totalReceived ?? 0),
    sent: Number(st?.totalSent ?? 0),
    received: Number(st?.totalReceived ?? 0),
    proc: mp,
  };
}

/** Build collision history plus ordinary releases on a generation-1 fleet. */
async function buildOldHistory(
  serverDir: string,
  instanceDir: string,
  port: number,
): Promise<{ releaseIds: Record<string, string>; preVersion: number }> {
  const server = startServer(1, serverDir, port);
  await waitServerStarted(server);
  const procs: Record<string, ManagedProc> = {};
  for (const id of INSTANCE_IDS) procs[id] = startInstance(1, id, instanceDir, port);
  await waitConverged(port, INSTANCE_IDS);

  // Creation order matters and is asserted later.
  const rA = await createRelease(
    port,
    [{ key: COLLIDE_KEY, value: 'v2' }],
    'collision step A (single embedded-marker key)',
  );
  await gate(port, rA, ['svc-a']);
  await waitConverged(port, ['svc-a']);
  const rB = await createRelease(
    port,
    [
      { key: COLLIDE_KEY },
      { key: SPLIT_KEY_1, value: 'v1' },
      { key: SPLIT_KEY_2, value: 'v2' },
    ],
    'collision step B (same legacy digest, different content)',
  );
  await gate(port, rB, ['svc-a']);
  await waitConverged(port, ['svc-a']);
  const rC = await createRelease(port, [{ key: 'short/setting-05', value: 'extra-c' }], 'ordinary step C');
  await gate(port, rC, ['svc-a']);
  await waitConverged(port, ['svc-a']);
  // An ordinary release on another instance to confirm per-instance isolation.
  const rD = await createRelease(port, [{ key: 'short/setting-06', value: 'd-only' }], 'svc-b only');
  await gate(port, rD, ['svc-b']);
  await waitConverged(port, ['svc-b']);

  const preVersion = readInstanceState(instanceDir, 'svc-a').version;
  // Tear the whole fleet down hard; durable files are the only hand-off.
  for (const id of INSTANCE_IDS) hardKill(procs[id]!);
  await sleep(150);
  hardKill(server);
  await sleep(200);
  return { releaseIds: { rA, rB, rC, rD }, preVersion };
}

// ---------------------------------------------------------------------------
// Scenario
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  const startedAt = Date.now();
  fs.rmSync(ROOT, { recursive: true, force: true });
  fs.mkdirSync(ROOT, { recursive: true });
  const fixtures = buildFixtures(FIXTURE_SEED);

  // Sanity: the two crafted configs really do collide under v1 and differ v2.
  console.log('================ mixed-version migration verification ================');
  console.log('[0] legacy digest ambiguity is real and the new digest resolves it');
  check('crafted configs are distinct', JSON.stringify(C1) !== JSON.stringify(C2));
  check('the two configs share the legacy v1 digest', digestConfigV1(C1) === digestConfigV1(C2));
  check('the v2 digests differ', digestConfigV2(C1) !== digestConfigV2(C2));

  const dirA = path.join(ROOT, 'case-a');
  const serverDirA = path.join(dirA, 'server');
  const instanceDirA = path.join(dirA, 'instances');
  fs.mkdirSync(serverDirA, { recursive: true });
  fs.mkdirSync(instanceDirA, { recursive: true });

  // --- A. old code produces the ambiguous history --------------------------
  console.log('\n[A] generation-1 fleet produces history containing merged digests');
  const { releaseIds, preVersion } = await buildOldHistory(serverDirA, instanceDirA, PORT);
  const oldStateA = readInstanceState(instanceDirA, 'svc-a');
  check(
    'old instance persisted the merged content (step B config) at its version',
    oldStateA.version === preVersion &&
      oldStateA.config[SPLIT_KEY_1] === 'v1' &&
      oldStateA.config[SPLIT_KEY_2] === 'v2' &&
      !Object.prototype.hasOwnProperty.call(oldStateA.config, COLLIDE_KEY),
    `version=${oldStateA.version}`,
  );
  const oldCheckpoint = JSON.parse(
    fs.readFileSync(path.join(serverDirA, 'state.json'), 'utf8'),
  ) as { schemaVersion?: number; eventCount: number };
  const eventCount = fs
    .readFileSync(path.join(serverDirA, 'events.log'), 'utf8')
    .split('\n')
    .filter((l) => l.trim()).length;
  check(
    'the old data directory has no schema-2 checkpoint',
    oldCheckpoint.schemaVersion === undefined,
    `schemaVersion=${String(oldCheckpoint.schemaVersion)}`,
  );

  // --- B. server upgraded first; in-place replay migration ------------------
  console.log('\n[B] server upgraded first: event-log replay migrates without a reset');
  const newServer = startServer(2, serverDirA, PORT);
  await waitServerStarted(newServer);
  const newCheckpoint = JSON.parse(
    fs.readFileSync(path.join(serverDirA, 'state.json'), 'utf8'),
  ) as { schemaVersion: number; eventCount: number };
  check(
    'replay produced a schema-2 checkpoint covering every event',
    newCheckpoint.schemaVersion === 2 && newCheckpoint.eventCount === eventCount,
    `events=${eventCount} checkpoint=${newCheckpoint.eventCount}`,
  );
  const progMigrated = await progress(PORT);
  const infoA = progMigrated.instances.find((i) => i.id === 'svc-a')!;
  // v0 initial, then two distinct svc-a contents the old code had merged
  // (step A and step B), then step C: target is v3 and A/B are no longer
  // aliased to one version.
  check(
    'configs merged under the old digest now get distinct monotonic versions',
    infoA.targetVersion === 3,
    `target=v${infoA.targetVersion}`,
  );
  // The durable read returns the last *acked* snapshot; before any instance
  // reconnects that is still the pre-migration content. The target itself is
  // verified independently through the durable blob the checkpoint points at.
  const migratedReads = await readConfig(PORT, 'svc-a');
  const expectedTarget: Config = normalizeConfig({
    ...fixtures.initialConfig,
    [SPLIT_KEY_1]: 'v1',
    [SPLIT_KEY_2]: 'v2',
    'short/setting-05': 'extra-c',
  });
  const checkpointRaw = JSON.parse(
    fs.readFileSync(path.join(serverDirA, 'state.json'), 'utf8'),
  ) as {
    versions: Record<string, Record<number, string>>;
    targets: Record<string, { version: number; digest: string }>;
  };
  const targetBlobHash =
    checkpointRaw.versions['svc-a'][checkpointRaw.targets['svc-a'].version];
  const targetBlob = normalizeConfig(
    JSON.parse(fs.readFileSync(path.join(serverDirA, 'blobs', targetBlobHash), 'utf8')),
  );
  check(
    'migrated target blob is the creation-order fold of the full release history',
    digestConfigV2(targetBlob) === digestConfigV2(expectedTarget),
    `targetVersion=${checkpointRaw.targets['svc-a'].version}`,
  );
  check(
    'durable read still serves the previously confirmed snapshot pre-reconnect',
    migratedReads.version === preVersion,
  );
  check(
    'releases are remembered in their original creation order',
    progMigrated.batches.map((b) => b.releaseId).join(',') ===
      [releaseIds.rA, releaseIds.rB, releaseIds.rC, releaseIds.rD].join(','),
  );
  // Original version numbers still point at the original configs: the
  // generation-1 acked version is unchanged on the server record.
  check(
    'the installed version number still points at the original config (no reset)',
    infoA.ackedVersion === preVersion && infoA.ackedVersion !== 0,
    `acked=v${infoA.ackedVersion} preVersion=v${preVersion}`,
  );

  // --- C. mixed fleet: legacy instance reconciles against the new server ----
  console.log('\n[C] mixed run (new server, legacy instance): ordinary configs still deliver');
  const legacyA = startInstance(1, 'svc-a', instanceDirA, PORT);
  await waitConnected(legacyA);
  await waitConverged(PORT, ['svc-a']);
  const mixedStateA = readInstanceState(instanceDirA, 'svc-a');
  // The legacy instance only proves the ambiguous v1 digest, which matches
  // the target v1 digest, so the server confirms the new target version. The
  // instance's ordinary keys must already equal the target value-for-value.
  check(
    'legacy instance reconciles onto the migrated target via its v1 digest',
    mixedStateA.version === infoA.targetVersion && mixedStateA.version >= preVersion,
    `version=${mixedStateA.version} target=v${infoA.targetVersion}`,
  );
  check(
    'ordinary (non-colliding) values are delivered value-for-value while mixed',
    mixedStateA.config['short/setting-05'] === 'extra-c' &&
      mixedStateA.config['short/setting-00'] === fixtures.initialConfig['short/setting-00'],
  );
  // svc-b / svc-c were never part of the collision: full value equality.
  const legacyB = startInstance(1, 'svc-b', instanceDirA, PORT);
  await waitConnected(legacyB);
  await waitConverged(PORT, ['svc-b']);
  const readB = await readConfig(PORT, 'svc-b');
  const expectedB: Config = normalizeConfig({
    ...fixtures.initialConfig,
    'short/setting-06': 'd-only',
  });
  check(
    'a non-colliding instance converges value-for-value in the mixed fleet',
    digestConfigV2(readB.config) === digestConfigV2(expectedB),
  );

  // --- D. instance upgraded in place; full convergence, no reset ------------
  console.log('\n[D] legacy instance upgraded in place: self-heal then full convergence');
  hardKill(legacyA);
  await sleep(150);
  const beforeUpgrade = readInstanceState(instanceDirA, 'svc-a');
  const newA = startInstance(2, 'svc-a', instanceDirA, PORT);
  await waitConnected(newA);
  await waitConverged(PORT, ['svc-a']);
  const afterUpgrade = readInstanceState(instanceDirA, 'svc-a');
  check(
    'the state file self-healed to schema 2 without resetting the version',
    afterUpgrade.schemaVersion === 2 &&
      typeof afterUpgrade.digestV1 === 'string' &&
      afterUpgrade.version >= beforeUpgrade.version &&
      afterUpgrade.version !== 0,
    `before=v${beforeUpgrade.version} after=v${afterUpgrade.version}`,
  );
  check(
    'upgraded instance converges to the unambiguous target content',
    digestConfigV2(afterUpgrade.config) === digestConfigV2(expectedTarget),
    `version=${afterUpgrade.version}`,
  );
  check(
    'the embedded-marker key never resurfaced: only the creation-order fold wins',
    !Object.prototype.hasOwnProperty.call(afterUpgrade.config, COLLIDE_KEY),
  );
  const liveA = await readConfig(PORT, 'svc-a', true);
  check(
    'live and durable reads agree value-for-value after convergence',
    digestConfigV2(liveA.config) === digestConfigV2(expectedTarget) &&
      liveA.digestV2 === digestConfigV2(expectedTarget),
  );

  // --- E. original release order still governs withdrawal -------------------
  console.log('\n[E] old releases stay selectively withdrawable in creation order');
  await call(PORT, { kind: 'withdraw', releaseId: releaseIds.rC });
  await waitConverged(PORT, ['svc-a']);
  const afterWithdrawC = readInstanceState(instanceDirA, 'svc-a');
  const afterCExpected: Config = normalizeConfig({
    ...fixtures.initialConfig,
    [SPLIT_KEY_1]: 'v1',
    [SPLIT_KEY_2]: 'v2',
  });
  check(
    'withdrawing the later release C removes only its effect',
    digestConfigV2(afterWithdrawC.config) === digestConfigV2(afterCExpected) &&
      afterWithdrawC.config[SPLIT_KEY_1] === 'v1',
  );
  await call(PORT, { kind: 'withdraw', releaseId: releaseIds.rB });
  await waitConverged(PORT, ['svc-a']);
  const afterWithdrawB = readInstanceState(instanceDirA, 'svc-a');
  const afterBExpected: Config = normalizeConfig({
    ...fixtures.initialConfig,
    [COLLIDE_KEY]: 'v2',
  });
  check(
    'withdrawing B folds back to A (the earlier release) in creation order',
    digestConfigV2(afterWithdrawB.config) === digestConfigV2(afterBExpected) &&
      Object.prototype.hasOwnProperty.call(afterWithdrawB.config, COLLIDE_KEY),
  );

  // Tear the case-A fleet down so the next case can reuse the port.
  hardKill(newA);
  hardKill(legacyB);
  hardKill(newServer);
  await sleep(250);

  // --- F. instance-first upgrade order --------------------------------------
  console.log('\n[F] instance upgraded first against a still-legacy server');
  const dirF = path.join(ROOT, 'case-f');
  const serverDirF = path.join(dirF, 'server');
  const instanceDirF = path.join(dirF, 'instances');
  fs.mkdirSync(serverDirF, { recursive: true });
  fs.mkdirSync(instanceDirF, { recursive: true });
  const legacyServerF = startServer(1, serverDirF, PORT);
  await waitServerStarted(legacyServerF);
  const legacyC = startInstance(1, 'svc-c', instanceDirF, PORT);
  await waitConnected(legacyC);
  await waitConverged(PORT, ['svc-c']);
  const rF = await createRelease(
    PORT,
    [{ key: 'short/setting-07', value: 'instance-first' }],
    'delivered while server is legacy',
  );
  await gate(PORT, rF, ['svc-c']);
  await waitConverged(PORT, ['svc-c']);
  hardKill(legacyC);
  await sleep(150);
  // New instance, old server: hello carries v2 but the server uses v1 only.
  const newC = startInstance(2, 'svc-c', instanceDirF, PORT);
  await waitConnected(newC);
  await waitConverged(PORT, ['svc-c']);
  const instanceFirstState = readInstanceState(instanceDirF, 'svc-c');
  check(
    'new instance talks v1 to the legacy server and applies the release',
    instanceFirstState.config['short/setting-07'] === 'instance-first' &&
      instanceFirstState.schemaVersion === 2,
  );
  // Full snapshot equivalence: durable legacy read vs new instance content.
  const legacyRead = await readConfig(PORT, 'svc-c');
  check(
    'full config is value-for-value identical across the version boundary',
    digestConfigV2(normalizeConfig(legacyRead.config)) ===
      digestConfigV2(instanceFirstState.config),
  );
  // Now upgrade the server too; the already-new instance must reconverge.
  hardKill(newC);
  hardKill(legacyServerF);
  await sleep(200);
  const newServerF = startServer(2, serverDirF, PORT);
  await waitServerStarted(newServerF);
  const newC2 = startInstance(2, 'svc-c', instanceDirF, PORT);
  await waitConnected(newC2);
  await waitConverged(PORT, ['svc-c']);
  const finalF = readInstanceState(instanceDirF, 'svc-c');
  const expectedF: Config = normalizeConfig({
    ...fixtures.initialConfig,
    'short/setting-07': 'instance-first',
  });
  check(
    'after both sides upgrade, convergence is exact under the v2 digest',
    digestConfigV2(finalF.config) === digestConfigV2(expectedF) && finalF.version >= 1,
  );
  hardKill(newC2);
  hardKill(newServerF);
  await sleep(250);

  // --- G. 32 KiB reconnect budget under both upgrade orders -----------------
  console.log('\n[G] small-diff reconnect stays within 32 KiB in both upgrade orders');

  // G1: server-first. Legacy history with >100 rotations, then new server.
  const dirG1 = path.join(ROOT, 'case-g1');
  const srvG1 = path.join(dirG1, 'server');
  const instG1 = path.join(dirG1, 'instances');
  fs.mkdirSync(srvG1, { recursive: true });
  fs.mkdirSync(instG1, { recursive: true });
  {
    const srv = startServer(1, srvG1, PORT);
    await waitServerStarted(srv);
    const inst = startInstance(1, 'svc-c', instG1, PORT);
    await waitConnected(inst);
    await waitConverged(PORT, ['svc-c']);
    hardKill(inst);
    await sleep(150);
    for (const rel of fixtures.rotationReleases) {
      const id = await createRelease(PORT, rel.ops, rel.note);
      await gate(PORT, id, ['svc-c']);
    }
    const restoreId = await createRelease(PORT, fixtures.restoreRelease.ops, 'restore');
    await gate(PORT, restoreId, ['svc-c']);
    hardKill(srv);
    await sleep(200);
    const upgraded = startServer(2, srvG1, PORT);
    await waitServerStarted(upgraded);
    const m = await measureReconnect(1, 'svc-c', instG1, PORT);
    console.log(
      `    server-first reconnect: ${m.bytes} B total ` +
        `(instance->server ${m.sent} B, server->instance ${m.received} B; budget ${BYTE_BUDGET})`,
    );
    check(
      'server-first: legacy instance reconnect after 103 changes fits 32 KiB',
      m.bytes <= BYTE_BUDGET,
      `${m.bytes} bytes (sent ${m.sent}, received ${m.received})`,
    );
    hardKill(m.proc);
    hardKill(upgraded);
    await sleep(250);
  }

  // G2: instance-first. Same history, but the instance is upgraded while the
  // server remains legacy; measure its reconnect, then upgrade the server.
  const dirG2 = path.join(ROOT, 'case-g2');
  const srvG2 = path.join(dirG2, 'server');
  const instG2 = path.join(dirG2, 'instances');
  fs.mkdirSync(srvG2, { recursive: true });
  fs.mkdirSync(instG2, { recursive: true });
  {
    const srv = startServer(1, srvG2, PORT);
    await waitServerStarted(srv);
    const inst = startInstance(1, 'svc-c', instG2, PORT);
    await waitConnected(inst);
    await waitConverged(PORT, ['svc-c']);
    hardKill(inst);
    await sleep(150);
    for (const rel of fixtures.rotationReleases) {
      const id = await createRelease(PORT, rel.ops, rel.note);
      await gate(PORT, id, ['svc-c']);
    }
    const restoreId = await createRelease(PORT, fixtures.restoreRelease.ops, 'restore');
    await gate(PORT, restoreId, ['svc-c']);
    // Instance upgraded first; server still generation 1.
    const m = await measureReconnect(2, 'svc-c', instG2, PORT);
    console.log(
      `    instance-first reconnect (legacy server): ${m.bytes} B total ` +
        `(instance->server ${m.sent} B, server->instance ${m.received} B; budget ${BYTE_BUDGET})`,
    );
    check(
      'instance-first: new instance reconnect against legacy server fits 32 KiB',
      m.bytes <= BYTE_BUDGET,
      `${m.bytes} bytes (sent ${m.sent}, received ${m.received})`,
    );
    hardKill(m.proc);
    hardKill(srv);
    await sleep(200);
    const upgraded = startServer(2, srvG2, PORT);
    await waitServerStarted(upgraded);
    const m2 = await measureReconnect(2, 'svc-c', instG2, PORT);
    console.log(
      `    double-upgrade reconvergence: ${m2.bytes} B total ` +
        `(instance->server ${m2.sent} B, server->instance ${m2.received} B; budget ${BYTE_BUDGET})`,
    );
    check(
      'after the server is also upgraded, reconvergence still fits 32 KiB',
      m2.bytes <= BYTE_BUDGET,
      `${m2.bytes} bytes`,
    );
    hardKill(m2.proc);
    hardKill(upgraded);
    const finalState = readInstanceState(instG2, 'svc-c');
    const expectedFinal: Config = normalizeConfig({ ...fixtures.initialConfig });
    delete expectedFinal[fixtures.shortKeyNames[2]!];
    expectedFinal[fixtures.shortKeyNames[0]!] = 'restored-alpha';
    expectedFinal[fixtures.shortKeyNames[1]!] = 'restored-beta';
    expectedFinal['short/added-extra'] = 'final-only';
    check(
      'double-upgrade final config equals the predicted outcome value-for-value',
      digestConfigV2(finalState.config) === digestConfigV2(expectedFinal),
    );
  }

  // --- summary --------------------------------------------------------------
  const elapsed = Date.now() - startedAt;
  console.log('\n================ summary ================');
  console.log(`checks passed=${passed} failed=${failed}`);
  console.log(`elapsed=${elapsed}ms (budget 180000ms)`);
  console.log(`artifacts retained at ${ROOT}`);
  if (failures.length) {
    console.log('failures:');
    for (const f of failures) console.log(`  - ${f}`);
  }
  for (const mp of children) hardKill(mp);
  setTimeout(() => process.exit(failed === 0 ? 0 : 1), 200);
}

main().catch((err) => {
  console.error('upgrade verifier crashed:', err);
  for (const mp of children) hardKill(mp);
  setTimeout(() => process.exit(1), 200);
});
