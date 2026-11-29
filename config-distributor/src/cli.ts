#!/usr/bin/env node
/**
 * Operator CLI.
 *
 * Usage examples:
 *   cli status --port 7801
 *   cli create --set k=v --delete old --note "change"
 *   cli gate R0001 --instances svc-a,svc-b
 *   cli pause R0001 | resume R0001 | withdraw R0001
 *   cli releases
 *   cli read svc-a [--live]
 */
import { ConfigOp, ControlRequest } from './protocol';
import { callServer } from './control-client';

const args = process.argv.slice(2);
const cmd = args[0];
const rest = args.slice(1);

const opt = (name: string, fallback?: string): string => {
  const i = rest.indexOf(`--${name}`);
  return i >= 0 && i + 1 < rest.length ? rest[i + 1]! : (fallback as string);
};
const has = (name: string): boolean => rest.includes(`--${name}`);
const valueFlags = new Set(['--set', '--delete', '--note', '--instances', '--port', '--host', '--file', '--version', '--digest']);
const positional: string[] = [];
for (let i = 0; i < rest.length; i++) {
  const token = rest[i]!;
  if (token.startsWith('--')) {
    if (valueFlags.has(token)) i++; // skip the flag's value
    continue;
  }
  positional.push(token);
}

const host = opt('host', '127.0.0.1');
const port = Number(opt('port', '7801'));

function parseOps(): ConfigOp[] {
  const ops: ConfigOp[] = [];
  for (let i = 0; i < rest.length; i++) {
    if (rest[i] === '--set') {
      const pair = rest[++i] ?? '';
      const eq = pair.indexOf('=');
      if (eq <= 0) throw new Error('--set expects key=value');
      ops.push({ key: pair.slice(0, eq), value: pair.slice(eq + 1) });
    } else if (rest[i] === '--delete') {
      ops.push({ key: rest[++i]! });
    } else if (rest[i] === '--file') {
      // eslint-disable-next-line @typescript-eslint/no-var-requires
      const fs = require('fs') as typeof import('fs');
      ops.push(...(JSON.parse(fs.readFileSync(rest[++i]!, 'utf8')) as ConfigOp[]));
    }
  }
  return ops;
}

async function main(): Promise<void> {
  let request: ControlRequest;
  switch (cmd) {
    case 'status':
    case 'progress':
      request = { kind: 'progress' };
      break;
    case 'releases':
      request = { kind: 'list-releases' };
      break;
    case 'create': {
      const ops = parseOps();
      request = { kind: 'create-release', ops, note: opt('note', '') };
      break;
    }
    case 'gate': {
      const releaseId = positional[0];
      if (!releaseId) throw new Error('usage: gate <releaseId> --instances a,b');
      const instanceIds = opt('instances', '').split(',').map((s) => s.trim()).filter(Boolean);
      request = { kind: 'gate', releaseId, instanceIds };
      break;
    }
    case 'pause':
      request = { kind: 'pause', releaseId: positional[0]! };
      break;
    case 'resume':
      request = { kind: 'resume', releaseId: positional[0]! };
      break;
    case 'withdraw':
      request = { kind: 'withdraw', releaseId: positional[0]! };
      break;
    case 'read': {
      const instanceId = positional[0];
      if (!instanceId) throw new Error('usage: read <instanceId> [--live]');
      request = { kind: 'read-config', instanceId, live: has('live') };
      break;
    }
    case 'stale-push': {
      const instanceId = positional[0];
      const version = Number(opt('version'));
      if (!instanceId || !Number.isInteger(version)) {
        throw new Error('usage: stale-push <instanceId> --version <n>');
      }
      request = { kind: 'stale-push', instanceId, version };
      break;
    }
    case 'forget-ack': {
      const instanceId = positional[0];
      if (!instanceId) throw new Error('usage: forget-ack <instanceId>');
      request = { kind: 'forget-ack', instanceId };
      break;
    }
    case 'test-ack': {
      const instanceId = positional[0];
      const version = Number(opt('version'));
      const digest = opt('digest');
      if (!instanceId || !Number.isInteger(version) || !digest) {
        throw new Error('usage: test-ack <instanceId> --version <n> --digest <hex>');
      }
      request = { kind: 'test-ack', instanceId, version, digest };
      break;
    }
    default:
      process.stderr.write(
        'commands: status | releases | create | gate | pause | resume | withdraw | read | stale-push | forget-ack | test-ack\n',
      );
      process.exit(2);
  }

  const response = await callServer(host, port, request);
  printResponse(response);
}

function printResponse(res: unknown): void {
  const r = res as { kind?: string } & Record<string, unknown>;
  if (r.kind === 'progress-response') {
    const instances = r.instances as Array<Record<string, unknown>>;
    const batches = r.batches as Array<Record<string, unknown>>;
    console.log('=== instances ===');
    for (const ins of instances) {
      console.log(
        `  ${ins.id}: connected=${ins.connected} acked=v${ins.ackedVersion} target=v${ins.targetVersion}`,
      );
    }
    console.log('=== batches ===');
    for (const b of batches) {
      const acked = b.acked as Record<string, number | null>;
      const parts = Object.entries(acked).map(([id, v]) => `${id}:${v === null ? 'pending' : `v${v}`}`);
      console.log(
        `  ${b.releaseId} [${b.status}] "${b.note}" gated=[${(b.gatedInstances as string[]).join(',')}] (${parts.join(' ')})`,
      );
    }
    return;
  }
  if (r.kind === 'read-config-response') {
    const cfg = r.config as Record<string, string>;
    console.log(`instance=${r.instanceId} version=v${r.version} source=${r.source} digest=${r.digest}`);
    console.log(`keys=${Object.keys(cfg).length}`);
    for (const k of Object.keys(cfg).sort()) {
      const v = cfg[k]!;
      const shown = v.length > 60 ? `${v.slice(0, 57)}...(${v.length}b)` : v;
      console.log(`  ${k} = ${shown}`);
    }
    return;
  }
  if (r.kind === 'releases-response') {
    for (const rel of r.releases as Array<Record<string, unknown>>) {
      console.log(`${rel.id} [${rel.status}] "${rel.note}" ops=${(rel.ops as unknown[]).length}`);
    }
    return;
  }
  console.log(JSON.stringify(r, null, 2));
}

main().catch((err) => {
  process.stderr.write(`error: ${(err as Error).message}\n`);
  process.exit(1);
});
