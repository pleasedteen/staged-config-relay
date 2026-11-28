import { createHash } from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import { Config, ConfigOp } from './protocol';

/** Canonical sha256 over a full config object. Key order independent. */
export function digestConfig(config: Config): string {
  const keys = Object.keys(config).sort();
  const h = createHash('sha256');
  for (const k of keys) {
    h.update('K:');
    h.update(k);
    h.update('\u0000V:');
    h.update(config[k]);
    h.update('\u0000');
  }
  return h.digest('hex');
}

export function cloneConfig(config: Config): Config {
  return { ...config };
}

/** Apply a set of operations onto a config, returning a new object. */
export function applyOps(base: Config, ops: ConfigOp[]): Config {
  const out = cloneConfig(base);
  for (const op of ops) {
    if (op.value === undefined) {
      delete out[op.key];
    } else {
      out[op.key] = op.value;
    }
  }
  return out;
}

/** Minimal JSON-patch-style diff between two full configs. */
export function diffConfigs(from: Config, to: Config): ConfigOp[] {
  const ops: ConfigOp[] = [];
  const keys = new Set([...Object.keys(from), ...Object.keys(to)]);
  for (const key of [...keys].sort()) {
    const inFrom = Object.prototype.hasOwnProperty.call(from, key);
    const inTo = Object.prototype.hasOwnProperty.call(to, key);
    if (!inFrom && inTo) {
      ops.push({ key, value: to[key] });
    } else if (inFrom && !inTo) {
      ops.push({ key });
    } else if (from[key] !== to[key]) {
      ops.push({ key, value: to[key] });
    }
  }
  return ops;
}

/** Ensure a directory exists (recursive). */
export function ensureDir(dir: string): void {
  fs.mkdirSync(dir, { recursive: true });
}

/**
 * Atomic file write: temp file in the same directory, fsync, rename.
 * Survives SIGKILL with either the old or the new file, never a torn one.
 */
export function atomicWriteFileSync(file: string, data: string | Buffer): void {
  ensureDir(path.dirname(file));
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 10)}`;
  const buf = typeof data === 'string' ? Buffer.from(data, 'utf8') : data;
  const fd = fs.openSync(tmp, 'w');
  try {
    fs.writeSync(fd, buf, 0, buf.length, 0);
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  fs.renameSync(tmp, file);
}

export function readJsonFile<T>(file: string, fallback: T): T {
  try {
    return JSON.parse(fs.readFileSync(file, 'utf8')) as T;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return fallback;
    throw err;
  }
}

export function nowMs(): number {
  return Date.now();
}
