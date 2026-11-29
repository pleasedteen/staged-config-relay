import { createHash } from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import { Config, ConfigOp } from './protocol';

// ---------------------------------------------------------------------------
// Null-prototype config objects
// ---------------------------------------------------------------------------
//
// A config is a string -> string map. Storing it on a plain object makes
// special keys such as "__proto__" behave differently from ordinary keys
// (an assignment can mutate Object.prototype; a later read may come back from
// the prototype chain instead of the own entry). Every config in the system
// is therefore kept on an object with no prototype.

/** Create an empty config map that safely accepts "__proto__" and friends. */
export function emptyConfig(): Config {
  return Object.create(null) as Config;
}

/**
 * Turn any parsed JSON object into a safe config map. Own enumerable string
 * entries are copied verbatim; the prototype chain is dropped. Keys and values
 * that are not strings are rejected instead of coerced.
 */
export function normalizeConfig(input: unknown): Config {
  const out = emptyConfig();
  if (input === null || typeof input !== 'object' || Array.isArray(input)) {
    throw new Error('config must be a JSON object of string keys to string values');
  }
  for (const key of Object.keys(input as Record<string, unknown>)) {
    const value = (input as Record<string, unknown>)[key];
    if (typeof value !== 'string') {
      throw new Error(`config value for key ${JSON.stringify(key)} must be a string`);
    }
    out[key] = value;
  }
  return out;
}

/** Validate one operation: non-empty string key, string value or a delete. */
export function validateOps(ops: unknown): asserts ops is ConfigOp[] {
  if (!Array.isArray(ops) || ops.length === 0) {
    throw new Error('a release must contain at least one operation');
  }
  for (const op of ops) {
    if (op === null || typeof op !== 'object') {
      throw new Error('every operation must be an object {key, value?}');
    }
    const o = op as Record<string, unknown>;
    if (typeof o.key !== 'string' || o.key.length === 0) {
      throw new Error('every operation needs a non-empty string key');
    }
    // An explicit undefined / missing value means "delete"; any present value
    // must be a string so it survives verbatim on the wire and on disk.
    if (!(o.value === undefined || typeof o.value === 'string')) {
      throw new Error(`value for key ${JSON.stringify(o.key)} must be a string or omitted`);
    }
  }
}

// ---------------------------------------------------------------------------
// Digests
// ---------------------------------------------------------------------------

/**
 * Legacy digest (format v1), retained byte-for-byte for mixed-version
 * interoperability with peers that have not been upgraded.
 *
 * KNOWN AMBIGUITY: the framing is just marker strings inside a concatenated
 * stream, so a key or value that itself contains the markers can produce the
 * same digest for two distinct configs. New code must never use this digest
 * to decide whether two configs are equal; use {@link digestConfigV2} for
 * that. v1 is computed only when talking to an old peer.
 */
export function digestConfigV1(config: Config): string {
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

/**
 * Current digest (format v2): length-prefixed canonical encoding.
 *
 *   sha256( concat over sorted keys of
 *             uint32BE(keylen) || keyUtf8 || uint32BE(vallen) || valueUtf8 )
 *
 * The explicit lengths make the encoding injective: no content of a key or
 * value (NUL bytes, marker text, "__proto__", separator characters, ...) can
 * be re-parsed as framing, so two distinct configs always get two distinct
 * digests. Key order remains irrelevant because keys are sorted first.
 */
export function digestConfigV2(config: Config): string {
  const keys = Object.keys(config).sort();
  const h = createHash('sha256');
  for (const k of keys) {
    const keyBytes = Buffer.from(k, 'utf8');
    const valueBytes = Buffer.from(config[k] as string, 'utf8');
    const lenPrefix = Buffer.alloc(8);
    lenPrefix.writeUInt32BE(keyBytes.length, 0);
    lenPrefix.writeUInt32BE(valueBytes.length, 4);
    h.update(lenPrefix);
    h.update(keyBytes);
    h.update(valueBytes);
  }
  return h.digest('hex');
}

/** Current canonical digest used for all equality decisions and storage. */
export function digestConfig(config: Config): string {
  return digestConfigV2(config);
}

export function cloneConfig(config: Config): Config {
  const out = emptyConfig();
  for (const k of Object.keys(config)) out[k] = config[k];
  return out;
}

/**
 * Apply a set of operations onto a config, returning a new null-prototype
 * object. A missing/undefined value deletes the key; a string value sets it
 * verbatim. "__proto__" and any other special key is handled as an ordinary
 * own property because the target has no prototype.
 */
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
