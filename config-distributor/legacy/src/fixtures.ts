/**
 * Reproducible local fixtures, all derived from one fixed integer seed.
 *
 * - 32 "large" keys holding incompressible random base64 blobs.
 * - Initial large values total exactly 32 * 32 KiB = 1 MiB (the spec asks
 *   for at least 1 MiB of hard-to-compress data).
 * - Short keys carry the small, human-meaningful settings.
 *
 * The same seed produces byte-identical output on every machine and run,
 * which is what the verifier's correctness checks rely on.
 */
import { Config, ConfigOp } from './protocol';
import { Rng } from './rng';

export const FIXTURE_SEED = 20261128;
export const LARGE_KEY_COUNT = 32;
export const LARGE_VALUE_BYTES = 32 * 1024; // raw random bytes per large value
export const SHORT_KEY_COUNT = 40;
export const INSTANCE_IDS = ['svc-a', 'svc-b', 'svc-c'];

export interface Fixtures {
  seed: number;
  initialConfig: Config;
  largeKeyNames: string[];
  shortKeyNames: string[];
  /** Total byte size of the large values alone. */
  largeValueTotalBytes: number;
  /**
   * The deterministic disconnect scenario:
   *  - rotationReleases: >100 releases, each mutating one large key,
   *  - restoreRelease: restores every large key to its initial value and
   *    leaves exactly 4 real short-key differences.
   */
  rotationReleases: { ops: ConfigOp[]; note: string }[];
  restoreRelease: { ops: ConfigOp[]; note: string };
  /** The four short keys that differ between initial and final config. */
  finalShortDiffs: { key: string; kind: 'set' | 'delete' | 'add' }[];
}

export function largeKeyName(i: number): string {
  return `large/bucket-${String(i).padStart(2, '0')}`;
}

export function shortKeyName(i: number): string {
  return `short/setting-${String(i).padStart(2, '0')}`;
}

export function buildFixtures(seed: number = FIXTURE_SEED): Fixtures {
  const rng = new Rng(seed);
  const initialConfig: Config = {};
  const largeKeyNames: string[] = [];
  let largeValueTotalBytes = 0;

  // Large, incompressible values first (stable generation order).
  for (let i = 0; i < LARGE_KEY_COUNT; i++) {
    const key = largeKeyName(i);
    const value = rng.bytes(LARGE_VALUE_BYTES).toString('base64');
    initialConfig[key] = value;
    largeKeyNames.push(key);
    largeValueTotalBytes += Buffer.byteLength(value);
  }

  const shortKeyNames: string[] = [];
  for (let i = 0; i < SHORT_KEY_COUNT; i++) {
    const key = shortKeyName(i);
    initialConfig[key] = `v${rng.int(1, 9999)}`;
    shortKeyNames.push(key);
  }

  // >100 target changes while an instance is disconnected.
  const ROTATIONS = 102;
  const rotationReleases: { ops: ConfigOp[]; note: string }[] = [];
  for (let r = 0; r < ROTATIONS; r++) {
    const idx = r % LARGE_KEY_COUNT;
    // Distinct replacement blob each time (also seed-derived).
    const blob = rng.base64Blob(4096);
    rotationReleases.push({
      ops: [{ key: largeKeyName(idx), value: blob }],
      note: `rotation ${r + 1}/${ROTATIONS} -> ${largeKeyName(idx)}`,
    });
  }

  // Restore: every large key goes back to its exact initial value, plus
  // exactly four real short-key differences.
  const restoreOps: ConfigOp[] = largeKeyNames.map((k) => ({
    key: k,
    value: initialConfig[k],
  }));
  restoreOps.push({ key: shortKeyName(0), value: 'restored-alpha' });
  restoreOps.push({ key: shortKeyName(1), value: 'restored-beta' });
  restoreOps.push({ key: shortKeyName(2) }); // delete
  restoreOps.push({ key: 'short/added-extra', value: 'final-only' }); // add

  const finalShortDiffs: Fixtures['finalShortDiffs'] = [
    { key: shortKeyName(0), kind: 'set' },
    { key: shortKeyName(1), kind: 'set' },
    { key: shortKeyName(2), kind: 'delete' },
    { key: 'short/added-extra', kind: 'add' },
  ];

  return {
    seed,
    initialConfig,
    largeKeyNames,
    shortKeyNames,
    largeValueTotalBytes,
    rotationReleases,
    restoreRelease: { ops: restoreOps, note: 'restore initial large values; 4 short diffs' },
    finalShortDiffs,
  };
}
