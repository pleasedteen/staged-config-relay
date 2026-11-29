/**
 * Server-side durable state.
 *
 * Persistence model (no external database):
 *   - events.log   append-only, fsynced JSONL event stream (source of truth)
 *   - state.json   atomically written derived-state checkpoint
 *   - blobs/<hex>  content-addressed full configuration snapshots
 *
 * Every mutating command first writes any new blob, then appends and fsyncs
 * one event, then updates the in-memory projection and checkpoints state.json.
 * A SIGKILL at any point leaves either the old or the new durable state;
 * startup replays the event log and converges deterministically.
 *
 * Schema history:
 *   v1 (legacy) keyed snapshots by an ambiguous digest: two distinct configs
 *               could share one digest and therefore one blob, one target
 *               version and one digest->version index entry.
 *   v2 (current) keys snapshots by an unambiguous length-framed digest and
 *               keeps the legacy digest only as a secondary lookup for mixed
 *               version fleets. A v1 data directory is migrated in place by
 *               replaying the event log; no event is rewritten and no
 *               instance-side reset is involved.
 */
import * as fs from 'fs';
import * as path from 'path';
import {
  Config,
  ConfigOp,
  InstanceInfo,
  Release,
  ReleaseStatus,
} from './protocol';
import {
  applyOps,
  atomicWriteFileSync,
  digestConfigV1,
  digestConfigV2,
  emptyConfig,
  ensureDir,
  normalizeConfig,
  nowMs,
  readJsonFile,
  validateOps,
} from './util';
import { INSTANCE_IDS } from './fixtures';

export const STORE_SCHEMA_VERSION = 2;

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

export type DomainEvent =
  | { type: 'init'; at: number; seed: number; initialConfig: Config; instances: string[] }
  | { type: 'release-created'; at: number; releaseId: string; note: string; ops: ConfigOp[] }
  | { type: 'release-gated'; at: number; releaseId: string; instanceIds: string[] }
  | { type: 'release-paused'; at: number; releaseId: string }
  | { type: 'release-resumed'; at: number; releaseId: string }
  | { type: 'release-withdrawn'; at: number; releaseId: string }
  | {
      type: 'ack';
      at: number;
      instanceId: string;
      version: number;
      digest: string;
      /** Present on events written by generation-2 servers. */
      digestV2?: string;
    };

interface InstanceRecord {
  id: string;
  ackedVersion: number;
  targetVersion: number;
  ackedDigest: string | null;
  ackedDigestV2: string | null;
  lastSeenAt: number | null;
}

interface PersistedState {
  schemaVersion: number;
  eventCount: number;
  seed: number;
  initialConfig: Config;
  instances: Record<string, InstanceRecord>;
  releases: Record<string, Release>;
  releaseOrder: string[];
  releaseCounter: number;
  /** Per instance, next monotonic version number to assign. */
  nextVersion: Record<string, number>;
  /** instance -> version -> v2 blob hash */
  versions: Record<string, Record<number, string>>;
  /** instance -> unambiguous v2 digest -> version (primary baseline lookup) */
  digestIndex: Record<string, Record<string, number>>;
  /**
   * instance -> legacy v1 digest -> version. Ambiguous by construction; a
   * lookup here is only trusted when the reported version matches.
   */
  digestIndexV1: Record<string, Record<string, number>>;
  /** instance -> current target { version, v2 digest, v1 digest } */
  targets: Record<
    string,
    { version: number; digest: string; digestV1: string }
  >;
}

export class Store {
  private state: PersistedState;
  private readonly blobDir: string;
  private readonly eventFile: string;
  private readonly stateFile: string;
  private eventStream: fs.WriteStream | null = null;

  private constructor(dataDir: string, state: PersistedState) {
    this.blobDir = path.join(dataDir, 'blobs');
    this.eventFile = path.join(dataDir, 'events.log');
    this.stateFile = path.join(dataDir, 'state.json');
    this.state = state;
    ensureDir(this.blobDir);
  }

  // -------------------------------------------------------------------------
  // Construction / recovery / in-place migration
  // -------------------------------------------------------------------------

  static create(dataDir: string): Store {
    ensureDir(dataDir);
    const eventFile = path.join(dataDir, 'events.log');
    const stateFile = path.join(dataDir, 'state.json');
    const events = fs.existsSync(eventFile)
      ? fs
          .readFileSync(eventFile, 'utf8')
          .split('\n')
          .filter((l) => l.trim().length > 0)
          .map((l) => JSON.parse(l) as DomainEvent)
      : [];

    let state: PersistedState | null = null;
    if (fs.existsSync(stateFile)) {
      const checkpoint = readJsonFile<PersistedState | null>(stateFile, null);
      // A checkpoint is only reused when it is the current schema AND exactly
      // matches the log. Any older-schema checkpoint (or torn one) is ignored
      // and rebuilt deterministically from events: that replay is the
      // in-place migration. Event history is the sole source of truth.
      if (
        checkpoint &&
        checkpoint.schemaVersion === STORE_SCHEMA_VERSION &&
        checkpoint.eventCount === events.length
      ) {
        state = checkpoint;
      }
    }

    if (!state) {
      if (events.length === 0) {
        throw new Error(`store not initialized in ${dataDir} (run bootstrap first)`);
      }
      state = Store.replay(events, dataDir);
      atomicWriteFileSync(stateFile, JSON.stringify(state));
    }

    const store = new Store(dataDir, state);
    store.openEventStream(events.length);
    return store;
  }

  /** Initialize a brand new store with the seed-derived initial config. */
  static bootstrap(dataDir: string, seed: number, rawInitialConfig: Config): Store {
    ensureDir(dataDir);
    const eventFile = path.join(dataDir, 'events.log');
    if (fs.existsSync(eventFile) && fs.statSync(eventFile).size > 0) {
      return Store.create(dataDir);
    }
    // Normalize before the event is ever written so special keys are safe.
    const initialConfig = normalizeConfig(rawInitialConfig);
    const initEvent: DomainEvent = {
      type: 'init',
      at: nowMs(),
      seed,
      initialConfig,
      instances: [...INSTANCE_IDS],
    };
    const state = Store.replay([initEvent], dataDir);
    atomicWriteFileSync(path.join(dataDir, 'state.json'), JSON.stringify(state));
    // Write the event log last so an interrupted bootstrap never looks committed.
    const fd = fs.openSync(eventFile, 'w');
    fs.writeSync(fd, JSON.stringify(initEvent) + '\n');
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    const store = new Store(dataDir, state);
    store.openEventStream(1);
    return store;
  }

  private openEventStream(existing: number): void {
    this.eventStream = fs.createWriteStream(this.eventFile, { flags: 'a' });
    this.eventStream.on('error', (err) => {
      throw err;
    });
    if (this.state.eventCount !== existing) {
      // Defensive: checkpoint and log must agree before accepting writes.
      throw new Error('event stream length mismatch on open');
    }
  }

  private static replay(events: DomainEvent[], dataDir: string): PersistedState {
    const blobDir = path.join(dataDir, 'blobs');
    ensureDir(blobDir);
    let st: PersistedState | null = null;

    const writeBlob = (config: Config): string => {
      const digest = digestConfigV2(config);
      const file = path.join(blobDir, digest);
      if (!fs.existsSync(file)) {
        atomicWriteFileSync(file, JSON.stringify(config));
      }
      return digest;
    };

    for (const ev of events) {
      switch (ev.type) {
        case 'init': {
          const initialConfig = normalizeConfig(ev.initialConfig);
          const digest0 = writeBlob(initialConfig);
          const digestV10 = digestConfigV1(initialConfig);
          st = {
            schemaVersion: STORE_SCHEMA_VERSION,
            eventCount: 0,
            seed: ev.seed,
            initialConfig,
            instances: {},
            releases: {},
            releaseOrder: [],
            releaseCounter: 0,
            nextVersion: {},
            versions: {},
            digestIndex: {},
            digestIndexV1: {},
            targets: {},
          };
          for (const id of ev.instances) {
            st.instances[id] = {
              id,
              ackedVersion: 0,
              targetVersion: 0,
              ackedDigest: digest0,
              ackedDigestV2: digest0,
              lastSeenAt: null,
            };
            st.nextVersion[id] = 1;
            st.versions[id] = { 0: digest0 };
            st.digestIndex[id] = { [digest0]: 0 };
            st.digestIndexV1[id] = { [digestV10]: 0 };
            st.targets[id] = { version: 0, digest: digest0, digestV1: digestV10 };
          }
          break;
        }
        case 'release-created': {
          const s = st!;
          validateOps(ev.ops);
          s.releases[ev.releaseId] = {
            id: ev.releaseId,
            createdAt: ev.at,
            note: ev.note,
            ops: ev.ops.map((op) =>
              op.value === undefined ? { key: op.key } : { key: op.key, value: op.value },
            ),
            status: 'active',
            gatedInstances: [],
            gatedAt: {},
            ackedVersions: {},
          };
          s.releaseOrder.push(ev.releaseId);
          break;
        }
        case 'release-gated': {
          const s = st!;
          const release = s.releases[ev.releaseId];
          for (const id of ev.instanceIds) {
            if (!release.gatedInstances.includes(id)) {
              release.gatedInstances.push(id);
              release.gatedAt[id] = ev.at;
            }
            if (!s.instances[id]) throw new Error(`unknown instance ${id}`);
          }
          for (const id of ev.instanceIds) Store.recomputeTarget(s, id, writeBlob);
          break;
        }
        case 'release-paused':
          st!.releases[ev.releaseId].status = 'paused';
          break;
        case 'release-resumed':
          st!.releases[ev.releaseId].status = 'active';
          break;
        case 'release-withdrawn': {
          const s = st!;
          const release = s.releases[ev.releaseId];
          release.status = 'withdrawn';
          for (const id of release.gatedInstances) {
            Store.recomputeTarget(s, id, writeBlob);
          }
          break;
        }
        case 'ack': {
          const s = st!;
          const rec = s.instances[ev.instanceId];
          // Generation-2 events carry the unambiguous v2 digest directly.
          // For a legacy event (v1 only) the version number is the anchor:
          // resolve the v2 digest of that exact version's own snapshot,
          // rather than assuming the acked content equals today's target.
          const v2 =
            ev.digestV2 ??
            s.versions[ev.instanceId]?.[ev.version] ??
            s.targets[ev.instanceId].digest;
          rec.ackedVersion = ev.version;
          rec.ackedDigest = v2;
          rec.ackedDigestV2 = v2;
          // Every release gated for this instance is now part of the confirmed
          // effective config; record confirmation on those still unconfirmed.
          for (const rid of s.releaseOrder) {
            const r = s.releases[rid];
            if (r.gatedInstances.includes(ev.instanceId) && r.ackedVersions[ev.instanceId] === undefined) {
              r.ackedVersions[ev.instanceId] = ev.version;
            }
          }
          break;
        }
      }
      st!.eventCount++;
    }
    if (!st) throw new Error('cannot replay empty event log');
    return st;
  }

  /**
   * Fold the initial config with every non-withdrawn release gated for this
   * instance, in release creation order, and assign the target version.
   *
   * A new version is allocated exactly when the folded content (compared by
   * the unambiguous v2 digest) actually changes. Two configs that collided
   * under the legacy digest are different contents here and therefore get
   * distinct, monotonically increasing versions.
   */
  private static recomputeTarget(
    s: PersistedState,
    instanceId: string,
    writeBlob: (config: Config) => string,
  ): void {
    // Fold in release creation order. Every intermediate map is built via
    // applyOps on null-prototype objects, so special keys ("__proto__", keys
    // containing delimiters or NUL bytes) stay ordinary own entries all the
    // way through and are delivered verbatim.
    let folded: Config = emptyConfig();
    for (const k of Object.keys(s.initialConfig)) folded[k] = s.initialConfig[k];
    for (const rid of s.releaseOrder) {
      const r = s.releases[rid];
      if (r.status === 'withdrawn') continue;
      if (!r.gatedInstances.includes(instanceId)) continue;
      folded = applyOps(folded, r.ops);
    }
    const digestV2 = writeBlob(folded);
    const digestV1 = digestConfigV1(folded);
    const prev = s.targets[instanceId];
    if (prev && prev.digest === digestV2) {
      // Content identical under the unambiguous digest: reuse the version.
      s.instances[instanceId].targetVersion = prev.version;
      return;
    }
    const version = s.nextVersion[instanceId]++;
    s.versions[instanceId][version] = digestV2;
    s.digestIndex[instanceId][digestV2] = version;
    // The legacy index may alias several versions to one ambiguous digest;
    // the first version that produced it remains the recorded entry and
    // callers cross-check with the instance-reported version.
    if (s.digestIndexV1[instanceId][digestV1] === undefined) {
      s.digestIndexV1[instanceId][digestV1] = version;
    }
    s.targets[instanceId] = { version, digest: digestV2, digestV1 };
    s.instances[instanceId].targetVersion = version;
  }

  private writeBlob(config: Config): string {
    const digest = digestConfigV2(config);
    const file = path.join(this.blobDir, digest);
    if (!fs.existsSync(file)) {
      atomicWriteFileSync(file, JSON.stringify(config));
    }
    return digest;
  }

  private append(ev: DomainEvent, mutate: () => void): void {
    if (!this.eventStream) throw new Error('store is not open for writes');
    const line = JSON.stringify(ev) + '\n';
    // Synchronous append+fsync: durability under SIGKILL, low complexity,
    // and the event volume here (a few hundred) makes cost negligible.
    const fd = fs.openSync(this.eventFile, 'a');
    try {
      fs.writeSync(fd, line);
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    mutate();
    this.state.eventCount++;
    atomicWriteFileSync(this.stateFile, JSON.stringify(this.state));
  }

  // -------------------------------------------------------------------------
  // Commands
  // -------------------------------------------------------------------------

  createRelease(ops: ConfigOp[], note: string): string {
    validateOps(ops);
    const id = `R${String(++this.state.releaseCounter).padStart(4, '0')}`;
    const safeOps: ConfigOp[] = ops.map((op) =>
      op.value === undefined ? { key: op.key } : { key: op.key, value: op.value },
    );
    const ev: DomainEvent = {
      type: 'release-created',
      at: nowMs(),
      releaseId: id,
      note,
      ops: safeOps,
    };
    this.append(ev, () => {
      this.state.releases[id] = {
        id,
        createdAt: ev.at,
        note,
        ops: safeOps,
        status: 'active',
        gatedInstances: [],
        gatedAt: {},
        ackedVersions: {},
      };
      this.state.releaseOrder.push(id);
    });
    return id;
  }

  gate(releaseId: string, instanceIds: string[]): void {
    const release = this.requireRelease(releaseId);
    if (release.status === 'withdrawn') throw new Error(`release ${releaseId} is withdrawn`);
    if (release.status === 'paused') {
      throw new Error(`release ${releaseId} is paused; resume it before gating more batches`);
    }
    for (const id of instanceIds) {
      if (!this.state.instances[id]) throw new Error(`unknown instance ${id}`);
      if (release.gatedInstances.includes(id)) {
        throw new Error(`instance ${id} is already gated for release ${releaseId}`);
      }
    }
    const ev: DomainEvent = {
      type: 'release-gated',
      at: nowMs(),
      releaseId,
      instanceIds: [...instanceIds],
    };
    this.append(ev, () => {
      for (const id of instanceIds) {
        release.gatedInstances.push(id);
        release.gatedAt[id] = ev.at;
      }
      for (const id of instanceIds) this.recomputeTargetLive(id);
    });
  }

  pause(releaseId: string): void {
    const release = this.requireRelease(releaseId);
    if (release.status === 'withdrawn') throw new Error(`release ${releaseId} is withdrawn`);
    if (release.status === 'paused') return; // idempotent
    this.append(
      { type: 'release-paused', at: nowMs(), releaseId },
      () => {
        release.status = 'paused';
      },
    );
  }

  resume(releaseId: string): void {
    const release = this.requireRelease(releaseId);
    if (release.status === 'withdrawn') throw new Error(`release ${releaseId} is withdrawn`);
    if (release.status === 'active') return; // idempotent
    this.append(
      { type: 'release-resumed', at: nowMs(), releaseId },
      () => {
        release.status = 'active';
      },
    );
  }

  withdraw(releaseId: string): void {
    const release = this.requireRelease(releaseId);
    if (release.status === 'withdrawn') return; // idempotent
    const affected = [...release.gatedInstances];
    this.append(
      { type: 'release-withdrawn', at: nowMs(), releaseId },
      () => {
        release.status = 'withdrawn';
        for (const id of affected) this.recomputeTargetLive(id);
      },
    );
  }

  recordAck(instanceId: string, version: number, digestV2: string, digestV1: string): void {
    const rec = this.state.instances[instanceId];
    if (!rec) throw new Error(`unknown instance ${instanceId}`);
    const target = this.state.targets[instanceId];
    if (version !== target.version) {
      throw new Error(
        `ack mismatch for ${instanceId}: got v${version}, target v${target.version}`,
      );
    }
    // Generation-2 instances prove content with the unambiguous v2 digest.
    // Legacy instances only send the ambiguous v1 digest; version equality
    // plus v1 equality is the strongest check available for them.
    const v2Ok = digestV2 !== '' && digestV2 === target.digest;
    const v1Ok = digestV1 === target.digestV1;
    if (!v1Ok || (digestV2 !== '' && !v2Ok)) {
      throw new Error(
        `ack digest mismatch for ${instanceId}: got v1=${digestV1.slice(0, 8)} v2=${digestV2.slice(0, 8)}, ` +
          `target v1=${target.digestV1.slice(0, 8)} v2=${target.digest.slice(0, 8)}`,
      );
    }
    this.append(
      {
        type: 'ack',
        at: nowMs(),
        instanceId,
        version,
        digest: digestV1,
        digestV2: digestV2 !== '' ? digestV2 : undefined,
      },
      () => {
        rec.ackedVersion = version;
        rec.ackedDigest = target.digest;
        rec.ackedDigestV2 = target.digest;
        for (const rid of this.state.releaseOrder) {
          const r = this.state.releases[rid];
          if (r.gatedInstances.includes(instanceId) && r.ackedVersions[instanceId] === undefined) {
            r.ackedVersions[instanceId] = version;
          }
        }
      },
    );
  }

  touchInstance(instanceId: string): void {
    const rec = this.state.instances[instanceId];
    if (rec) rec.lastSeenAt = nowMs();
  }

  private recomputeTargetLive(instanceId: string): void {
    Store.recomputeTarget(this.state, instanceId, (c) => this.writeBlob(c));
  }

  // -------------------------------------------------------------------------
  // Queries
  // -------------------------------------------------------------------------

  private requireRelease(releaseId: string): Release {
    const r = this.state.releases[releaseId];
    if (!r) throw new Error(`unknown release ${releaseId}`);
    return r;
  }

  getRelease(releaseId: string): Release {
    return this.requireRelease(releaseId);
  }

  listReleases(): Release[] {
    return this.state.releaseOrder.map((id) => this.state.releases[id]);
  }

  getInstanceInfo(connected: Set<string>): InstanceInfo[] {
    return Object.values(this.state.instances).map((r): InstanceInfo => {
      return {
        id: r.id,
        ackedVersion: r.ackedVersion,
        targetVersion: r.targetVersion,
        ackedDigest: r.ackedDigest,
        connected: connected.has(r.id),
        lastSeenAt: r.lastSeenAt,
      };
    });
  }

  getTarget(instanceId: string): { version: number; digest: string; digestV1: string } {
    const t = this.state.targets[instanceId];
    if (!t) throw new Error(`unknown instance ${instanceId}`);
    return { ...t };
  }

  /**
   * Resolve the baseline snapshot version for a reconnecting instance.
   *
   * @param reportedVersion  version the instance claims to hold
   * @param digestV2         unambiguous digest it computed ('' if legacy)
   * @param digestV1         legacy digest it computed
   * @returns the version whose blob matches the instance content, or
   *          undefined when the server cannot identify the baseline (the
   *          caller then sends one bounded full snapshot).
   */
  resolveBaselineVersion(
    instanceId: string,
    reportedVersion: number,
    digestV2: string,
    digestV1: string,
  ): number | undefined {
    // Preferred path: the v2 digest is unique and needs no cross-check.
    if (digestV2) {
      const v = this.state.digestIndex[instanceId]?.[digestV2];
      if (v !== undefined) return v;
    }
    // The instance may hold a version the server never assigned as a target
    // (legacy ambiguity left it on merged content): trust its reported
    // version whenever that version's blob really has the claimed v1 digest.
    const knownHash = this.state.versions[instanceId]?.[reportedVersion];
    if (knownHash !== undefined) {
      const knownConfig = this.loadConfigForVersion(instanceId, reportedVersion);
      if (digestConfigV1(knownConfig) === digestV1) {
        return reportedVersion;
      }
    }
    // Last resort: the legacy index, only when its entry agrees with the
    // version the instance itself reports.
    const legacy = this.state.digestIndexV1[instanceId]?.[digestV1];
    if (legacy !== undefined && legacy === reportedVersion) return legacy;
    return undefined;
  }

  loadConfigForVersion(instanceId: string, version: number): Config {
    const hash = this.state.versions[instanceId]?.[version];
    if (!hash) throw new Error(`no snapshot for ${instanceId} v${version}`);
    return normalizeConfig(readJsonFile<unknown>(path.join(this.blobDir, hash), null));
  }

  /** Last confirmed full config (durable; available while the instance is offline). */
  loadAckedConfig(instanceId: string): {
    version: number;
    digest: string;
    digestV1: string;
    config: Config;
  } {
    const rec = this.state.instances[instanceId];
    if (!rec) throw new Error(`unknown instance ${instanceId}`);
    const config = this.loadConfigForVersion(instanceId, rec.ackedVersion);
    return {
      version: rec.ackedVersion,
      digest: rec.ackedDigestV2 ?? digestConfigV2(config),
      digestV1: digestConfigV1(config),
      config,
    };
  }

  get seed(): number {
    return this.state.seed;
  }

  get instanceIds(): string[] {
    return Object.keys(this.state.instances);
  }

  get eventCount(): number {
    return this.state.eventCount;
  }

  /** Snapshot of release status used by the progress report. */
  getProgress(connected: Set<string>) {
    const batches = this.state.releaseOrder.map((rid) => {
      const r = this.state.releases[rid];
      const acked: Record<string, number | null> = {};
      const pending: string[] = [];
      for (const id of r.gatedInstances) {
        const v = r.ackedVersions[id];
        if (v === undefined) {
          acked[id] = null;
          pending.push(id);
        } else {
          acked[id] = v;
        }
      }
      return {
        releaseId: r.id,
        note: r.note,
        status: r.status as ReleaseStatus,
        createdAt: r.createdAt,
        gatedInstances: [...r.gatedInstances],
        acked,
        pending,
      };
    });
    return { instances: this.getInstanceInfo(connected), batches };
  }
}
