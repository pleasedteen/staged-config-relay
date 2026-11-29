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
  digestConfig,
  ensureDir,
  nowMs,
  readJsonFile,
} from './util';
import { INSTANCE_IDS } from './fixtures';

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
  | { type: 'ack'; at: number; instanceId: string; version: number; digest: string };

interface InstanceRecord {
  id: string;
  ackedVersion: number;
  targetVersion: number;
  ackedDigest: string | null;
  lastSeenAt: number | null;
}

interface PersistedState {
  eventCount: number;
  seed: number;
  initialConfig: Config;
  instances: Record<string, InstanceRecord>;
  releases: Record<string, Release>;
  releaseOrder: string[];
  releaseCounter: number;
  /** Per instance, next monotonic version number to assign. */
  nextVersion: Record<string, number>;
  /** instance -> version -> blob hash */
  versions: Record<string, Record<number, string>>;
  /** instance -> digest -> version (baseline lookup for reconnect diffs) */
  digestIndex: Record<string, Record<string, number>>;
  /** instance -> current target { version, digest } */
  targets: Record<string, { version: number; digest: string }>;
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
  // Construction / recovery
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
      if (checkpoint && checkpoint.eventCount === events.length) {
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
  static bootstrap(dataDir: string, seed: number, initialConfig: Config): Store {
    ensureDir(dataDir);
    const eventFile = path.join(dataDir, 'events.log');
    if (fs.existsSync(eventFile) && fs.statSync(eventFile).size > 0) {
      return Store.create(dataDir);
    }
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
      const digest = digestConfig(config);
      const file = path.join(blobDir, digest);
      if (!fs.existsSync(file)) {
        atomicWriteFileSync(file, JSON.stringify(config));
      }
      return digest;
    };

    for (const ev of events) {
      switch (ev.type) {
        case 'init': {
          const digest0 = writeBlob(ev.initialConfig);
          st = {
            eventCount: 0,
            seed: ev.seed,
            initialConfig: ev.initialConfig,
            instances: {},
            releases: {},
            releaseOrder: [],
            releaseCounter: 0,
            nextVersion: {},
            versions: {},
            digestIndex: {},
            targets: {},
          };
          for (const id of ev.instances) {
            st.instances[id] = {
              id,
              ackedVersion: 0,
              targetVersion: 0,
              ackedDigest: digest0,
              lastSeenAt: null,
            };
            st.nextVersion[id] = 1;
            st.versions[id] = { 0: digest0 };
            st.digestIndex[id] = { [digest0]: 0 };
            st.targets[id] = { version: 0, digest: digest0 };
          }
          break;
        }
        case 'release-created': {
          const s = st!;
          s.releases[ev.releaseId] = {
            id: ev.releaseId,
            createdAt: ev.at,
            note: ev.note,
            ops: ev.ops,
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
          rec.ackedVersion = ev.version;
          rec.ackedDigest = ev.digest;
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

  private static recomputeTarget(
    s: PersistedState,
    instanceId: string,
    writeBlob: (config: Config) => string,
  ): void {
    let cfg: Config = { ...s.initialConfig };
    for (const rid of s.releaseOrder) {
      const r = s.releases[rid];
      if (r.status === 'withdrawn') continue;
      if (!r.gatedInstances.includes(instanceId)) continue;
      cfg = applyOps(cfg, r.ops);
    }
    const digest = writeBlob(cfg);
    const prev = s.targets[instanceId];
    if (prev && prev.digest === digest) {
      s.instances[instanceId].targetVersion = prev.version;
      return;
    }
    const version = s.nextVersion[instanceId]++;
    s.versions[instanceId][version] = digest;
    s.digestIndex[instanceId][digest] = version;
    s.targets[instanceId] = { version, digest };
    s.instances[instanceId].targetVersion = version;
  }

  private writeBlob(config: Config): string {
    const digest = digestConfig(config);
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
    if (!Array.isArray(ops) || ops.length === 0) {
      throw new Error('a release must contain at least one operation');
    }
    for (const op of ops) {
      if (typeof op.key !== 'string' || op.key.length === 0) {
        throw new Error('every operation needs a non-empty key');
      }
    }
    const id = `R${String(++this.state.releaseCounter).padStart(4, '0')}`;
    const ev: DomainEvent = {
      type: 'release-created',
      at: nowMs(),
      releaseId: id,
      note,
      ops,
    };
    this.append(ev, () => {
      this.state.releases[id] = {
        id,
        createdAt: ev.at,
        note,
        ops,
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

  recordAck(instanceId: string, version: number, digest: string): void {
    const rec = this.state.instances[instanceId];
    if (!rec) throw new Error(`unknown instance ${instanceId}`);
    // Reject acks that do not describe the current assigned target.
    const target = this.state.targets[instanceId];
    if (version !== target.version || digest !== target.digest) {
      throw new Error(
        `ack mismatch for ${instanceId}: got v${version}/${digest.slice(0, 8)}, target v${target.version}/${target.digest.slice(0, 8)}`,
      );
    }
    this.append(
      { type: 'ack', at: nowMs(), instanceId, version, digest },
      () => {
        rec.ackedVersion = version;
        rec.ackedDigest = digest;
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

  getTarget(instanceId: string): { version: number; digest: string } {
    const t = this.state.targets[instanceId];
    if (!t) throw new Error(`unknown instance ${instanceId}`);
    return { ...t };
  }

  /** Version previously assigned for a config digest on this instance. */
  versionForDigest(instanceId: string, digest: string): number | undefined {
    return this.state.digestIndex[instanceId]?.[digest];
  }

  loadConfigForVersion(instanceId: string, version: number): Config {
    const hash = this.state.versions[instanceId]?.[version];
    if (!hash) throw new Error(`no snapshot for ${instanceId} v${version}`);
    return readJsonFile<Config>(path.join(this.blobDir, hash), {});
  }

  /** Last confirmed full config (durable; available while the instance is offline). */
  loadAckedConfig(instanceId: string): { version: number; digest: string; config: Config } {
    const rec = this.state.instances[instanceId];
    if (!rec) throw new Error(`unknown instance ${instanceId}`);
    const config = this.loadConfigForVersion(instanceId, rec.ackedVersion);
    return {
      version: rec.ackedVersion,
      digest: rec.ackedDigest ?? digestConfig(config),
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
