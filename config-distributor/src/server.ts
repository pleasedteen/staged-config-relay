/**
 * Configuration release middleware server.
 *
 * One TCP server carries two kinds of clients:
 *   - service instances (agent protocol, see protocol.ts)
 *   - operator control clients (CLI / verifier)
 *
 * Reconciliation on (re)connect:
 *   1. instance sends hello with its effective version plus the legacy v1
 *      digest and, when it is generation 2, the unambiguous v2 digest;
 *   2. if its content already equals the target, no config data moves;
 *   3. otherwise the server diffs the target against the snapshot version
 *      matching that baseline (v2 digest when available, else a version
 *      cross-checked v1 lookup) and sends only the diff;
 *   4. an unrecognizable baseline falls back to one full snapshot;
 *   5. the instance persists atomically, then acks; versions are strictly
 *      monotonic on the instance, so late/lower-version deliveries are rejected.
 *
 * Mixed-version fleets: a generation-2 server fills both digest fields on
 * every outbound message and accepts acks from generation-1 instances that
 * only carry the legacy digest. Either side may be upgraded first.
 */
import * as net from 'net';
import { randomUUID } from 'crypto';
import {
  AgentToServer,
  Config,
  ConfigOp,
  ControlRequest,
  ControlResponse,
  HelloMessage,
  LiveConfigResponse,
  PROTOCOL_VERSION,
  ReadConfigResponse,
  ServerToAgent,
} from './protocol';
import { FrameConnection } from './frames';
import { Store } from './store';
import { buildFixtures } from './fixtures';
import { digestConfigV2, diffConfigs } from './util';

/** Diffs larger than this after serialization are replaced by a snapshot. */
const DIFF_BYTE_BUDGET = 24 * 1024;

interface AgentSession {
  instanceId: string;
  conn: FrameConnection;
  currentVersion: number;
  /** Unambiguous v2 digest of the instance content ('' for legacy peers). */
  currentDigestV2: string;
  /** Legacy v1 digest of the instance content. */
  currentDigestV1: string;
  /** Protocol generation spoken by the connected instance. */
  protocolVersion: number;
}

export interface ServerOptions {
  dataDir: string;
  port: number;
  host?: string;
  seed?: number;
}

export class ConfigServer {
  private store: Store;
  private server: net.Server | null = null;
  private sessions = new Map<string, AgentSession>();
  private liveRequests = new Map<
    string,
    { resolve: (r: LiveConfigResponse) => void; timer: NodeJS.Timeout }
  >();

  constructor(store: Store) {
    this.store = store;
  }

  static bootstrap(opts: ServerOptions): ConfigServer {
    const fixtures = buildFixtures(opts.seed);
    const store = Store.bootstrap(opts.dataDir, fixtures.seed, fixtures.initialConfig);
    return new ConfigServer(store);
  }

  get eventCount(): number {
    return this.store.eventCount;
  }

  start(port: number, host = '127.0.0.1'): Promise<void> {
    return new Promise((resolve) => {
      this.server = net.createServer((socket) => this.onConnection(socket));
      this.server.listen(port, host, () => resolve());
    });
  }

  stop(): Promise<void> {
    return new Promise((resolve) => {
      for (const s of this.sessions.values()) s.conn.end();
      if (!this.server) return resolve();
      this.server.close(() => resolve());
    });
  }

  private connectedIds(): Set<string> {
    return new Set(this.sessions.keys());
  }

  private onConnection(socket: net.Socket): void {
    socket.setNoDelay(true);
    const conn = new FrameConnection(socket);
    // A socket is either an agent session or an operator control connection.
    // The mode is decided by the first frame and stored locally for later frames.
    let mode: 'unknown' | 'agent' | 'control' = 'unknown';

    conn.onMessage((msg) => {
      const kind = (msg as { kind?: string }).kind;
      if (mode === 'control' || kind === 'control-hello') {
        mode = 'control';
        this.handleControlMessage(conn, msg as ControlRequest);
        return;
      }
      if (kind === 'hello') {
        mode = 'agent';
        this.handleHello(conn, msg as HelloMessage);
        return;
      }
      this.handleAgentMessage(conn, msg as AgentToServer);
    });

    conn.onClose(() => {
      for (const [id, s] of this.sessions) {
        if (s.conn === conn) this.sessions.delete(id);
      }
    });
  }

  private handleControlMessage(conn: FrameConnection, req: ControlRequest): void {
    const reply = (r: ControlResponse): void => conn.send(r);
    if (req.kind === 'control-hello') {
      // Handshake carries no response frame so the client always sees exactly
      // one reply per request on this connection.
      return;
    }
    void this.dispatchControl(req, reply);
  }

  // -------------------------------------------------------------------------
  // Agent side
  // -------------------------------------------------------------------------

  private handleHello(conn: FrameConnection, msg: HelloMessage): void {
    if (msg.kind !== 'hello' || !msg.instanceId) {
      conn.destroy();
      return;
    }
    if (!this.store.instanceIds.includes(msg.instanceId)) {
      conn.destroy();
      return;
    }
    // A newer socket for the same instance replaces the old one.
    const existing = this.sessions.get(msg.instanceId);
    if (existing && existing.conn !== conn) existing.conn.destroy();

    const protocolVersion =
      typeof msg.protocolVersion === 'number' ? msg.protocolVersion : 1;
    const session: AgentSession = {
      instanceId: msg.instanceId,
      conn,
      currentVersion: msg.version,
      currentDigestV2: typeof msg.digestV2 === 'string' ? msg.digestV2 : '',
      currentDigestV1: msg.digest,
      protocolVersion,
    };
    this.sessions.set(msg.instanceId, session);
    this.store.touchInstance(msg.instanceId);
    this.reconcile(session);
  }

  private handleAgentMessage(conn: FrameConnection, msg: AgentToServer): void {
    switch (msg.kind) {
      case 'ack': {
        const session = this.sessions.get(msg.instanceId);
        if (msg.rejected) {
          // The instance refused a rollback/late delivery; nothing is recorded.
          // Its current effective version stays untouched.
          this.emitLog(`reject`, {
            instance: msg.instanceId,
            version: msg.version,
            reason: msg.rejectReason,
          });
          return;
        }
        try {
          this.store.recordAck(
            msg.instanceId,
            msg.version,
            typeof msg.digestV2 === 'string' ? msg.digestV2 : '',
            msg.digest,
          );
          if (session) {
            session.currentVersion = msg.version;
            session.currentDigestV1 = msg.digest;
            session.currentDigestV2 =
              typeof msg.digestV2 === 'string'
                ? msg.digestV2
                : this.store.getTarget(msg.instanceId).digest;
          }
        } catch (err) {
          this.emitLog(`ack-error`, { instance: msg.instanceId, error: (err as Error).message });
        }
        return;
      }
      case 'live-config-response': {
        const pending = this.liveRequests.get(msg.reqId);
        if (pending) {
          clearTimeout(pending.timer);
          this.liveRequests.delete(msg.reqId);
          pending.resolve(msg);
        }
        return;
      }
      case 'bye':
        conn.end();
        return;
      default:
        return;
    }
  }

  /**
   * Bring one connected session onto its current target. Generation-2
   * sessions are matched on the unambiguous v2 digest; legacy sessions are
   * matched on v1, with their reported version disambiguating collisions.
   */
  private reconcile(session: AgentSession): void {
    const { instanceId } = session;
    const target = this.store.getTarget(instanceId);
    const isV2 = session.protocolVersion >= PROTOCOL_VERSION;

    const alreadyOnTarget = isV2
      ? session.currentDigestV2 === target.digest
      : session.currentDigestV1 === target.digestV1;

    if (alreadyOnTarget) {
      // Already holding the target content; confirm the target version only.
      session.conn.send(this.confirmMessage(session, target.version, target.digest, target.digestV1));
      return;
    }

    const baseVersion = this.store.resolveBaselineVersion(
      instanceId,
      session.currentVersion,
      session.currentDigestV2,
      session.currentDigestV1,
    );
    if (baseVersion === undefined) {
      // Unknown baseline: the safe, still-bounded fallback is one snapshot.
      const config = this.store.loadConfigForVersion(instanceId, target.version);
      session.conn.send(
        this.snapshotMessage(session, target.version, target.digest, target.digestV1, config),
      );
      return;
    }

    const baseConfig = this.store.loadConfigForVersion(instanceId, baseVersion);
    const targetConfig = this.store.loadConfigForVersion(instanceId, target.version);
    const ops: ConfigOp[] = diffConfigs(baseConfig, targetConfig);
    const wireSize = Buffer.byteLength(JSON.stringify(ops));

    if (wireSize > DIFF_BYTE_BUDGET) {
      session.conn.send(
        this.snapshotMessage(session, target.version, target.digest, target.digestV1, targetConfig),
      );
      return;
    }

    const reconcile: ServerToAgent = {
      kind: 'reconcile',
      targetVersion: target.version,
      targetDigest: target.digestV1,
      baseVersion,
      ops,
    };
    if (isV2) reconcile.targetDigestV2 = target.digest;
    session.conn.send(reconcile);
  }

  /** Confirm-only message. V2 fields are included only for generation-2 peers. */
  private confirmMessage(
    session: AgentSession,
    version: number,
    digestV2: string,
    digestV1: string,
  ): ServerToAgent {
    const msg: ServerToAgent = {
      kind: 'reconcile',
      targetVersion: version,
      targetDigest: digestV1,
      baseVersion: session.currentVersion,
      ops: null,
    };
    if (session.protocolVersion >= PROTOCOL_VERSION) msg.targetDigestV2 = digestV2;
    return msg;
  }

  private snapshotMessage(
    session: AgentSession,
    version: number,
    digestV2: string,
    digestV1: string,
    config: Config,
  ): ServerToAgent {
    const msg: ServerToAgent = {
      kind: 'snapshot',
      targetVersion: version,
      targetDigest: digestV1,
      config,
    };
    if (session.protocolVersion >= PROTOCOL_VERSION) msg.targetDigestV2 = digestV2;
    return msg;
  }

  private pushToConnected(instanceIds: string[]): void {
    for (const id of instanceIds) {
      const session = this.sessions.get(id);
      if (session) this.reconcile(session);
    }
  }

  // -------------------------------------------------------------------------
  // Control side
  // -------------------------------------------------------------------------

  private async dispatchControl(
    req: ControlRequest,
    reply: (r: ControlResponse) => void,
  ): Promise<void> {
    try {
      switch (req.kind) {
        case 'control-hello':
          reply({ kind: 'ok' });
          return;
        case 'create-release': {
          const id = this.store.createRelease(req.ops, req.note);
          reply({ kind: 'release-response', releaseId: id });
          return;
        }
        case 'gate': {
          this.store.gate(req.releaseId, req.instanceIds);
          reply({ kind: 'ok' });
          this.pushToConnected(req.instanceIds);
          return;
        }
        case 'pause':
          this.store.pause(req.releaseId);
          reply({ kind: 'ok' });
          return;
        case 'resume':
          this.store.resume(req.releaseId);
          reply({ kind: 'ok' });
          // Gated batches already delivered keep flowing naturally; nothing
          // new is pushed until the next gate command after resume.
          return;
        case 'withdraw': {
          const release = this.store.getRelease(req.releaseId);
          const affected = [...release.gatedInstances];
          this.store.withdraw(req.releaseId);
          reply({ kind: 'ok' });
          this.pushToConnected(affected);
          return;
        }
        case 'list-releases':
          reply({ kind: 'releases-response', releases: this.store.listReleases() });
          return;
        case 'progress':
          reply({ kind: 'progress-response', ...this.store.getProgress(this.connectedIds()) });
          return;
        case 'status':
          reply({ kind: 'progress-response', ...this.store.getProgress(this.connectedIds()) });
          return;
        case 'read-config':
          reply(await this.readConfig(req.instanceId, req.live === true));
          return;
        case 'stale-push': {
          const session = this.sessions.get(req.instanceId);
          if (!session) throw new Error(`instance ${req.instanceId} is not connected`);
          session.conn.send({ kind: 'stale-push', targetVersion: req.version } as ServerToAgent);
          reply({ kind: 'ok' });
          return;
        }
        default:
          throw new Error(`unsupported control request ${(req as { kind: string }).kind}`);
      }
    } catch (err) {
      reply({ kind: 'error', error: (err as Error).message });
    }
  }

  private async readConfig(instanceId: string, live: boolean): Promise<ReadConfigResponse> {
    const session = this.sessions.get(instanceId);
    if (live && session) {
      const reqId = randomUUID();
      const response = await new Promise<LiveConfigResponse>((resolve, reject) => {
        const timer = setTimeout(() => {
          this.liveRequests.delete(reqId);
          reject(new Error(`live config read from ${instanceId} timed out`));
        }, 5000);
        this.liveRequests.set(reqId, { resolve, timer });
        session.conn.send({ kind: 'live-config-request', reqId } as ServerToAgent);
      });
      const v2 =
        typeof response.digestV2 === 'string'
          ? response.digestV2
          : digestConfigV2(response.config);
      return {
        kind: 'read-config-response',
        instanceId,
        version: response.version,
        digest: response.digest,
        digestV2: v2,
        source: 'instance-live',
        config: response.config,
      };
    }
    // Durable server snapshot: works while the instance is offline and always
    // represents one complete, versioned configuration.
    const snap = this.store.loadAckedConfig(instanceId);
    return {
      kind: 'read-config-response',
      instanceId,
      version: snap.version,
      digest: snap.digestV1,
      digestV2: snap.digest,
      source: 'server-snapshot',
      config: snap.config,
    };
  }

  private emitLog(event: string, detail: Record<string, unknown>): void {
    process.stdout.write(`${JSON.stringify({ serverEvent: event, ...detail })}\n`);
  }
}
