/**
 * Configuration release middleware server.
 *
 * One TCP server carries two kinds of clients:
 *   - service instances (agent protocol, see protocol.ts)
 *   - operator control clients (CLI / verifier)
 *
 * Reconciliation on (re)connect:
 *   1. instance sends hello with its effective version + full-config digest;
 *   2. if the digest already equals the target, no config data moves;
 *   3. otherwise the server diffs the target against the snapshot version
 *      matching that digest (content-addressed) and sends only the diff;
 *   4. an unknown digest falls back to one full snapshot;
 *   5. the instance persists atomically, then acks; its effective versions
 *      stay strictly monotonic, so late/lower-version deliveries are rejected.
 *
 * Every ack (rejected or not) carries the instance's current version/digest,
 * so a lost confirmation or a rejected delivery triggers a fresh reconcile on
 * the SAME connection: sessions converge to the latest target automatically,
 * with neither a reconnect nor manual intervention.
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
  ReadConfigResponse,
  ServerToAgent,
} from './protocol';
import { FrameConnection } from './frames';
import { Store } from './store';
import { buildFixtures } from './fixtures';
import { digestConfig, diffConfigs } from './util';

/** Diffs larger than this after serialization are replaced by a snapshot. */
const DIFF_BYTE_BUDGET = 24 * 1024;

interface AgentSession {
  instanceId: string;
  conn: FrameConnection;
  currentVersion: number;
  currentDigest: string;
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

    const session: AgentSession = {
      instanceId: msg.instanceId,
      conn,
      currentVersion: msg.version,
      currentDigest: msg.digest,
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
          // The instance refused a rollback/late delivery and reports what it
          // actually holds. Refresh the session's view and, on this very same
          // connection, reconcile again from that real content so the session
          // converges to the current target without any manual intervention.
          this.emitLog(`reject`, {
            instance: msg.instanceId,
            version: msg.version,
            reason: msg.rejectReason,
          });
          if (session && msg.currentDigest !== undefined && msg.currentVersion !== undefined) {
            session.currentVersion = msg.currentVersion;
            session.currentDigest = msg.currentDigest;
            const target = this.store.getTarget(msg.instanceId);
            if (target.digest !== msg.currentDigest) {
              this.reconcile(session);
            }
          }
          return;
        }
        try {
          this.store.recordAck(msg.instanceId, msg.version, msg.digest);
          if (session) {
            session.currentVersion = msg.currentVersion ?? msg.version;
            session.currentDigest = msg.currentDigest ?? msg.digest;
            // A confirmation may lag the current target (lost ack, rapid
            // gating): chase the newest target on the same connection.
            const target = this.store.getTarget(msg.instanceId);
            if (target.digest !== session.currentDigest) {
              this.reconcile(session);
            }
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
   * Bring one connected session onto its current target. Uses the instance's
   * reported digest as the diff baseline when the server knows that snapshot.
   */
  private reconcile(session: AgentSession): void {
    const { instanceId } = session;
    const target = this.store.getTarget(instanceId);

    if (target.digest === session.currentDigest) {
      // Already holding the target content; confirm the target version only.
      const msg: ServerToAgent = {
        kind: 'reconcile',
        targetVersion: target.version,
        targetDigest: target.digest,
        baseVersion: session.currentVersion,
        ops: null,
      };
      session.conn.send(msg);
      return;
    }

    const baseVersion = this.store.versionForDigest(instanceId, session.currentDigest);
    if (baseVersion === undefined) {
      // Unknown baseline: the safe, still-bounded fallback is one snapshot.
      const config = this.store.loadConfigForVersion(instanceId, target.version);
      const snap: ServerToAgent = {
        kind: 'snapshot',
        targetVersion: target.version,
        targetDigest: target.digest,
        config,
      };
      session.conn.send(snap);
      return;
    }

    const baseConfig = this.store.loadConfigForVersion(instanceId, baseVersion);
    const targetConfig = this.store.loadConfigForVersion(instanceId, target.version);
    const ops: ConfigOp[] = diffConfigs(baseConfig, targetConfig);
    const wireSize = Buffer.byteLength(JSON.stringify(ops));

    if (wireSize > DIFF_BYTE_BUDGET) {
      const snap: ServerToAgent = {
        kind: 'snapshot',
        targetVersion: target.version,
        targetDigest: target.digest,
        config: targetConfig,
      };
      session.conn.send(snap);
      return;
    }

    const msg: ServerToAgent = {
      kind: 'reconcile',
      targetVersion: target.version,
      targetDigest: target.digest,
      baseVersion,
      ops,
    };
    session.conn.send(msg);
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
        case 'forget-ack': {
          // Test hook: lose the publisher-side confirmation while the instance
          // keeps its installed config, then reconcile on the same connection.
          const session = this.sessions.get(req.instanceId);
          if (!session) throw new Error(`instance ${req.instanceId} is not connected`);
          this.store.forgetAckForTest(req.instanceId);
          reply({ kind: 'ok' });
          this.reconcile(session);
          return;
        }
        case 'test-ack': {
          // Test hook: feed a possibly-behind historical ack through the same
          // durable pipeline as a real one.
          this.store.recordAck(req.instanceId, req.version, req.digest);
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
      return {
        kind: 'read-config-response',
        instanceId,
        version: response.version,
        digest: response.digest,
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
      digest: snap.digest,
      source: 'server-snapshot',
      config: snap.config,
    };
  }

  private emitLog(event: string, detail: Record<string, unknown>): void {
    process.stdout.write(`${JSON.stringify({ serverEvent: event, ...detail })}\n`);
  }
}

export function expectedDigest(config: Config): string {
  return digestConfig(config);
}
