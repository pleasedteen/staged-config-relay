/**
 * Simulated service instance.
 *
 * Runs as its own OS process so it can be started, stopped, SIGKILLed and
 * restarted independently of the middleware and of other instances.
 *
 * Durable local state (atomic write, survives SIGKILL):
 *   state-<id>.json = { schemaVersion, version, digest, digestV1, config }
 *
 * While disconnected the instance keeps serving its last effective config.
 * On reconnect it proves its version plus the v2 digest (and the legacy v1
 * digest for un-upgraded servers); the server sends either a small diff, a
 * confirmation-only reconcile, or (rarely) a full snapshot.
 *
 * Any delivery whose target version is not strictly newer than the local
 * version is rejected as a rollback attempt. Confirmation-only messages at
 * the same version and same digest stay idempotent.
 *
 * In-place upgrade: a state file written by generation 1 is loaded as-is,
 * its v2 digest is recomputed locally, and the file is rewritten under the
 * new schema without resetting the version or the effective config.
 */
import * as net from 'net';
import * as readline from 'readline';
import * as path from 'path';
import {
  AckMessage,
  AgentToServer,
  Config,
  HelloMessage,
  ServerToAgent,
} from './protocol';
import { FrameConnection } from './frames';
import {
  applyOps,
  atomicWriteFileSync,
  digestConfigV1,
  digestConfigV2,
  ensureDir,
  normalizeConfig,
  readJsonFile,
} from './util';

const INSTANCE_SCHEMA_VERSION = 2;

interface PersistedInstanceState {
  schemaVersion?: number;
  instanceId: string;
  version: number;
  /** Current unambiguous v2 digest (self-healed when loading an old file). */
  digest: string;
  /** Legacy v1 digest, kept for talking to an un-upgraded server. */
  digestV1?: string;
  config: Config;
}

interface InstanceCliOptions {
  id: string;
  host: string;
  port: number;
  stateDir: string;
  initialConfig: Config;
}

const RECONNECT_DELAY_MS = 120;

export class ServiceInstance {
  private state: PersistedInstanceState;
  private readonly stateFile: string;
  private readonly opts: InstanceCliOptions;
  private conn: FrameConnection | null = null;
  private stopped = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private totalSent = 0;
  private totalReceived = 0;
  private reconnectCount = 0;
  private rejectCount = 0;

  constructor(opts: InstanceCliOptions) {
    this.opts = opts;
    ensureDir(opts.stateDir);
    this.stateFile = path.join(opts.stateDir, `state-${opts.id}.json`);
    const safeInitial = normalizeConfig(opts.initialConfig);
    const initial: PersistedInstanceState = {
      schemaVersion: INSTANCE_SCHEMA_VERSION,
      instanceId: opts.id,
      version: 0,
      digest: digestConfigV2(safeInitial),
      digestV1: digestConfigV1(safeInitial),
      config: safeInitial,
    };
    const persisted = readJsonFile<PersistedInstanceState | null>(this.stateFile, null);
    if (persisted) {
      // Normalize onto a null-prototype map so special keys stay safe.
      persisted.config = normalizeConfig(persisted.config);
      this.state = persisted;
      const v2 = digestConfigV2(this.state.config);
      const v1 = digestConfigV1(this.state.config);
      // In-place migration / self-heal: never reset version or config. If the
      // stored v2 digest disagrees with the content the digest is repaired;
      // the server is still told the truthful content on the next hello.
      let needsRewrite = false;
      if (this.state.digest !== v2 || this.state.digestV1 !== v1) {
        this.state.digest = v2;
        this.state.digestV1 = v1;
        needsRewrite = true;
      }
      if (this.state.schemaVersion !== INSTANCE_SCHEMA_VERSION) {
        this.state.schemaVersion = INSTANCE_SCHEMA_VERSION;
        needsRewrite = true;
      }
      if (needsRewrite) this.persist();
    } else {
      this.state = initial;
      this.persist();
    }
  }

  get version(): number {
    return this.state.version;
  }

  get digest(): string {
    return this.state.digest;
  }

  private persist(): void {
    this.state.schemaVersion = INSTANCE_SCHEMA_VERSION;
    atomicWriteFileSync(this.stateFile, JSON.stringify(this.state));
  }

  start(): void {
    this.attachStdin();
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.conn) this.conn.end();
    this.persist();
  }

  // -------------------------------------------------------------------------
  // Connection management
  // -------------------------------------------------------------------------

  private connect(): void {
    if (this.stopped) return;
    const socket = net.createConnection({ host: this.opts.host, port: this.opts.port });
    socket.setNoDelay(true);
    const conn = new FrameConnection(socket);
    this.conn = conn;

    socket.on('connect', () => {
      this.reconnectCount++;
      const hello: HelloMessage = {
        kind: 'hello',
        instanceId: this.opts.id,
        version: this.state.version,
        // Legacy field first: an old server reads this and ignores the rest.
        digest: this.state.digestV1 ?? digestConfigV1(this.state.config),
        digestV2: this.state.digest,
        protocolVersion: 2,
      };
      conn.send(hello);
      this.report({ event: 'connected', version: this.state.version });
    });

    conn.onMessage((msg) => this.handleServerMessage(conn, msg as ServerToAgent));

    conn.onClose(() => {
      // Fold this connection's exact byte counts into the lifetime totals.
      this.totalSent += conn.bytesSent;
      this.totalReceived += conn.bytesReceived;
      if (this.conn === conn) this.conn = null;
      this.report({
        event: 'disconnected',
        sessionSent: conn.bytesSent,
        sessionReceived: conn.bytesReceived,
      });
      if (!this.stopped) {
        this.reconnectTimer = setTimeout(() => this.connect(), RECONNECT_DELAY_MS);
      }
    });
  }

  /** Test hook: drop the TCP connection on purpose. */
  disconnect(): void {
    if (this.conn) this.conn.destroy();
  }

  // -------------------------------------------------------------------------
  // Protocol handling
  // -------------------------------------------------------------------------

  private handleServerMessage(conn: FrameConnection, msg: ServerToAgent): void {
    switch (msg.kind) {
      case 'reconcile':
        this.handleReconcile(conn, msg);
        return;
      case 'snapshot':
        this.handleSnapshot(conn, msg);
        return;
      case 'stale-push':
        this.handleStale(conn, msg.targetVersion);
        return;
      case 'live-config-request':
        conn.send({
          kind: 'live-config-response',
          reqId: msg.reqId,
          version: this.state.version,
          digest: this.state.digestV1 ?? digestConfigV1(this.state.config),
          digestV2: this.state.digest,
          config: this.state.config,
        } as AgentToServer);
        return;
    }
  }

  private reject(conn: FrameConnection, version: number, reason: string): void {
    this.rejectCount++;
    const ack: AckMessage = {
      kind: 'ack',
      instanceId: this.opts.id,
      version,
      digest: '',
      rejected: true,
      rejectReason: reason,
    };
    conn.send(ack);
    this.report({ event: 'rejected', targetVersion: version, reason });
  }

  /**
   * The digest the instance requires the resulting config to have. A
   * generation-2 server sends the unambiguous v2 digest; a legacy server only
   * sends the v1 digest, in which case that is the best available check.
   */
  private requiredDigest(msg: { targetDigest: string; targetDigestV2?: string }): {
    digest: string;
    useV2: boolean;
  } {
    if (typeof msg.targetDigestV2 === 'string' && msg.targetDigestV2.length > 0) {
      return { digest: msg.targetDigestV2, useV2: true };
    }
    return { digest: msg.targetDigest, useV2: false };
  }

  private handleReconcile(
    conn: FrameConnection,
    msg: Extract<ServerToAgent, { kind: 'reconcile' }>,
  ): void {
    if (msg.ops === null && msg.targetVersion === this.state.version) {
      // Idempotent confirmation: already on exactly this version. A digest
      // mismatch would mean the server's view diverges, which is an error.
      const { digest, useV2 } = this.requiredDigest(msg);
      const local = useV2 ? this.state.digest : (this.state.digestV1 ?? digestConfigV1(this.state.config));
      if (local !== digest) {
        this.reject(conn, msg.targetVersion, 'confirm-only reconcile digest mismatch');
        return;
      }
      this.sendAck(conn);
      return;
    }
    // Hard rule otherwise: effective versions are strictly monotonic.
    if (msg.targetVersion <= this.state.version) {
      this.reject(conn, msg.targetVersion, 'rollback: target version is not newer');
      return;
    }
    if (msg.ops === null) {
      // No data path: the local content already equals the target.
      const { digest, useV2 } = this.requiredDigest(msg);
      const local = useV2 ? this.state.digest : (this.state.digestV1 ?? digestConfigV1(this.state.config));
      if (local !== digest) {
        this.reject(conn, msg.targetVersion, 'confirm-only reconcile digest mismatch');
        return;
      }
      this.state.version = msg.targetVersion;
      this.persist();
      this.sendAck(conn);
      return;
    }
    const next = applyOps(this.state.config, msg.ops);
    const nextV2 = digestConfigV2(next);
    const { digest, useV2 } = this.requiredDigest(msg);
    if (useV2 ? nextV2 !== digest : digestConfigV1(next) !== digest) {
      this.reject(conn, msg.targetVersion, 'reconcile produced an unexpected digest');
      return;
    }
    this.state.config = next;
    this.state.digest = nextV2;
    this.state.digestV1 = digestConfigV1(next);
    this.state.version = msg.targetVersion;
    this.persist();
    this.sendAck(conn);
  }

  private handleSnapshot(
    conn: FrameConnection,
    msg: Extract<ServerToAgent, { kind: 'snapshot' }>,
  ): void {
    if (msg.targetVersion <= this.state.version) {
      this.reject(conn, msg.targetVersion, 'rollback: snapshot version is not newer');
      return;
    }
    const config = normalizeConfig(msg.config);
    const nextV2 = digestConfigV2(config);
    const { digest, useV2 } = this.requiredDigest(msg);
    if (useV2 ? nextV2 !== digest : digestConfigV1(config) !== digest) {
      this.reject(conn, msg.targetVersion, 'snapshot digest mismatch');
      return;
    }
    this.state.config = config;
    this.state.digest = nextV2;
    this.state.digestV1 = digestConfigV1(config);
    this.state.version = msg.targetVersion;
    this.persist();
    this.sendAck(conn);
  }

  private handleStale(conn: FrameConnection, targetVersion: number): void {
    // Simulates a late delivery from an old/duplicated connection.
    if (targetVersion <= this.state.version) {
      this.reject(conn, targetVersion, 'late delivery rejected: version already superseded');
    } else {
      // If the stale hook ever carries a newer number there is nothing to
      // roll back to; report it rather than silently changing state.
      this.reject(conn, targetVersion, 'stale push with unknown newer version ignored');
    }
  }

  private sendAck(conn: FrameConnection): void {
    const ack: AckMessage = {
      kind: 'ack',
      instanceId: this.opts.id,
      version: this.state.version,
      // Legacy server only reads `digest`; both are always populated.
      digest: this.state.digestV1 ?? digestConfigV1(this.state.config),
      digestV2: this.state.digest,
    };
    conn.send(ack);
    this.report({ event: 'acked', version: this.state.version });
  }

  // -------------------------------------------------------------------------
  // Operator channel (stdin, one JSON or text command per line)
  // -------------------------------------------------------------------------

  private attachStdin(): void {
    const rl = readline.createInterface({ input: process.stdin });
    rl.on('line', (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let cmd: { cmd?: string };
      try {
        cmd = JSON.parse(trimmed);
      } catch {
        cmd = { cmd: trimmed };
      }
      switch (cmd.cmd) {
        case 'disconnect':
          this.disconnect();
          break;
        case 'reconnect':
          this.disconnect();
          break; // auto-reconnect loop handles it
        case 'status':
          this.printStatus();
          break;
        case 'reset-counters':
          // Test hook: start a fresh byte-accounting window.
          this.totalSent = 0;
          this.totalReceived = 0;
          if (this.conn) {
            this.totalSent = this.conn.bytesSent;
            this.totalReceived = this.conn.bytesReceived;
          }
          this.report({ event: 'counters-reset' });
          break;
        case 'read':
          process.stdout.write(
            `${JSON.stringify({ event: 'read', ...this.statusBody() })}\n`,
          );
          break;
        case 'exit':
          this.stop();
          setTimeout(() => process.exit(0), 50);
          break;
        default:
          this.report({ event: 'unknown-command', input: trimmed });
      }
    });
  }

  private statusBody() {
    const liveSent = this.conn && !this.conn.closed ? this.conn.bytesSent : 0;
    const liveReceived = this.conn && !this.conn.closed ? this.conn.bytesReceived : 0;
    return {
      instanceId: this.opts.id,
      version: this.state.version,
      digest: this.state.digest,
      connected: this.conn !== null && !this.conn.closed,
      keyCount: Object.keys(this.state.config).length,
      sessionSent: liveSent,
      sessionReceived: liveReceived,
      totalSent: this.totalSent + liveSent,
      totalReceived: this.totalReceived + liveReceived,
      reconnectCount: this.reconnectCount,
      rejectCount: this.rejectCount,
    };
  }

  private printStatus(): void {
    process.stdout.write(`${JSON.stringify({ event: 'status', ...this.statusBody() })}\n`);
  }

  private report(detail: Record<string, unknown>): void {
    process.stdout.write(`${JSON.stringify({ instance: this.opts.id, ...detail })}\n`);
  }
}
