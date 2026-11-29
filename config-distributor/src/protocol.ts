/**
 * Shared domain types and wire protocol definitions.
 *
 * Wire transport: TCP with length-prefixed JSON frames.
 *   frame = uint32 BE length, then UTF-8 JSON payload.
 *
 * Every frame is an application-layer message and is counted towards the
 * reconnect byte budget (the 4-byte length prefix is included).
 */

// ---------------------------------------------------------------------------
// Domain model
// ---------------------------------------------------------------------------

/** A single key mutation inside a release. */
export interface ConfigOp {
  /** Config key. */
  key: string;
  /** When undefined the key is deleted; otherwise it is set to this value. */
  value?: string;
}

export type ReleaseStatus = 'active' | 'paused' | 'withdrawn';

export interface Release {
  id: string;
  createdAt: number;
  note: string;
  ops: ConfigOp[];
  status: ReleaseStatus;
  /** Instance IDs that have been gated (released) for this release. */
  gatedInstances: string[];
  /** Per instance gate timestamp (drives fold ordering tie-breaks). */
  gatedAt: Record<string, number>;
  /** Per instance, which ops have been acknowledged with their version. */
  ackedVersions: Record<string, number>;
}

export interface InstanceInfo {
  id: string;
  /** Version the instance most recently confirmed as effective (0 = initial). */
  ackedVersion: number;
  /** Version it should converge to (0 = no changes pending). */
  targetVersion: number;
  /** Digest of the instance's last confirmed full config, if known. */
  ackedDigest: string | null;
  connected: boolean;
  lastSeenAt: number | null;
}

export type Config = Record<string, string>;

// ---------------------------------------------------------------------------
// Agent (service instance) wire messages
// ---------------------------------------------------------------------------

export interface HelloMessage {
  kind: 'hello';
  instanceId: string;
  /** Currently effective version held locally. */
  version: number;
  /** sha256 hex of the full local effective config. */
  digest: string;
}

export interface ReconcileMessage {
  kind: 'reconcile';
  targetVersion: number;
  targetDigest: string;
  /**
   * Snapshot version the server diffed from. Informational only: the digest
   * exchange is the authority for the instance's actual content, so a stale
   * baseVersion never blocks convergence.
   */
  baseVersion: number;
  /** Null means "the baseline is already the target": confirm only. */
  ops: ConfigOp[] | null;
}

export interface SnapshotMessage {
  kind: 'snapshot';
  targetVersion: number;
  targetDigest: string;
  config: Config;
}

/** Test/integration hook: deliver a target version older than current. */
export interface StalePushMessage {
  kind: 'stale-push';
  targetVersion: number;
}

/** Operator asks the connected instance for the config it is actually using. */
export interface LiveConfigRequest {
  kind: 'live-config-request';
  reqId: string;
}

export type ServerToAgent =
  | ReconcileMessage
  | SnapshotMessage
  | StalePushMessage
  | LiveConfigRequest;

export interface AckMessage {
  kind: 'ack';
  instanceId: string;
  /** Target version this ack is answering. */
  version: number;
  /** Target digest this ack is answering (empty on rejected acks). */
  digest: string;
  /**
   * What the instance actually holds right now. Lets the server converge a
   * session on the same connection after a lost confirmation or a rejected
   * delivery, without waiting for a fresh hello/reconnect.
   */
  currentVersion?: number;
  currentDigest?: string;
  rejected?: boolean;
  rejectReason?: string;
}

export interface LiveConfigResponse {
  kind: 'live-config-response';
  reqId: string;
  version: number;
  digest: string;
  config: Config;
}

export interface ByeMessage {
  kind: 'bye';
}

export type AgentToServer = HelloMessage | AckMessage | LiveConfigResponse | ByeMessage;

// ---------------------------------------------------------------------------
// Control (operator CLI / verifier) wire messages
// ---------------------------------------------------------------------------

export interface ControlHello {
  kind: 'control-hello';
}

export interface CreateReleaseRequest {
  kind: 'create-release';
  ops: ConfigOp[];
  note: string;
}

export interface GateRequest {
  kind: 'gate';
  releaseId: string;
  instanceIds: string[];
}

export interface PauseRequest {
  kind: 'pause';
  releaseId: string;
}

export interface ResumeRequest {
  kind: 'resume';
  releaseId: string;
}

export interface WithdrawRequest {
  kind: 'withdraw';
  releaseId: string;
}

export interface ListReleasesRequest {
  kind: 'list-releases';
}

export interface ProgressRequest {
  kind: 'progress';
}

export interface ReadConfigRequest {
  kind: 'read-config';
  instanceId: string;
  /** When true and the instance is connected, ask the instance directly. */
  live?: boolean;
}

export interface StalePushRequest {
  kind: 'stale-push';
  instanceId: string;
  version: number;
}

/**
 * Test/integration hook: forget the publisher-side confirmation of one
 * connected instance (in memory only). The instance keeps its installed
 * config, reproducing a confirmation lost after the delivery was applied.
 */
export interface ForgetAckRequest {
  kind: 'forget-ack';
  instanceId: string;
}

/**
 * Test/integration hook: feed an ack for a specific historical (version,
 * digest) through the normal ack pipeline. Used to prove acks arriving
 * behind the current target neither roll back the watermark nor get lost.
 */
export interface TestAckRequest {
  kind: 'test-ack';
  instanceId: string;
  version: number;
  digest: string;
}

export interface StatusRequest {
  kind: 'status';
}

export type ControlRequest =
  | ControlHello
  | CreateReleaseRequest
  | GateRequest
  | PauseRequest
  | ResumeRequest
  | WithdrawRequest
  | ListReleasesRequest
  | ProgressRequest
  | ReadConfigRequest
  | StalePushRequest
  | ForgetAckRequest
  | TestAckRequest
  | StatusRequest;

export interface BatchProgress {
  releaseId: string;
  note: string;
  status: ReleaseStatus;
  createdAt: number;
  gatedInstances: string[];
  /** instanceId -> confirmed version for this release, or null if pending. */
  acked: Record<string, number | null>;
  pending: string[];
}

export interface ProgressResponse {
  kind: 'progress-response';
  instances: InstanceInfo[];
  batches: BatchProgress[];
}

export interface ReadConfigResponse {
  kind: 'read-config-response';
  instanceId: string;
  version: number;
  digest: string;
  /** True when the value is the instance's own persisted config (offline ok). */
  source: 'server-snapshot' | 'instance-live';
  config: Config;
}

export interface ReleaseResponse {
  kind: 'release-response';
  releaseId: string;
}

export interface ReleasesResponse {
  kind: 'releases-response';
  releases: Release[];
}

export interface OkResponse {
  kind: 'ok';
}

export interface ErrorResponse {
  kind: 'error';
  error: string;
}

export type ControlResponse =
  | ProgressResponse
  | ReadConfigResponse
  | ReleaseResponse
  | ReleasesResponse
  | OkResponse
  | ErrorResponse;
