import * as net from 'net';

/**
 * Length-prefixed JSON frame codec.
 * Each frame: uint32 BE payload length + UTF-8 JSON bytes.
 */
export function encodeFrame(message: unknown): Buffer {
  const payload = Buffer.from(JSON.stringify(message), 'utf8');
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

export interface FramedReader {
  /** Feed inbound bytes; returns zero or more decoded messages. */
  push(chunk: Buffer): unknown[];
}

export function createFramedReader(): FramedReader {
  let buffer: Buffer = Buffer.alloc(0);
  return {
    push(chunk: Buffer): unknown[] {
      buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);
      const messages: unknown[] = [];
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const payload = buffer.subarray(4, 4 + len);
        messages.push(JSON.parse(payload.toString('utf8')));
        buffer = buffer.subarray(4 + len);
      }
      return messages;
    },
  };
}

/**
 * A JSON-frame TCP connection with byte accounting.
 * `bytesSent` / `bytesReceived` include the 4-byte frame headers, i.e. every
 * application-layer byte that crosses the connection.
 */
export class FrameConnection {
  bytesSent = 0;
  bytesReceived = 0;
  private reader = createFramedReader();
  private socket: net.Socket;
  private messageHandlers: Array<(msg: unknown) => void> = [];
  private closeHandlers: Array<() => void> = [];
  private ended = false;

  constructor(socket: net.Socket) {
    this.socket = socket;
    this.socket.on('data', (chunk: Buffer) => {
      this.bytesReceived += chunk.length;
      for (const msg of this.reader.push(chunk)) {
        for (const h of this.messageHandlers) h(msg);
      }
    });
    this.socket.on('close', () => {
      this.ended = true;
      for (const h of this.closeHandlers) h();
    });
    this.socket.on('error', () => {
      // Errors surface via 'close'; nothing else to do.
    });
  }

  onMessage(handler: (msg: unknown) => void): void {
    this.messageHandlers.push(handler);
  }

  onClose(handler: () => void): void {
    this.closeHandlers.push(handler);
  }

  send(message: unknown): void {
    if (this.ended) return;
    const frame = encodeFrame(message);
    this.bytesSent += frame.length;
    this.socket.write(frame);
  }

  get closed(): boolean {
    return this.ended;
  }

  end(): void {
    try {
      this.socket.end();
    } catch {
      // already closing
    }
  }

  destroy(): void {
    this.socket.destroy();
  }
}
