/**
 * Minimal TCP client for the operator control protocol.
 * Used by both the human-facing CLI and the automated verifier.
 */
import * as net from 'net';
import { ControlRequest, ControlResponse } from './protocol';
import { FrameConnection } from './frames';

export function callServer(
  host: string,
  port: number,
  request: ControlRequest,
  timeoutMs = 15000,
): Promise<ControlResponse> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host, port });
    socket.setNoDelay(true);
    const conn = new FrameConnection(socket);
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error('control call timed out'));
    }, timeoutMs);

    conn.onMessage((msg) => {
      const res = msg as ControlResponse;
      // Exactly one reply frame is produced per request.
      clearTimeout(timer);
      conn.end();
      if (res.kind === 'error') reject(new Error(res.error));
      else resolve(res);
    });
    conn.onClose(() => {
      clearTimeout(timer);
    });
    socket.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    socket.on('connect', () => {
      conn.send({ kind: 'control-hello' });
      conn.send(request);
    });
  });
}
