#!/usr/bin/env node
/** Server process entry point. */
import { ConfigServer } from './server';

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const opt = (name: string, fallback?: string): string => {
    const i = args.indexOf(`--${name}`);
    return i >= 0 && i + 1 < args.length ? args[i + 1]! : (fallback as string);
  };
  const dataDir = opt('data-dir', './data/server');
  const port = Number(opt('port', '7801'));
  const host = opt('host', '127.0.0.1');
  const seed = Number(opt('seed', '20261128'));

  const server = ConfigServer.bootstrap({ dataDir, port, host, seed });
  await server.start(port, host);
  process.stdout.write(
    `${JSON.stringify({ event: 'server-started', host, port, dataDir, seed, events: server.eventCount })}\n`,
  );

  const shutdown = (): void => {
    void server.stop().then(() => process.exit(0));
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

main().catch((err) => {
  process.stderr.write(`${(err as Error).stack ?? String(err)}\n`);
  process.exit(1);
});
