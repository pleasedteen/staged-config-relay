#!/usr/bin/env node
/** Service instance process entry point. */
import { ServiceInstance } from './instance';
import { buildFixtures } from './fixtures';

const args = process.argv.slice(2);
const opt = (name: string, fallback?: string): string => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && i + 1 < args.length ? args[i + 1]! : (fallback as string);
};

const id = opt('id');
const host = opt('host', '127.0.0.1');
const port = Number(opt('port', '7801'));
const stateDir = opt('state-dir', './data/instances');
const seed = Number(opt('seed', '20261128'));

if (!id) {
  process.stderr.write('missing required --id <instance-id>\n');
  process.exit(2);
}

const fixtures = buildFixtures(seed);
const instance = new ServiceInstance({ id, host, port, stateDir, initialConfig: fixtures.initialConfig });
instance.start();

const shutdown = (): void => {
  instance.stop();
  setTimeout(() => process.exit(0), 100);
};
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
