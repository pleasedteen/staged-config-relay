#!/usr/bin/env node
/** Dump the deterministic fixture description to stdout or a directory. */
import * as fs from 'fs';
import { buildFixtures } from './fixtures';

const args = process.argv.slice(2);
const fixtures = buildFixtures(args[0] !== undefined ? Number(args[0]) : undefined);

const outDirIndex = args.indexOf('--out');
if (outDirIndex >= 0) {
  const dir = args[outDirIndex + 1]!;
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(`${dir}/initial-config.json`, JSON.stringify(fixtures.initialConfig, null, 2));
  fs.writeFileSync(
    `${dir}/scenario.json`,
    JSON.stringify(
      {
        seed: fixtures.seed,
        largeKeyCount: fixtures.largeKeyNames.length,
        largeValueTotalBytes: fixtures.largeValueTotalBytes,
        rotationCount: fixtures.rotationReleases.length,
        restoreRelease: fixtures.restoreRelease,
        finalShortDiffs: fixtures.finalShortDiffs,
      },
      null,
      2,
    ),
  );
  console.log(`fixtures written to ${dir}`);
} else {
  console.log(
    JSON.stringify(
      {
        seed: fixtures.seed,
        largeKeyCount: fixtures.largeKeyNames.length,
        largeValueTotalBytes: fixtures.largeValueTotalBytes,
        shortKeyCount: fixtures.shortKeyNames.length,
        rotationReleases: fixtures.rotationReleases.length,
        restoreOps: fixtures.restoreRelease.ops.length,
        finalShortDiffs: fixtures.finalShortDiffs,
      },
      null,
      2,
    ),
  );
}
