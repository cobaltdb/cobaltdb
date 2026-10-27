'use strict';

// Offline checks for the example SDK; no server is required.
const test = require('node:test');
const assert = require('node:assert');
const pkg = require('./package.json');
const sdk = require('./index.js');

test('exports the documented API', () => {
  for (const name of ['connect', 'createPool', 'Connection', 'Pool', 'CobaltDBError', 'VERSION']) {
    assert.ok(name in sdk, `missing export ${name}`);
  }
  assert.strictEqual(typeof sdk.connect, 'function');
  assert.strictEqual(typeof sdk.createPool, 'function');
});

test('VERSION matches package.json', () => {
  assert.strictEqual(sdk.VERSION, pkg.version);
});

test('reports a missing mysql2 peer dependency clearly', async (t) => {
  let hasMysql2 = true;
  try {
    require.resolve('mysql2/promise');
  } catch {
    hasMysql2 = false;
  }
  if (hasMysql2) {
    t.skip('mysql2 is installed; the missing-dependency path cannot be exercised');
    return;
  }
  await assert.rejects(sdk.connect({ host: '127.0.0.1', port: 1 }), sdk.CobaltDBError);
  assert.throws(() => sdk.createPool({}), sdk.CobaltDBError);
});
