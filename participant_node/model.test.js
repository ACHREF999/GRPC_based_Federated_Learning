'use strict';

const assert = require('node:assert/strict');
const { mkdtempSync, writeFileSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { loadDataset, train } = require('./model');

function csvFixture(t, contents) {
  const directory = mkdtempSync(path.join(tmpdir(), 'simple-fl-csv-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const filename = path.join(directory, 'data.csv');
  writeFileSync(filename, contents);
  return filename;
}

test('CSV preserves feature order, supports quoted headers and BOM, and separates the target', (t) => {
  const filename = csvFixture(t, '\uFEFF"feature,b",target,feature_a\r\n2,5,1\r\n\r\n4,9,3\r\n');
  assert.deepEqual(loadDataset(filename, 'target'), {
    features: ['feature,b', 'feature_a'], x: [[2, 1], [4, 3]], y: [5, 9],
  });
});

test('CSV rejects malformed headers, missing targets, empty datasets and invalid numeric cells', (t) => {
  for (const contents of [
    '', 'x,x,y\n1,2,3', ',y\n1,2', 'x,z\n1,2', 'x,y\n', 'y\n1',
    'x,y\n,1', 'x,y\nno,1', 'x,y\nInfinity,1', 'x,y\n1,NaN', 'x,y\n1,2,3',
  ]) {
    assert.throws(() => loadDataset(csvFixture(t, contents), 'y'), undefined, contents);
  }
});

test('one epoch matches hand-calculated MSE gradients and reports post-training loss', async () => {
  const dataset = { features: ['x'], x: [[1], [2]], y: [3, 5] };
  const work = { weights: [0], bias: 0, lr: 0.1, epochs: 1 };
  const result = await train(dataset, work);
  assert.ok(Math.abs(result.weights[0] - 1.3) < 1e-12);
  assert.ok(Math.abs(result.bias - 0.8) < 1e-12);
  assert.ok(Math.abs(result.loss - 1.685) < 1e-12);
  assert.deepEqual(work.weights, [0]);
});

test('local training converges on a known line and starts from the supplied model each time', async () => {
  const dataset = { features: ['x'], x: [[-1], [0], [1]], y: [-1, 1, 3] };
  const work = { weights: [0], bias: 0, lr: 0.1, epochs: 200 };
  const first = await train(dataset, work);
  const second = await train(dataset, work);
  assert.ok(Math.abs(first.weights[0] - 2) < 1e-8);
  assert.ok(Math.abs(first.bias - 1) < 1e-8);
  assert.ok(first.loss < 1e-16);
  assert.deepEqual(first, second);
});

test('invalid model dimensions, non-finite inputs and divergent updates are rejected', async () => {
  const dataset = { features: ['x'], x: [[2]], y: [5] };
  const valid = { weights: [0], bias: 0, lr: 0.1, epochs: 1 };
  for (const overrides of [
    { weights: [] }, { weights: [NaN] }, { bias: Infinity },
    { lr: 0 }, { lr: Infinity }, { epochs: 0 }, { epochs: 1.5 }, { lr: 1e308 },
  ]) {
    await assert.rejects(train(dataset, { ...valid, ...overrides }));
  }
});

test('training allows heartbeat failures to interrupt the round', async () => {
  await assert.rejects(train(
    { features: ['x'], x: [[1]], y: [3] },
    { weights: [0], bias: 0, lr: 0.1, epochs: 2 },
    async () => { throw new Error('Coordinator unavailable'); },
  ), /Coordinator unavailable/);
});
