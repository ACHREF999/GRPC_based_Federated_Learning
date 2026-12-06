'use strict';

const { readFileSync } = require('node:fs');
const { setImmediate: yieldToLoop } = require('node:timers/promises');
const { parse } = require('csv-parse/sync');

function loadDataset(filename, target) {
  const rows = parse(readFileSync(filename, 'utf8'), {
    bom: true,
    skip_empty_lines: true,
    trim: true,
  });
  const headers = rows.shift();
  if (!headers || headers.some((name) => !name) || new Set(headers).size !== headers.length) {
    throw new Error('CSV must have non-empty, unique column names.');
  }
  const targetIndex = headers.indexOf(target);
  if (targetIndex === -1) throw new Error(`Target column '${target}' is missing from the CSV.`);
  if (headers.length < 2 || rows.length === 0) {
    throw new Error('CSV must contain at least one feature and one data row.');
  }

  const features = headers.filter((_, index) => index !== targetIndex);
  const x = [];
  const y = [];
  for (const [rowIndex, row] of rows.entries()) {
    const values = row.map((cell, column) => {
      const value = Number(cell);
      if (cell === '' || !Number.isFinite(value)) {
        throw new Error(`CSV data row ${rowIndex + 1}, column '${headers[column]}' must be a finite number.`);
      }
      return value;
    });
    x.push(values.filter((_, index) => index !== targetIndex));
    y.push(values[targetIndex]);
  }
  return { features, x, y };
}

// Minimize mean squared error with full-batch gradient descent. Each round
// starts from the coordinator's model, rather than the previous local model.
async function train(dataset, work, heartbeat = async () => {}) {
  const { x, y, features } = dataset;
  if (work.weights.length !== features.length) {
    throw new Error('Coordinator weights do not match the CSV feature columns.');
  }
  if (!Number.isInteger(work.epochs) || work.epochs < 1 || !Number.isFinite(work.lr) || work.lr <= 0) {
    throw new Error('Coordinator supplied invalid epochs or learning rate.');
  }
  const weights = [...work.weights];
  let bias = work.bias;
  if (![...weights, bias].every(Number.isFinite)) {
    throw new Error('Coordinator supplied non-finite model parameters.');
  }

  for (let epoch = 0; epoch < work.epochs; epoch += 1) {
    const gradients = new Array(weights.length).fill(0);
    let biasGradient = 0;
    for (let row = 0; row < x.length; row += 1) {
      let prediction = bias;
      for (let column = 0; column < weights.length; column += 1) {
        prediction += x[row][column] * weights[column];
      }
      const error = prediction - y[row];
      biasGradient += error;
      for (let column = 0; column < weights.length; column += 1) {
        gradients[column] += error * x[row][column];
      }
      if ((row + 1) % 4096 === 0) {
        await yieldToLoop();
        await heartbeat();
      }
    }
    const step = (2 * work.lr) / x.length;
    for (let column = 0; column < weights.length; column += 1) {
      weights[column] -= step * gradients[column];
    }
    bias -= step * biasGradient;
    if (![...weights, bias].every(Number.isFinite)) {
      throw new Error('Training diverged; use a smaller learning rate.');
    }
    await yieldToLoop();
    await heartbeat();
  }

  let loss = 0;
  for (let row = 0; row < x.length; row += 1) {
    let prediction = bias;
    for (let column = 0; column < weights.length; column += 1) {
      prediction += x[row][column] * weights[column];
    }
    loss += (prediction - y[row]) ** 2;
  }
  loss /= x.length;
  if (!Number.isFinite(loss)) throw new Error('Training loss is not finite; use a smaller learning rate.');
  return { weights, bias, loss };
}

module.exports = { loadDataset, train };
