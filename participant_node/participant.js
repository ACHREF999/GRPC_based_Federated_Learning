'use strict';

const path = require('node:path');
const { parseArgs } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { loadDataset, train } = require('./model');

const HELP = `Node.js federated linear regression participant

Usage: npm start -- [options]

  --server HOST:PORT  Coordinator address (default: localhost:50052)
  --id ID             Unique participant ID (default: participant2)
  --data PATH         Prepared numeric CSV (default: ../data/hospital_south.csv)
  --target COLUMN     Label column (default: charges_k)
  --tag TAG           Dataset tag shared with the manager (default: insurance)
  --poll-ms MS        Poll interval, 1..10000 ms (default: 1000)
  --journal HOST:PORT Journal address for this participant's audit events
                      (default: none; e.g. localhost:50053)
  --help              Show this help

Set JOIN_SECRET to the coordinator's secret (default: OKOK).
Relative --data paths are resolved from the current working directory.
`;

function rpc(client, method, request) {
  return new Promise((resolve, reject) => {
    client[method](request, { deadline: Date.now() + 10000 }, (error, response) => {
      if (error) reject(error);
      else resolve(response);
    });
  });
}

// Audit events go to the journal in the background: a slow or missing journal
// only produces a warning and never holds up training.
function openJournal(address, participantId, secret) {
  const definition = protoLoader.loadSync(path.join(__dirname, '..', 'journal.proto'), {
    keepCase: true,
    defaults: true,
    oneofs: true,
  });
  const { Journal } = grpc.loadPackageDefinition(definition).journal;
  const client = new Journal(address, grpc.credentials.createInsecure());
  return {
    append(key, event) {
      const request = {
        source: participantId,
        secret,
        idempotency_key: key,
        event: { participant_id: participantId, ...event },
      };
      rpc(client, 'Append', request).catch((error) => {
        console.error(`Journal append failed: ${error.details || error.message}`);
      });
    },
    close: () => client.close(),
  };
}

async function main() {
  const { values } = parseArgs({
    options: {
      server: { type: 'string', default: 'localhost:50052' },
      id: { type: 'string', default: 'participant2' },
      data: { type: 'string', default: path.join(__dirname, '..', 'data', 'hospital_south.csv') },
      target: { type: 'string', default: 'charges_k' },
      tag: { type: 'string', default: 'insurance' },
      'poll-ms': { type: 'string', default: '1000' },
      journal: { type: 'string', default: '' },
      help: { type: 'boolean', default: false },
    },
  });
  if (values.help) {
    console.log(HELP);
    return;
  }
  for (const name of ['server', 'id', 'data', 'target', 'tag']) {
    if (!values[name].trim()) throw new Error(`--${name} must not be empty.`);
  }
  const pollMs = Number(values['poll-ms']);
  if (!Number.isInteger(pollMs) || pollMs < 1 || pollMs > 10000) {
    throw new Error('--poll-ms must be an integer between 1 and 10000.');
  }
  const dataset = loadDataset(values.data, values.target);
  const definition = protoLoader.loadSync(path.join(__dirname, '..', 'linreg.proto'), {
    keepCase: true,
    defaults: true,
  });
  const { LinReg } = grpc.loadPackageDefinition(definition).linreg;
  const client = new LinReg(values.server, grpc.credentials.createInsecure());
  const secret = process.env.JOIN_SECRET ?? 'OKOK';
  const journal = values.journal.trim() ? openJournal(values.journal.trim(), values.id, secret) : null;
  const cancellation = new AbortController();
  const stop = () => {
    cancellation.abort();
    client.close();
    journal?.close();
  };
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  let registered = false;
  let lastPoll = 0;

  try {
    console.log(`Loaded ${dataset.x.length} samples; features: ${dataset.features.join(', ')}`);
    while (!cancellation.signal.aborted) {
      try {
        if (!registered) {
          await rpc(client, 'Register', {
            participant_id: values.id,
            secret,
            tag: values.tag,
            feature_names: dataset.features,
            num_samples: dataset.x.length,
          });
          registered = true;
          console.log(`Registered ${values.id} with ${values.server} (tag=${values.tag})`);
          journal?.append(`registered:${process.pid}:${Date.now()}`, {
            registered: { tag: values.tag, feature_names: dataset.features, num_samples: dataset.x.length },
          });
        }
        const request = { participant_id: values.id };
        const work = await rpc(client, 'GetWork', request);
        lastPoll = Date.now();
        if (work.job_id) {
          const result = await train(dataset, work, async () => {
            cancellation.signal.throwIfAborted();
            // GetWork also acts as a heartbeat during longer training rounds.
            if (Date.now() - lastPoll >= 10000) {
              await rpc(client, 'GetWork', request);
              lastPoll = Date.now();
            }
          });
          await rpc(client, 'SubmitUpdate', {
            ...request,
            job_id: work.job_id,
            round: work.round,
            ...result,
          });
          console.log(`job=${work.job_id} round=${work.round} loss=${result.loss.toFixed(6)}`);
          journal?.append(`update_sent:${work.job_id}:${work.round}`, {
            job_id: work.job_id, update_sent: { round: work.round, loss: result.loss },
          });
        }
      } catch (error) {
        if (cancellation.signal.aborted) break;
        if (error.code === grpc.status.NOT_FOUND) {
          registered = false;
        } else if (![grpc.status.UNAVAILABLE, grpc.status.DEADLINE_EXCEEDED].includes(error.code)) {
          throw error;
        }
        console.error(`Coordinator request failed: ${error.details || error.message}; retrying.`);
      }
      await sleep(pollMs, undefined, { signal: cancellation.signal });
    }
  } catch (error) {
    if (!cancellation.signal.aborted) throw error;
  } finally {
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
    client.close();
    journal?.close();
  }
}

if (require.main === module) {
  main().catch((error) => {
    console.error(`Participant failed: ${error.details || error.message}`);
    process.exitCode = 1;
  });
}
