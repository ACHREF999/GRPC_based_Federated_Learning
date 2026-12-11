# Node.js participant

The second participant for the SIMPLE linear regression demo. It loads the shared
`../linreg.proto`, registers its local dataset, polls for work, trains using
full-batch gradient descent on mean squared error, and submits weights, bias and
loss. The coordinator averages updates using each participant's sample count.
Training data stays local.

## Setup

Use Node.js 22 or newer. From `participant_node`:

```sh
npm ci
```

Prepare the numeric datasets from the repository root using the existing script:

```sh
python -m pip install pandas
python data/prepare_data.py
```

This creates `data/hospital_north.csv` and `data/hospital_south.csv`. The default
Node.js participant uses the south dataset. Give the Python participant the
north dataset, with the same tag, target and feature column order.

## Run

Start the existing coordinator, then from `participant_node` run:

```sh
npm start -- --id participant2 --server localhost:50052 --tag insurance
```

For a custom prepared dataset:

```sh
npm start -- --data ../data/hospital_south.csv --target charges_k
```

All columns except the target become features in CSV header order. Values must
be finite numbers; prepare the raw `insurance.csv` before using it. The default
data path is relative to this component; an explicit `--data` path is relative
to the current working directory.

Set the `JOIN_SECRET` environment variable if the coordinator uses a secret
other than `OKOK`. For example, in PowerShell:

```powershell
$env:JOIN_SECRET = 'your-shared-secret'
npm start
```

Each participant needs a unique `--id`. Participants in one job must register
the same `--tag` and exactly the same ordered feature names. Ask the manager to
start a job with that tag after participants have registered. A starting setting
for the prepared insurance data is `rounds=20`, `epochs=5`, `lr=0.01`.

Add `--journal HOST:PORT` to also send this participant's audit events
(registrations and submitted rounds) to the journal service; see `../JOURNAL.md`.

The participant logs each submitted round and stays available for later jobs.
It retries temporary connection failures and re-registers after a coordinator
restart. Press Ctrl+C to stop. Use `npm start -- --help` for all options.

## Verification

```sh
npm test
```

Tests cover CSV validation, exact gradient calculations, convergence, invalid
model parameters and interrupted training.

Run the integration check with Python and the coordinator's dependencies available:

```sh
python -m pip install -r ../requirements.txt pandas
npm run test:integration
```

This starts the existing Python coordinator on a temporary local port and runs
Node participants against it. It checks weighted aggregation, multiple jobs,
recovery after a coordinator restart, rejected secrets, and 20 training rounds
on the prepared insurance data. Generated Python stubs and datasets stay in a
temporary directory.

The checked-in Python stubs require the gRPC/protobuf versions named in their
headers. If the coordinator cannot import them with your installed runtime,
regenerate them locally with a matching `grpcio-tools` installation, from
the repository root:

```sh
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. linreg.proto
```

Node.js loads the protocol directly and does not use these generated Python files.
The client follows the official [gRPC Node.js loading workflow](https://grpc.io/docs/languages/node/basics/)
and uses [CSV Parse](https://csv.js.org/parse/api/sync/) for local CSV files.
