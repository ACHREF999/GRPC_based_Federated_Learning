# Python participant

The Python counterpart of `participant_node`. It registers its local CSV with the
coordinator, polls `GetWork`, trains with full-batch gradient descent on mean
squared error, and submits weights, bias and loss with `SubmitUpdate`. The
coordinator averages updates weighted by each participant's sample count.
Training data never leaves this process.

The training maths is identical to `participant_node/model.js`, so Python and
Node.js participants can join the same job.

## Setup

Python 3.10 or newer. From the repository root:

```sh
python -m pip install -r requirements.txt pandas
python data/prepare_data.py
```

This creates `data/hospital_north.csv` and `data/hospital_south.csv`. The Python
participant uses the north dataset by default; the Node.js participant uses the
south one. The participant itself uses only the standard library plus `grpcio`
and `protobuf` (`pandas` is only for `prepare_data.py`).

It imports the generated `linreg_pb2.py` / `linreg_pb2_grpc.py` from the
repository root. If they don't match your installed gRPC version, regenerate them
from the root:

```sh
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. linreg.proto journal.proto
```

## Run

Start the coordinator (`python coordinator.py`), then from the repository root:

```sh
python participant_python/participant.py --id participant1 --server localhost:50052 --tag insurance
```

Options: `--data PATH` (prepared numeric CSV), `--target COLUMN` (default
`charges_k`), `--tag TAG`, `--poll-ms MS` (1..10000, default 1000), and
`--journal HOST:PORT` to also record this participant's own audit events
(`registered`, `update_sent`) in the journal (see `JOURNAL.md`). A slow or
missing journal only prints a warning and never holds up training. All columns
except the target become features in CSV header order. Set `JOIN_SECRET` if the
coordinator doesn't use the default `OKOK`.

Example two-hospital run, in separate terminals:

```sh
python coordinator.py
python participant_python/participant.py --id north                       # north CSV by default
cd participant_node && npm start -- --id south                            # south CSV by default
python manager.py start --tag insurance --rounds 20 --epochs 5 --lr 0.01
```

Each participant needs a unique `--id`. Participants in one job must use the
same `--tag` and the same ordered feature columns. The participant retries
temporary connection failures, re-registers after a coordinator restart, keeps
polling during long rounds as a heartbeat, and stays available for later jobs.
Press Ctrl+C to stop.

## Verification

From the repository root:

```sh
python -m unittest discover -s participant_python -p "test_model.py" -v
python participant_python/test_integration.py -v
```

The unit tests cover CSV validation, exact gradients, convergence, invalid
model parameters and interrupted training. The integration tests start the real
coordinator in-process and run participant processes against it: exact
sample-weighted aggregation, a 20-round job, recovery after a coordinator
restart, a rejected join secret, and 20 rounds on the insurance data with a
Python north participant and a Node.js south participant (if `participant_node`
has run `npm ci`; otherwise both are Python).
