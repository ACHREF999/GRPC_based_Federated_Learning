# Minimal federated learning over gRPC

Federated linear regression: each participant trains on its own CSV and sends only
model weights; the coordinator averages them, weighted by sample count. A journal
service keeps an event log so the coordinator can recover after a crash.

| Component | File | Default port |
| --- | --- | --- |
| Coordinator | `coordinator.py` | 50052 |
| Journal | `journal.py` (details: `JOURNAL.md`) | 50053 |
| Manager CLI | `manager.py` | - |
| Python participant | `participant_python/participant.py` | - |
| Node.js participant | `participant_node/participant.js` | - |

## Setup (Python parts)

In a virtual environment, from the repository root:

```sh
pip install -r requirements.txt
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. linreg.proto journal.proto
```

Regenerate the stubs on each machine: they must match its installed protobuf.

Node participant: `cd participant_node && npm ci` (Node.js 22+).

## Run

Set the same secrets everywhere (PowerShell shown; in bash use `export NAME=value`):
`JOIN_SECRET` for the journal, coordinator and participants; `JOURNAL_SECRET`
(different) for the journal, coordinator and `manager.py history`.

```powershell
python journal.py                                                    # 1. journal
$env:JOURNAL_ADDR = 'localhost:50053'; python coordinator.py         # 2. coordinator
python participant_python/participant.py --server HOST:50052 --journal HOST:50053 --id hospital-north --data data/hospital_north.csv
cd participant_node; npm start -- --server HOST:50052 --journal HOST:50053 --id hospital-south --data ../data/hospital_south.csv
python manager.py --server HOST:50052 start --tag insurance --rounds 20 --epochs 5 --lr 0.01
python manager.py --server HOST:50052 status JOB_ID
python manager.py --journal HOST:50053 history
```

Without `JOURNAL_ADDR` the coordinator runs without a journal (state is lost on
restart), and `--journal` is optional for participants.

For the EC2 deployment and who runs what, see `JOURNAL.md`.

## Tests

```sh
python tests/test_journal.py                     # crashes of coordinator and journal
python participant_python/test_integration.py
cd participant_node && npm test && npm run test:integration
```
