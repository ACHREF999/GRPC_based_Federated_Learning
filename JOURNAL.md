# Journal service

The journal is an append-only event log, stored in SQLite, that sits next to the
coordinator. It lets a coordinator that crashed or restarted pick up where it
stopped, and keeps a record of everything that happened.

- **The coordinator** writes every state change to the journal *before* acting
  on it: registrations, job starts, accepted updates, finished rounds, dropped
  participants and job ends. At startup it reads the journal back and rebuilds
  its participants and jobs, including the current round and model.
- **Participants**, Node.js and Python alike (optional, `--journal`), add their own audit events: when they
  registered and which rounds they submitted. These never hold up training.
- Heartbeats (`GetWork`) are not logged. After a restart every participant gets
  the normal 60 s to reconnect before it is dropped.

| File | What it is |
| --- | --- |
| `journal.proto` | The `Journal` service: `Append` and `Read` (a stream) |
| `journal.py` | The journal server (port 50053, database `journal.db`) |
| `coordinator.py` | Writes events and recovers from them when `JOURNAL_ADDR` is set |
| `manager.py` | CLI: start a job, check a job, print the journal's history |
| `tests/test_journal.py` | End-to-end test that kills the coordinator and the journal mid-job |

## How failures are handled

| What fails | What happens |
| --- | --- |
| Coordinator crashes | When it restarts, it reads the journal back. Participants retry until it is back, then carry on with the same job and round. |
| Journal is down | The coordinator answers `UNAVAILABLE` to anything that would change state, so nothing is lost. Participants retry, the job pauses, and it continues when the journal is back. |
| Journal reply lost after the event was saved | The coordinator retries with the same idempotency key, so the event is stored only once. Before its next request, it re-reads the journal to pick up anything it missed. |
| A participant tries to write as the coordinator | The journal refuses it. The coordinator uses `JOURNAL_SECRET`; participants use `JOIN_SECRET` and may only write events about themselves. |

Run only one coordinator per journal at a time.

## Settings (environment variables)

| Variable | Used by | Default |
| --- | --- | --- |
| `JOURNAL_PORT` | journal | `50053` |
| `JOURNAL_DB` | journal | `journal.db` in the current folder |
| `JOURNAL_SECRET` | journal, coordinator, manager | `journal-dev` (change it) |
| `JOIN_SECRET` | journal, coordinator, participants | `OKOK` (change it) |
| `JOURNAL_ADDR` | coordinator, manager | empty: the coordinator runs without a journal, as before |
| `COORDINATOR_PORT` | coordinator | `50052` |

The two secrets must be different. If they were the same, any participant could
write as the coordinator.

## Who runs what (team deployment)

| Person | Runs | Where | Needs |
| --- | --- | --- | --- |
| Journal owner | `journal.py` | EC2, as the `fl-journal` service | `JOURNAL_SECRET`, `JOIN_SECRET`, port 50053 open |
| Coordinator owner | `coordinator.py` | EC2, as the `fl-coordinator` service | `JOURNAL_SECRET`, `JOIN_SECRET`, `JOURNAL_ADDR`, port 50052 open |
| Manager | `manager.py` | own laptop | coordinator address; for `history`, the journal address and `JOURNAL_SECRET` |
| Python participant | `participant_python/participant.py` | own laptop | coordinator and journal addresses, `JOIN_SECRET` |
| Node participant | `participant_node/participant.js` | own laptop | coordinator and journal addresses, `JOIN_SECRET` |

Share the two secrets privately (not in the repository): `JOIN_SECRET` with
everyone, `JOURNAL_SECRET` only with the coordinator and manager owners.

- Coordinator on the **same instance** as the journal: `JOURNAL_ADDR=localhost:50053`.
- Coordinator on **another machine**: `JOURNAL_ADDR=<EC2_PUBLIC_IP>:50053`, and the
  security group must allow 50053 from that machine. That machine must itself be
  reachable on 50052 by the participants, which a laptop behind home Wi-Fi
  usually isn't, so EC2 is the simple choice.

Start in this order: journal, coordinator, participants, then the manager.

```powershell
# Python participant (repo root)
$env:JOIN_SECRET = '<join secret>'
python participant_python/participant.py --server <EC2_PUBLIC_IP>:50052 --journal <EC2_PUBLIC_IP>:50053 --id hospital-north --data data/hospital_north.csv

# Node participant (participant_node)
$env:JOIN_SECRET = '<join secret>'
npm start -- --server <EC2_PUBLIC_IP>:50052 --journal <EC2_PUBLIC_IP>:50053 --id hospital-south --data ../data/hospital_south.csv

# Manager (repo root)
$env:JOURNAL_SECRET = '<journal secret>'
python manager.py --server <EC2_PUBLIC_IP>:50052 start --tag insurance --rounds 20 --epochs 5 --lr 0.01
python manager.py --journal <EC2_PUBLIC_IP>:50053 history
```

## Generate the Python stubs

The generated `*_pb2.py` files must match the installed `protobuf` version, so
generate them on each machine that runs Python code. From the repository root:

```sh
python -m pip install -r requirements.txt
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. linreg.proto journal.proto
```

Node.js reads the `.proto` files directly and needs no generated files.

## Run locally

Use four terminals, all in the repository root (PowerShell shown; in bash use `export NAME=value`).

```powershell
# 1. journal
$env:JOURNAL_SECRET = 'change-me-journal'; $env:JOIN_SECRET = 'change-me-join'
python journal.py

# 2. coordinator
$env:JOURNAL_SECRET = 'change-me-journal'; $env:JOIN_SECRET = 'change-me-join'
$env:JOURNAL_ADDR = 'localhost:50053'
python coordinator.py

# 3. and 4. participants (from participant_node)
$env:JOIN_SECRET = 'change-me-join'
npm start -- --id north --data ../data/hospital_north.csv --journal localhost:50053
npm start -- --id south --data ../data/hospital_south.csv --journal localhost:50053
```

Then, in another terminal in the repository root:

```powershell
$env:JOURNAL_SECRET = 'change-me-journal'
python manager.py start --tag insurance --rounds 20 --epochs 5 --lr 0.01
python manager.py history                  # everything
python manager.py history --job <JOB_ID>   # one job
python manager.py history --source south   # one participant's own events
```

### Try a crash by hand

1. Start a long job: `python manager.py start --tag insurance --rounds 200 --epochs 5 --lr 0.01`.
2. While it runs, stop the coordinator with Ctrl+C. The manager and the participants report that they are retrying.
3. Start the coordinator again. It logs `recovered from journal up to #N: ... (1 running)`, and the job carries on from the same round.

Stopping and restarting the journal instead pauses the job the same way.

The database is a plain SQLite file. To look inside it, run
`sqlite3 journal.db "SELECT seq, source, kind, job_id, participant_id, event_json FROM events"`.

## Automated test

From the repository root, with Node.js and `npm ci` already run in `participant_node`:

```sh
python tests/test_journal.py
```

The test runs everything as real processes on free local ports, with stubs, the
database and logs in a temporary folder. It checks that:

- a job survives a hard kill of the coordinator and ends with exactly the same model as a run without failures;
- a job survives a hard kill of the journal in the same way;
- every round is logged exactly once, and participant audit events are present;
- duplicate appends are stored once;
- participants cannot write as the coordinator, or as each other.

`cd participant_node && npm test && npm run test:integration` still checks the
participant and coordinator on their own, without a journal.

## Deploy on the EC2 instance

The journal runs on the same instance as the coordinator. These steps assume
Ubuntu, with the repository in `/home/ubuntu/GRPC_based_Federated_Learning`.

**1. Install and generate the stubs**

```sh
cd ~/GRPC_based_Federated_Learning && git pull
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. linreg.proto journal.proto
sudo mkdir -p /var/lib/simple-fl && sudo chown ubuntu /var/lib/simple-fl
```

**2. Put the secrets in a file that only root can read** (`/etc/simple-fl.env`, with `sudo chmod 600`)

```sh
JOIN_SECRET=<long random string>
JOURNAL_SECRET=<a different long random string>
JOURNAL_DB=/var/lib/simple-fl/journal.db
JOURNAL_ADDR=localhost:50053
```

To make a random string, run `openssl rand -hex 24`.

**3. Run both as systemd services, so they restart by themselves after a crash or a reboot**

`/etc/systemd/system/fl-journal.service`:

```ini
[Unit]
Description=Federated learning journal
After=network.target

[Service]
User=ubuntu
WorkingDirectory=/home/ubuntu/GRPC_based_Federated_Learning
EnvironmentFile=/etc/simple-fl.env
ExecStart=/home/ubuntu/GRPC_based_Federated_Learning/.venv/bin/python journal.py
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
```

`/etc/systemd/system/fl-coordinator.service` is the same, except for these lines:

```ini
Description=Federated learning coordinator
After=network.target fl-journal.service
Wants=fl-journal.service
ExecStart=/home/ubuntu/GRPC_based_Federated_Learning/.venv/bin/python coordinator.py
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now fl-journal fl-coordinator
journalctl -u fl-coordinator -f        # systemd's log viewer, not our journal
```

**4. Security group (inbound rules)**

- TCP 50052: the coordinator. Participants and the manager need it.
- TCP 50053: the journal. Open it only if participants send audit events (`--journal`) or you run `manager.py history` from your laptop. Limit it to your participants' IP addresses. The coordinator reaches the journal through `localhost` and does not need this rule.

**5. Test against EC2 from your machines**

```sh
# participants, from participant_node, with JOIN_SECRET set
npm start -- --server <EC2_PUBLIC_IP>:50052 --journal <EC2_PUBLIC_IP>:50053 --id north --data ../data/hospital_north.csv
npm start -- --server <EC2_PUBLIC_IP>:50052 --journal <EC2_PUBLIC_IP>:50053 --id south --data ../data/hospital_south.csv

# manager, from the repository root, with JOURNAL_SECRET set
python manager.py --server <EC2_PUBLIC_IP>:50052 --journal <EC2_PUBLIC_IP>:50053 start --tag insurance --rounds 200
```

While the job runs, simulate a crash on the instance:

```sh
sudo systemctl kill -s KILL fl-coordinator
```

systemd restarts the coordinator about 2 seconds later. The manager prints a few
`UNAVAILABLE ... retrying` lines and then the same job continues from the same
round. Afterwards, run `python manager.py --journal <EC2_PUBLIC_IP>:50053 history`
to see the whole story, including both participants' events.

**Backups:** run `sqlite3 /var/lib/simple-fl/journal.db ".backup /var/lib/simple-fl/backup.db"`,
or take EBS snapshots.

## Limitations

- Connections are not encrypted, the same as the existing coordinator. On a
  public address, anyone who can watch the traffic can read the secrets and the
  model. Adding TLS (`grpc.ssl_server_credentials`) is the next step if this is
  more than a demo.
- The journal and the coordinator share one instance. A process crash is fully
  covered. If the instance itself is lost, the database survives on the EBS
  volume, but nothing runs until the instance is back.
- The coordinator writes events one at a time while it holds its lock. That is
  more than fast enough for a few participants. Hundreds of updates a second
  would need batching.
