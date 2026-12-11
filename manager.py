"""Start and watch jobs on the coordinator, and print the journal's history.

  python manager.py start --tag insurance --rounds 20 --epochs 5 --lr 0.01
  python manager.py status JOB_ID
  python manager.py history [--job JOB_ID] [--participant ID] [--source coordinator]

Options go before the command: python manager.py --server EC2_IP:50052 start --tag insurance
(--addr is accepted as another name for --server). history needs --journal and JOURNAL_SECRET.
"""

import argparse
import os
import time
from datetime import datetime

import grpc
from google.protobuf import json_format

import journal_pb2 as jpb
import journal_pb2_grpc as jpbg
import linreg_pb2 as pb
import linreg_pb2_grpc as pbg


def show(status):
    losses = ", ".join(f"{x:.4f}" for x in status.losses[-5:])
    print(f"job {status.job_id}: {status.state} {status.message} | round {len(status.losses)}/{status.rounds}"
          f" | participants {list(status.participants)} | last losses [{losses}]")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", "--addr", dest="server",
                        default=os.environ.get("COORDINATOR_ADDR", "localhost:50052"),
                        help="coordinator HOST:PORT (COORDINATOR_ADDR)")
    parser.add_argument("--journal", default=os.environ.get("JOURNAL_ADDR", "localhost:50053"),
                        help="journal HOST:PORT for history (JOURNAL_ADDR)")
    parser.add_argument("--secret", default=os.environ.get("JOURNAL_SECRET", "journal-dev"),
                        help="journal secret for history (JOURNAL_SECRET or JOIN_SECRET)")
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start")
    start.add_argument("--tag", required=True)
    start.add_argument("--rounds", type=int, default=20)
    start.add_argument("--epochs", type=int, default=5)
    start.add_argument("--lr", type=float, default=0.01)
    start.add_argument("--no-wait", action="store_true", help="return after starting")
    status = commands.add_parser("status")
    status.add_argument("job_id")
    history = commands.add_parser("history")
    history.add_argument("--job", default="")
    history.add_argument("--participant", default="")
    history.add_argument("--source", default="")
    args = parser.parse_args()

    if args.command == "history":
        with grpc.insecure_channel(args.journal) as channel:
            request = jpb.ReadRequest(secret=args.secret, job_id=args.job,
                                      participant_id=args.participant, source=args.source)
            for e in jpbg.JournalStub(channel).Read(request, timeout=30):
                kind = e.event.WhichOneof("kind")
                details = json_format.MessageToDict(getattr(e.event, kind))
                for key in ("weights",):            # keep lines short
                    if key in details:
                        details[key] = f"[{len(details[key])} values]"
                when = datetime.fromtimestamp(e.time_ms / 1000).strftime("%Y-%m-%d %H:%M:%S")
                print(f"#{e.seq:<5} {when} {e.source:<14} {kind:<16} job={e.event.job_id or '-':<9}"
                      f" participant={e.event.participant_id or '-':<14} {details}")
        return

    with grpc.insecure_channel(args.server) as channel:
        stub = pbg.LinRegStub(channel)
        if args.command == "status":
            show(stub.GetJob(pb.JobId(job_id=args.job_id), timeout=10))
            return
        result = stub.StartJob(pb.JobRequest(tag=args.tag, rounds=args.rounds,
                                             epochs=args.epochs, lr=args.lr), timeout=10)
        show(result)
        while not args.no_wait and result.state == "RUNNING":
            time.sleep(1)
            try:
                result = stub.GetJob(pb.JobId(job_id=result.job_id), timeout=10)
                show(result)
            except grpc.RpcError as e:              # e.g. the coordinator is restarting
                print(f"coordinator: {e.code().name} {e.details()}; retrying")
        if result.state == "FINISHED":
            print("weights:", dict(zip(result.feature_names, (round(w, 4) for w in result.weights))),
                  "bias:", round(result.bias, 4))


if __name__ == "__main__":
    try:
        main()
    except grpc.RpcError as e:
        raise SystemExit(f"{e.code().name}: {e.details()}")
