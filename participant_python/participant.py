"""Python federated linear regression participant.

The Python counterpart of participant_node/participant.js. It registers its
local CSV with the coordinator, polls for work, trains locally and submits
weights, bias and loss. Raw data never leaves this process.

    python participant_python/participant.py --id participant1 --tag insurance [--journal HOST:50053]

Set JOIN_SECRET to the coordinator's secret (default: OKOK). With --journal, the
participant also records its own audit events (registered, update_sent) in the
journal; a slow or missing journal only prints a warning and never holds up training.
"""
import argparse
import os
from pathlib import Path
import signal
import sys
import threading
import time

import grpc

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                 # shared generated stubs live at the repo root

import linreg_pb2 as pb                       # noqa: E402
import linreg_pb2_grpc as pbg                 # noqa: E402
import journal_pb2 as jpb                     # noqa: E402
import journal_pb2_grpc as jpbg               # noqa: E402

from model import load_dataset, train         # noqa: E402

RETRYABLE = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)
DEADLINE = 10           # seconds per RPC
HEARTBEAT_EVERY = 10    # seconds; coordinator drops silent participants after 60


class Stopped(Exception):
    pass


class JournalClient:
    """Sends this participant's audit events to the journal in the background."""

    def __init__(self, address, participant_id, secret):
        self.participant_id = participant_id
        self.secret = secret
        self.channel = grpc.insecure_channel(address)
        self.stub = jpbg.JournalStub(self.channel)

    def append(self, key, **event):
        request = jpb.AppendRequest(
            source=self.participant_id, secret=self.secret, idempotency_key=key,
            event=jpb.Event(participant_id=self.participant_id, **event),
        )

        def done(future):
            error = future.exception()
            if error is not None:
                details = error.details() if isinstance(error, grpc.RpcError) else str(error)
                print(f"Journal append failed: {details}", file=sys.stderr, flush=True)

        self.stub.Append.future(request, timeout=DEADLINE).add_done_callback(done)

    def close(self):
        self.channel.close()


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Python federated linear regression participant")
    parser.add_argument("--server", default="localhost:50052", help="coordinator HOST:PORT")
    parser.add_argument("--id", default="participant1", help="unique participant ID")
    parser.add_argument("--data", default=str(ROOT / "data" / "hospital_north.csv"),
                        help="prepared numeric CSV (default: ../data/hospital_north.csv)")
    parser.add_argument("--target", default="charges_k", help="label column")
    parser.add_argument("--tag", default="insurance", help="dataset tag shared with the manager")
    parser.add_argument("--poll-ms", type=int, default=1000, help="poll interval, 1..10000 ms")
    parser.add_argument("--journal", default="", help="journal HOST:PORT for this participant's audit events")
    args = parser.parse_args(argv)
    for name in ("server", "id", "data", "target", "tag"):
        if not getattr(args, name).strip():
            parser.error(f"--{name} must not be empty.")
    if not 1 <= args.poll_ms <= 10000:
        parser.error("--poll-ms must be an integer between 1 and 10000.")
    return args


def run(args, stop):
    features, x, y = load_dataset(args.data, args.target)
    print(f"Loaded {len(x)} samples; features: {', '.join(features)}", flush=True)
    secret = os.environ.get("JOIN_SECRET", "OKOK")
    channel = grpc.insecure_channel(args.server)
    stub = pbg.LinRegStub(channel)
    request = pb.WorkRequest(participant_id=args.id)
    journal = JournalClient(args.journal.strip(), args.id, secret) if args.journal.strip() else None
    registered = False
    last_poll = 0.0

    def heartbeat():
        # GetWork doubles as a heartbeat during long training rounds.
        nonlocal last_poll
        if stop.is_set():
            raise Stopped()
        if time.monotonic() - last_poll >= HEARTBEAT_EVERY:
            stub.GetWork(request, timeout=DEADLINE)
            last_poll = time.monotonic()

    try:
        while not stop.is_set():
            try:
                if not registered:
                    stub.Register(pb.RegisterRequest(
                        participant_id=args.id, secret=secret, tag=args.tag,
                        feature_names=features, num_samples=len(x),
                    ), timeout=DEADLINE)
                    registered = True
                    print(f"Registered {args.id} with {args.server} (tag={args.tag})", flush=True)
                    if journal:
                        journal.append(f"registered:{os.getpid()}:{int(time.time() * 1000)}",
                                       registered=jpb.Registered(tag=args.tag, feature_names=features,
                                                                 num_samples=len(x)))
                work = stub.GetWork(request, timeout=DEADLINE)
                last_poll = time.monotonic()
                if work.job_id:
                    weights, bias, loss = train(features, x, y, list(work.weights), work.bias,
                                                work.lr, work.epochs, heartbeat)
                    stub.SubmitUpdate(pb.Update(
                        participant_id=args.id, job_id=work.job_id, round=work.round,
                        weights=weights, bias=bias, loss=loss,
                    ), timeout=DEADLINE)
                    print(f"job={work.job_id} round={work.round} loss={loss:.6f}", flush=True)
                    if journal:
                        journal.append(f"update_sent:{work.job_id}:{work.round}", job_id=work.job_id,
                                       update_sent=jpb.UpdateSent(round=work.round, loss=loss))
            except Stopped:
                break
            except grpc.RpcError as error:
                if stop.is_set():
                    break
                if error.code() == grpc.StatusCode.NOT_FOUND:
                    registered = False          # coordinator restarted and forgot us
                elif error.code() not in RETRYABLE:
                    raise
                print(f"Coordinator request failed: {error.details()}; retrying.", file=sys.stderr, flush=True)
            stop.wait(args.poll_ms / 1000)
    finally:
        channel.close()
        if journal:
            journal.close()


def main(argv=None):
    args = parse_args(argv)
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    try:
        run(args, stop)
    except (OSError, ValueError) as error:
        print(f"Participant failed: {error}", file=sys.stderr, flush=True)
        return 1
    except grpc.RpcError as error:
        print(f"Participant failed: {error.details()}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
