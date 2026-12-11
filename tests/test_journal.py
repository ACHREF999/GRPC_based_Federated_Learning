"""End-to-end check of the journal with real processes.

Starts the journal, the coordinator and two Node participants on free local
ports, then:
  1. runs a reference job without failures;
  2. kills the coordinator in the middle of a job, restarts it, and checks the
     job resumes from the journal and ends with the reference model;
  3. kills the journal in the middle of a job, restarts it, and checks the job
     resumes and ends with the reference model;
  4. checks participant audit events, idempotency and access rules.

Python stubs, the database and logs go to a temporary directory.
Run from the repository root:  python tests/test_journal.py
"""

import importlib
import math
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections import Counter

import grpc
from grpc_tools import protoc

ROOT = Path(__file__).resolve().parents[1]
NO_WINDOW = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
LAUNCH = ("import os, runpy, sys; stubs, script = sys.argv[1:3]; sys.argv = [script];"
          " sys.path[:0] = [stubs, os.path.dirname(script)]; runpy.run_path(script, run_name='__main__')")
JOIN_SECRET, JOURNAL_SECRET = "test-join", "test-journal"
ROUNDS = 30


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(predicate, description, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {description}")


def main():
    node = shutil.which("node")
    if node is None:
        raise RuntimeError("Node.js is required")
    with tempfile.TemporaryDirectory(prefix="simple-fl-journal-") as temporary:
        scratch = Path(temporary)
        if protoc.main(["grpc_tools.protoc", f"-I{ROOT}", f"--python_out={scratch}",
                        f"--grpc_python_out={scratch}", str(ROOT / "linreg.proto"),
                        str(ROOT / "journal.proto")]) != 0:
            raise RuntimeError("could not generate Python stubs")
        sys.path.insert(0, str(scratch))
        pb, pbg = importlib.import_module("linreg_pb2"), importlib.import_module("linreg_pb2_grpc")
        jpb, jpbg = importlib.import_module("journal_pb2"), importlib.import_module("journal_pb2_grpc")

        journal_port, coordinator_port = free_port(), free_port()
        env = {**os.environ, "JOIN_SECRET": JOIN_SECRET, "JOURNAL_SECRET": JOURNAL_SECRET,
               "JOURNAL_PORT": str(journal_port), "JOURNAL_DB": str(scratch / "journal.db"),
               "COORDINATOR_PORT": str(coordinator_port), "JOURNAL_ADDR": f"127.0.0.1:{journal_port}"}
        processes, logs = {}, []

        def start(name, args):
            output = (scratch / f"{name}.log").open("a", encoding="utf-8")
            logs.append(output)
            processes[name] = subprocess.Popen(args, stdout=output, stderr=subprocess.STDOUT,
                                               env=env, creationflags=NO_WINDOW)

        def start_python(name, script):
            start(name, [sys.executable, "-c", LAUNCH, str(scratch), str(ROOT / script)])

        def kill(name):
            processes[name].kill()                       # no clean shutdown: a crash
            processes[name].wait(timeout=10)

        def check_alive():
            for name, process in processes.items():
                if process.poll() is not None:
                    raise AssertionError(f"{name} exited early with {process.returncode}")

        journal_channel = grpc.insecure_channel(f"127.0.0.1:{journal_port}")
        coordinator_channel = grpc.insecure_channel(f"127.0.0.1:{coordinator_port}")
        journal, stub = jpbg.JournalStub(journal_channel), pbg.LinRegStub(coordinator_channel)

        def history(**filters):
            return list(journal.Read(jpb.ReadRequest(secret=JOURNAL_SECRET, **filters), timeout=10))

        def job(job_id):
            try:
                return stub.GetJob(pb.JobId(job_id=job_id), timeout=5)
            except grpc.RpcError as e:
                if e.code() != grpc.StatusCode.UNAVAILABLE:
                    raise
                return None

        def finish(job_id):
            def done():
                check_alive()
                status = job(job_id)
                return status is not None and status.state != "RUNNING"
            wait_until(done, f"job {job_id} to end", timeout=60)
            status = job(job_id)
            assert status.state == "FINISHED", (status.state, status.message)
            assert len(status.losses) == ROUNDS
            return status

        def start_job_and_wait_for(rounds_done):
            status = stub.StartJob(pb.JobRequest(tag="exact", rounds=ROUNDS, epochs=5, lr=0.01), timeout=5)
            wait_until(lambda: len(job(status.job_id).losses) >= rounds_done, "a few rounds")
            assert job(status.job_id).state == "RUNNING", "job ended before the failure could be injected"
            return status.job_id

        def same_model(a, b):
            return all(math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-12)
                       for x, y in zip([*a.weights, a.bias, *a.losses], [*b.weights, b.bias, *b.losses]))

        try:
            start_python("journal", "journal.py")
            grpc.channel_ready_future(journal_channel).result(timeout=15)
            start_python("coordinator", "coordinator.py")
            grpc.channel_ready_future(coordinator_channel).result(timeout=15)

            for participant_id, rows in [("node-one", "x,y\n1,3\n"), ("node-two", "x,y\n2,5\n3,7\n")]:
                data = scratch / f"{participant_id}.csv"
                data.write_text(rows, encoding="utf-8")
                start(participant_id, [node, str(ROOT / "participant_node" / "participant.js"),
                                       "--server", f"127.0.0.1:{coordinator_port}",
                                       "--journal", f"127.0.0.1:{journal_port}",
                                       "--id", participant_id, "--data", str(data),
                                       "--target", "y", "--tag", "exact", "--poll-ms", "100"])
            wait_until(lambda: check_alive() or {e.event.participant_id for e in history(source="coordinator")}
                       >= {"node-one", "node-two"}, "both participants to register")

            # 1. reference run
            reference = stub.StartJob(pb.JobRequest(tag="exact", rounds=ROUNDS, epochs=5, lr=0.01), timeout=5)
            reference = finish(reference.job_id)
            print(f"PASS: reference job {reference.job_id}, loss {reference.losses[0]:.4f} -> {reference.losses[-1]:.4f}")

            # 2. coordinator crash in the middle of a job
            job_id = start_job_and_wait_for(rounds_done=5)
            kill("coordinator")
            start_python("coordinator", "coordinator.py")
            recovered = finish(job_id)
            assert same_model(recovered, reference), "recovered job differs from the reference"
            assert job(reference.job_id).state == "FINISHED", "earlier job was forgotten"
            print(f"PASS: coordinator killed during job {job_id}; restarted, resumed and matched the reference")

            # 3. journal crash in the middle of a job
            job_id = start_job_and_wait_for(rounds_done=5)
            kill("journal")
            time.sleep(1.5)                               # participants hit UNAVAILABLE meanwhile
            stalled = job(job_id)
            assert stalled is None or stalled.state == "RUNNING"
            start_python("journal", "journal.py")
            recovered = finish(job_id)
            assert same_model(recovered, reference), "job after journal outage differs from the reference"
            print(f"PASS: journal killed during job {job_id}; restarted and the job finished correctly")

            # 4. the log itself
            events = history(source="coordinator")
            assert [e.seq for e in events] == sorted({e.seq for e in events})
            rounds = Counter((e.event.job_id, e.event.round_completed.round)
                             for e in events if e.event.WhichOneof("kind") == "round_completed")
            assert len(rounds) == 3 * ROUNDS and set(rounds.values()) == {1}, "missing or repeated rounds"
            sent = [e for e in history(source="node-one") if e.event.WhichOneof("kind") == "update_sent"]
            started = {e.event.job_id for e in events if e.event.WhichOneof("kind") == "job_started"}
            assert len(started) == 3 and {e.event.job_id for e in sent} == started, "participant audit events missing"
            print(f"PASS: {len(events)} coordinator events, each round once; "
                  f"{len(history())} events in total including participants'")

            event = jpb.Event(participant_id="node-one", update_sent=jpb.UpdateSent(round=1))
            first = journal.Append(jpb.AppendRequest(source="node-one", secret=JOIN_SECRET,
                                                     idempotency_key="k1", event=event), timeout=5)
            again = journal.Append(jpb.AppendRequest(source="node-one", secret=JOIN_SECRET,
                                                     idempotency_key="k1", event=event), timeout=5)
            assert again.duplicate and again.seq == first.seq
            for request, code in [
                (jpb.AppendRequest(source="coordinator", secret=JOIN_SECRET, event=jpb.Event(
                    job_id="x", job_ended=jpb.JobEnded(state="FAILED"))), grpc.StatusCode.PERMISSION_DENIED),
                (jpb.AppendRequest(source="node-one", secret=JOIN_SECRET, event=jpb.Event(
                    participant_id="node-two", update_sent=jpb.UpdateSent())), grpc.StatusCode.PERMISSION_DENIED),
                (jpb.AppendRequest(source="node-one", secret=JOIN_SECRET, event=jpb.Event(
                    participant_id="node-one", job_ended=jpb.JobEnded())), grpc.StatusCode.INVALID_ARGUMENT),
                (jpb.AppendRequest(source="coordinator", secret="wrong", event=jpb.Event(
                    job_ended=jpb.JobEnded())), grpc.StatusCode.PERMISSION_DENIED),
            ]:
                try:
                    journal.Append(request, timeout=5)
                    raise AssertionError(f"append should have failed: {request}")
                except grpc.RpcError as e:
                    assert e.code() == code, (e.code(), e.details())
            print("PASS: duplicate appends stored once; participants cannot write as the coordinator or each other")
        except BaseException:
            for output in logs:
                output.flush()
            for log_path in sorted(scratch.glob("*.log")):
                print(f"\n--- {log_path.name} ---\n{log_path.read_text(encoding='utf-8')}", file=sys.stderr)
            raise
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
            journal_channel.close()
            coordinator_channel.close()
            for output in logs:
                output.close()


if __name__ == "__main__":
    main()
