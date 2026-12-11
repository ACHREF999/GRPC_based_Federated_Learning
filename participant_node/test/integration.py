"""Exercise the Node participant against the existing Python coordinator.

Generate Python stubs and prepared data in a temporary directory, so the shared
coordinator, data and generated files in the repository are never rewritten.
"""

import importlib
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent import futures

import grpc
from grpc_tools import protoc


COMPONENT = Path(__file__).resolve().parents[1]
ROOT = COMPONENT.parent
sys.dont_write_bytecode = True


def wait_until(predicate, description, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {description}")


def main():
    node = shutil.which("node")
    if node is None:
        raise RuntimeError("Node.js is required")
    processes = []
    logs = []
    server = None
    channel = None

    with tempfile.TemporaryDirectory(prefix="simple-fl-node-integration-") as temporary:
        scratch = Path(temporary)
        result = protoc.main([
            "grpc_tools.protoc", f"-I{ROOT}", f"--python_out={scratch}",
            f"--grpc_python_out={scratch}", str(ROOT / "linreg.proto"), str(ROOT / "journal.proto"),
        ])
        if result != 0:
            raise RuntimeError("Could not generate temporary Python stubs")
        sys.path.insert(0, str(ROOT))
        sys.path.insert(0, str(scratch))
        pb = importlib.import_module("linreg_pb2")
        pbg = importlib.import_module("linreg_pb2_grpc")
        coordinator = importlib.import_module("coordinator")

        def start_server(port=0):
            service = coordinator.Coordinator()
            running = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
            pbg.add_LinRegServicer_to_server(service, running)
            bound_port = running.add_insecure_port(f"127.0.0.1:{port}")
            if not bound_port:
                raise RuntimeError("Could not bind test coordinator")
            running.start()
            return running, service, bound_port

        def command(participant_id, dataset, target, tag):
            return [
                node, str(COMPONENT / "participant.js"),
                "--server", f"127.0.0.1:{port}", "--id", participant_id,
                "--data", str(dataset), "--target", target, "--tag", tag,
                "--poll-ms", "50",
            ]

        def start_participant(participant_id, dataset, target, tag):
            log_path = scratch / f"{participant_id}.log"
            output = log_path.open("w", encoding="utf-8")
            logs.append((log_path, output))
            process = subprocess.Popen(
                command(participant_id, dataset, target, tag),
                stdout=output, stderr=subprocess.STDOUT,
                env={**os.environ, "JOIN_SECRET": coordinator.SECRET},
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            processes.append(process)

        def registered(ids):
            for process in processes:
                if process.poll() is not None:
                    raise AssertionError(f"Participant exited early: {process.returncode}")
            with service.lock:
                return all(participant_id in service.participants for participant_id in ids)

        def run_job(tag, rounds, epochs, lr):
            status = stub.StartJob(pb.JobRequest(tag=tag, rounds=rounds, epochs=epochs, lr=lr), timeout=5)
            deadline = time.monotonic() + 30
            while status.state == "RUNNING" and time.monotonic() < deadline:
                time.sleep(0.05)
                status = stub.GetJob(pb.JobId(job_id=status.job_id), timeout=5)
            assert status.state == "FINISHED", (status.state, status.message)
            assert len(status.losses) == rounds
            assert all(math.isfinite(value) for value in [*status.weights, status.bias, *status.losses])
            return status

        try:
            server, service, port = start_server()
            channel = grpc.insecure_channel(f"127.0.0.1:{port}")
            grpc.channel_ready_future(channel).result(timeout=5)
            stub = pbg.LinRegStub(channel)

            one = scratch / "one.csv"
            two = scratch / "two.csv"
            one.write_text("x,y\n1,3\n", encoding="utf-8")
            two.write_text("x,y\n2,5\n3,7\n", encoding="utf-8")
            start_participant("node-one", one, "y", "exact")
            start_participant("node-two", two, "y", "exact")
            wait_until(lambda: registered(["node-one", "node-two"]), "both participants to register")

            exact = run_job("exact", rounds=1, epochs=1, lr=0.1)
            assert set(exact.participants) == {"node-one", "node-two"}
            assert list(exact.feature_names) == ["x"]
            # Local models are (w=.6, b=.6) and (w=3.1, b=1.2),
            # weighted by one and two samples respectively.
            assert math.isclose(exact.weights[0], 34 / 15, abs_tol=1e-10)
            assert math.isclose(exact.bias, 1, abs_tol=1e-10)
            assert math.isclose(exact.losses[0], 85 / 12, abs_tol=1e-10)
            print("PASS: exact sample-weighted aggregation of two Node participants", flush=True)

            status = run_job("exact", rounds=20, epochs=5, lr=0.01)
            assert status.losses[-1] < status.losses[0] * 0.1
            print(f"PASS: subsequent 20-round job; loss {status.losses[0]:.6f} -> {status.losses[-1]:.6f}", flush=True)

            # Recreate coordinator state on the same address. Existing workers
            # must recover from NOT_FOUND and register without being restarted.
            server.stop(0).wait()
            server, service, port = start_server(port)
            wait_until(lambda: registered(["node-one", "node-two"]), "re-registration after restart")
            recovered = run_job("exact", rounds=1, epochs=1, lr=0.1)
            assert math.isclose(recovered.weights[0], 34 / 15, abs_tol=1e-10)
            print("PASS: participant recovery after coordinator restart", flush=True)

            denied = subprocess.run(
                command("wrong-secret", one, "y", "rejected"),
                env={**os.environ, "JOIN_SECRET": coordinator.SECRET + "-wrong"},
                capture_output=True, text=True, timeout=10,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            assert denied.returncode == 1, denied.stdout + denied.stderr
            assert "wrong secret" in denied.stderr
            print("PASS: incorrect join secret fails clearly", flush=True)

            data = scratch / "data"
            data.mkdir()
            for filename in ["prepare_data.py", "insurance.csv"]:
                shutil.copyfile(ROOT / "data" / filename, data / filename)
            subprocess.run([sys.executable, str(data / "prepare_data.py")], check=True, timeout=30)
            start_participant("node-north", data / "hospital_north.csv", "charges_k", "insurance")
            start_participant("node-south", data / "hospital_south.csv", "charges_k", "insurance")
            wait_until(lambda: registered(["node-north", "node-south"]), "insurance participants")
            insurance = run_job("insurance", rounds=20, epochs=5, lr=0.01)
            assert set(insurance.participants) == {"node-north", "node-south"}
            assert insurance.losses[-1] < insurance.losses[0] * 0.5
            print(f"PASS: insurance data, 20 rounds; loss {insurance.losses[0]:.6f} -> {insurance.losses[-1]:.6f}", flush=True)
        except BaseException:
            for log_path, output in logs:
                output.flush()
                print(f"\n{log_path.name}:\n{log_path.read_text(encoding='utf-8')}", file=sys.stderr)
            raise
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            if channel is not None:
                channel.close()
            if server is not None:
                server.stop(0).wait()
            for _, output in logs:
                output.close()


if __name__ == "__main__":
    main()
