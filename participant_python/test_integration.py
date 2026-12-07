"""Run Python participants (and a Node participant, if Node.js is set up) against the real coordinator.

    python participant_python/test_integration.py

Needs the coordinator's requirements plus pandas. Prepared data is written to a
temporary directory, so nothing in the repository is changed.
"""
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent import futures

import grpc

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.dont_write_bytecode = True

import coordinator                      # noqa: E402
import linreg_pb2 as pb                 # noqa: E402
import linreg_pb2_grpc as pbg           # noqa: E402


class PythonParticipantTests(unittest.TestCase):
    def setUp(self):
        self.scratch = Path(tempfile.mkdtemp(prefix="simple-fl-python-"))
        self.addCleanup(shutil.rmtree, self.scratch, ignore_errors=True)
        self.processes, self.logs = [], []
        self.server, self.service, self.port = self.start_server()
        self.channel = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(self.channel).result(timeout=5)
        self.stub = pbg.LinRegStub(self.channel)

    def tearDown(self):
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
        for process in self.processes:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        for _, handle in self.logs:
            handle.close()
        self.channel.close()
        self.server.stop(0).wait()

    def start_server(self, port=0):
        service = coordinator.Coordinator()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
        pbg.add_LinRegServicer_to_server(service, server)
        port = server.add_insecure_port(f"127.0.0.1:{port}")
        server.start()
        return server, service, port

    def dump_logs(self):
        for path, handle in self.logs:
            handle.flush()
            print(f"\n--- {path.name}\n{path.read_text(encoding='utf-8')}", file=sys.stderr)

    def launch(self, participant_id, dataset, target, tag, node=False, secret=None, wait=False):
        if node:
            command = [shutil.which("node"), str(ROOT / "participant_node" / "participant.js")]
        else:
            command = [sys.executable, "-u", str(HERE / "participant.py")]
        command += ["--server", f"127.0.0.1:{self.port}", "--id", participant_id, "--data", str(dataset),
                    "--target", target, "--tag", tag, "--poll-ms", "50"]
        env = {**os.environ, "JOIN_SECRET": secret or coordinator.SECRET}
        if wait:
            return subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
        path = self.scratch / f"{participant_id}.log"
        handle = path.open("w", encoding="utf-8")
        self.logs.append((path, handle))
        self.processes.append(subprocess.Popen(command, env=env, stdout=handle, stderr=subprocess.STDOUT))

    def wait_registered(self, ids, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for process in self.processes:
                if process.poll() is not None:
                    self.dump_logs()
                    self.fail(f"participant exited early with {process.returncode}")
            with self.service.lock:
                if all(i in self.service.participants for i in ids):
                    return
            time.sleep(0.05)
        self.dump_logs()
        self.fail(f"timed out waiting for {ids} to register")

    def run_job(self, tag, rounds, epochs, lr):
        status = self.stub.StartJob(pb.JobRequest(tag=tag, rounds=rounds, epochs=epochs, lr=lr), timeout=5)
        deadline = time.monotonic() + 60
        while status.state == "RUNNING" and time.monotonic() < deadline:
            time.sleep(0.05)
            status = self.stub.GetJob(pb.JobId(job_id=status.job_id), timeout=5)
        if status.state != "FINISHED":
            self.dump_logs()
        self.assertEqual(status.state, "FINISHED", status.message)
        self.assertEqual(len(status.losses), rounds)
        self.assertTrue(all(math.isfinite(v) for v in [*status.weights, status.bias, *status.losses]))
        return status

    def exact_data(self):
        one, two = self.scratch / "one.csv", self.scratch / "two.csv"
        one.write_text("x,y\n1,3\n", encoding="utf-8")
        two.write_text("x,y\n2,5\n3,7\n", encoding="utf-8")
        return one, two

    def test_exact_weighted_aggregation_repeat_jobs_and_restart(self):
        one, two = self.exact_data()
        self.launch("py-one", one, "y", "exact")
        self.launch("py-two", two, "y", "exact")
        self.wait_registered(["py-one", "py-two"])
        exact = self.run_job("exact", rounds=1, epochs=1, lr=0.1)
        self.assertEqual(set(exact.participants), {"py-one", "py-two"})
        # Local models (w=.6, b=.6) and (w=3.1, b=1.2), weighted by 1 and 2 samples.
        self.assertAlmostEqual(exact.weights[0], 34 / 15, places=10)
        self.assertAlmostEqual(exact.bias, 1, places=10)
        self.assertAlmostEqual(exact.losses[0], 85 / 12, places=10)

        longer = self.run_job("exact", rounds=20, epochs=5, lr=0.01)
        self.assertLess(longer.losses[-1], longer.losses[0] * 0.1)

        # A fresh coordinator on the same port: running participants re-register by themselves.
        self.channel.close()
        self.server.stop(0).wait()
        self.server, self.service, self.port = self.start_server(self.port)
        self.channel = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        self.stub = pbg.LinRegStub(self.channel)
        self.wait_registered(["py-one", "py-two"])
        recovered = self.run_job("exact", rounds=1, epochs=1, lr=0.1)
        self.assertAlmostEqual(recovered.weights[0], 34 / 15, places=10)

    def test_wrong_secret_fails_clearly(self):
        one, _ = self.exact_data()
        result = self.launch("bad", one, "y", "nope", secret=coordinator.SECRET + "-wrong", wait=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("wrong secret", result.stderr)

    def test_insurance_python_north_with_node_or_python_south(self):
        data = self.scratch / "data"
        data.mkdir()
        for name in ("prepare_data.py", "insurance.csv"):
            shutil.copyfile(ROOT / "data" / name, data / name)
        subprocess.run([sys.executable, str(data / "prepare_data.py")], check=True, timeout=60,
                       capture_output=True)
        use_node = shutil.which("node") and (ROOT / "participant_node" / "node_modules").is_dir()
        self.launch("python-north", data / "hospital_north.csv", "charges_k", "insurance")
        self.launch("south", data / "hospital_south.csv", "charges_k", "insurance", node=bool(use_node))
        self.wait_registered(["python-north", "south"])
        status = self.run_job("insurance", rounds=20, epochs=5, lr=0.01)
        self.assertEqual(set(status.participants), {"python-north", "south"})
        self.assertLess(status.losses[-1], status.losses[0] * 0.5)
        print(f"\ninsurance ({'Python + Node' if use_node else 'Python only'}): "
              f"loss {status.losses[0]:.4f} -> {status.losses[-1]:.4f}", file=sys.stderr)


if __name__ == "__main__":
    unittest.main()
