import logging
import math
import os
import threading
import time
import uuid
from concurrent import futures

import grpc

import linreg_pb2 as pb
import linreg_pb2_grpc as pbg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger()

PORT = 50052
SECRET = os.environ.get("JOIN_SECRET", "OKOK")
TIMEOUT = 60   


class Job:
    def __init__(self, members, feature_names, rounds, epochs, lr):
        self.id = uuid.uuid4().hex[:8]
        self.members = members
        self.feature_names = feature_names
        self.rounds, self.epochs, self.lr = rounds, epochs, lr
        self.weights = [0.0] * len(feature_names)
        self.bias = 0.0
        self.round = 1
        self.updates = {}              
        self.losses = []
        self.state, self.message = "RUNNING", ""


class Coordinator(pbg.LinRegServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.participants = {}         # id -> dict(tag, features, samples, seen, job)
        self.jobs = {}                 # id -> Job

    # --- helpers, called with self.lock held ---
    def _end(self, job, state, message=""):
        job.state, job.message = state, message
        for m in job.members:
            self.participants[m]["job"] = None
        log.info("job %s %s %s", job.id, state, message)

    def _drop(self, job, p_id, reason):
        job.members.remove(p_id)
        job.updates.pop(p_id, None)
        self.participants[p_id]["job"] = None
        log.info("job %s: dropped %s (%s)", job.id, p_id, reason)
        if not job.members:
            self._end(job, "FAILED", "all participants left")
        else:
            self._finish_round_if_done(job)

    def _finish_round_if_done(self, job):
        if job.state != "RUNNING" or any(m not in job.updates for m in job.members):
            return
        sizes = {m: self.participants[m]["samples"] for m in job.members}
        total = sum(sizes.values())

        def avg(value):
            return sum(value(job.updates[m]) * sizes[m] for m in job.members) / total

        job.weights = [avg(lambda u: u.weights[i]) for i in range(len(job.weights))]
        job.bias = avg(lambda u: u.bias)
        job.losses.append(avg(lambda u: u.loss))
        log.info("job %s round %d/%d loss %.6f", job.id, job.round, job.rounds, job.losses[-1])
        job.updates = {}
        job.round += 1
        if not math.isfinite(job.losses[-1]):
            self._end(job, "FAILED", "loss became NaN/inf: use a smaller lr")
        elif job.round > job.rounds:
            self._end(job, "FINISHED")

    def _status(self, job):
        return pb.JobStatus(job_id=job.id, state=job.state, message=job.message, rounds=job.rounds,
                            participants=job.members, feature_names=job.feature_names,
                            weights=job.weights, bias=job.bias, losses=job.losses)

    # --- participants ---
    def Register(self, req, context):
        if req.secret != SECRET:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "wrong secret")
        with self.lock:
            old = self.participants.get(req.participant_id)
            self.participants[req.participant_id] = dict(
                tag=req.tag, features=list(req.feature_names), samples=req.num_samples,
                seen=time.time(), job=old["job"] if old else None)   # a restarted participant keeps its job
            job = self.jobs.get(old["job"]) if old else None
            if job and job.feature_names != list(req.feature_names):
                self._drop(job, req.participant_id, "came back with different columns")
        log.info("%s registered: tag=%s, %d samples, features=%s",
                 req.participant_id, req.tag, req.num_samples, list(req.feature_names))
        return pb.Empty()

    def GetWork(self, req, context):
        with self.lock:
            p = self.participants.get(req.participant_id)
            if p is None:
                context.abort(grpc.StatusCode.NOT_FOUND, "register first")
            p["seen"] = time.time()
            job = self.jobs.get(p["job"])
            if job is None or job.state != "RUNNING" or req.participant_id in job.updates:
                return pb.Work()
            return pb.Work(job_id=job.id, round=job.round, weights=job.weights, bias=job.bias,
                           lr=job.lr, epochs=job.epochs)

    def SubmitUpdate(self, u, context):
        with self.lock:
            job = self.jobs.get(u.job_id)
            if job and job.state == "RUNNING" and u.round == job.round and u.participant_id in job.members:
                job.updates[u.participant_id] = u
                self._finish_round_if_done(job)
        return pb.Empty()

    # --- manager ---
    def StartJob(self, req, context):
        if req.rounds < 1 or req.epochs < 1 or req.lr <= 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "rounds, epochs and lr must be > 0")
        with self.lock:
            now = time.time()
            ids = [i for i, p in self.participants.items()
                   if p["tag"] == req.tag and p["job"] is None and now - p["seen"] < TIMEOUT]
            if not ids:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, f"no idle participants with tag '{req.tag}'")
            features = self.participants[ids[0]]["features"]
            if any(self.participants[i]["features"] != features for i in ids):
                context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                              f"participants with tag '{req.tag}' have different columns")
            job = Job(ids, features, req.rounds, req.epochs, req.lr)
            self.jobs[job.id] = job
            for i in ids:
                self.participants[i]["job"] = job.id
            log.info("job %s started: tag=%s participants=%s", job.id, req.tag, ids)
            return self._status(job)

    def GetJob(self, req, context):
        with self.lock:
            job = self.jobs.get(req.job_id)
            if job is None:
                context.abort(grpc.StatusCode.NOT_FOUND, "no such job")
            for m in list(job.members):        # drop participants that stopped polling
                if job.state == "RUNNING" and time.time() - self.participants[m]["seen"] > TIMEOUT:
                    self._drop(job, m, "stopped responding")
            return self._status(job)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    pbg.add_LinRegServicer_to_server(Coordinator(), server)
    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    log.info("coordinator listening on port %d", PORT)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
