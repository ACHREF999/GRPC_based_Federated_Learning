import functools
import logging
import math
import os
import threading
import time
import uuid
from concurrent import futures

import grpc

import journal_pb2 as jpb
import journal_pb2_grpc as jpbg
import linreg_pb2 as pb
import linreg_pb2_grpc as pbg

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger()

PORT = int(os.environ.get("COORDINATOR_PORT", 50052))
SECRET = os.environ.get("JOIN_SECRET", "OKOK")
JOURNAL_ADDR = os.environ.get("JOURNAL_ADDR", "")          # e.g. localhost:50053; empty = no journal
JOURNAL_SECRET = os.environ.get("JOURNAL_SECRET", "journal-dev")
TIMEOUT = 60


class JournalUnavailable(Exception):
    pass


class JournalClient:
    """The coordinator's connection to the journal. Append retries with the same
    idempotency key, so an event whose reply was lost is still stored only once."""

    def __init__(self, address, secret):
        self.channel = grpc.insecure_channel(address)
        self.stub = jpbg.JournalStub(self.channel)
        self.secret = secret

    def append(self, event):
        request = jpb.AppendRequest(source="coordinator", secret=self.secret,
                                    idempotency_key=uuid.uuid4().hex, event=event)
        for attempt in range(3):
            try:
                return self.stub.Append(request, timeout=5).seq
            except grpc.RpcError as e:
                if e.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED) or attempt == 2:
                    raise JournalUnavailable(e.details() or e.code().name) from e
                time.sleep(0.2 * (attempt + 1))

    def read(self, from_seq):
        try:
            yield from self.stub.Read(jpb.ReadRequest(secret=self.secret, from_seq=from_seq,
                                                      source="coordinator"), timeout=60)
        except grpc.RpcError as e:
            raise JournalUnavailable(e.details() or e.code().name) from e


class Job:
    def __init__(self, job_id, members, feature_names, rounds, epochs, lr):
        self.id = job_id
        self.members = members
        self.feature_names = feature_names
        self.rounds, self.epochs, self.lr = rounds, epochs, lr
        self.weights = [0.0] * len(feature_names)
        self.bias = 0.0
        self.round = 1
        self.updates = {}
        self.losses = []
        self.state, self.message = "RUNNING", ""


def journaled(method):
    """Run an RPC under the lock. If a journal write fails, answer UNAVAILABLE
    (participants retry) and re-read the journal before the next RPC, in case
    the write was stored even though its reply was lost."""

    @functools.wraps(method)
    def wrapper(self, req, context):
        with self.lock:
            try:
                if self.out_of_sync:
                    self._catch_up()
                    self.out_of_sync = False
                return method(self, req, context)
            except JournalUnavailable as e:
                self.out_of_sync = True
                log.warning("journal unavailable: %s", e)
                context.abort(grpc.StatusCode.UNAVAILABLE, f"journal unavailable: {e}")

    return wrapper


class Coordinator(pbg.LinRegServicer):
    """All state changes go through _record: write the event to the journal
    first, then apply it. A restarted coordinator applies the same events in
    the same order, so it ends up with the same state."""

    def __init__(self, journal=None):
        self.lock = threading.Lock()
        self.participants = {}         # id -> dict(tag, features, samples, seen, job)
        self.jobs = {}                 # id -> Job
        self.journal = journal
        self.last_seq = 0
        self.out_of_sync = False
        if journal:
            with self.lock:
                self._catch_up()
                running = [j for j in self.jobs.values() if j.state == "RUNNING"]
                log.info("recovered from journal up to #%d: %d participants, %d jobs (%d running)",
                         self.last_seq, len(self.participants), len(self.jobs), len(running))
                for job in running:     # in case the crash came between the last update and the average
                    self._advance(job)

    # --- event log, called with self.lock held ---
    def _catch_up(self):
        for entry in self.journal.read(self.last_seq + 1):
            self._apply(entry.event)
            self.last_seq = entry.seq

    def _record(self, event):
        if self.journal:
            self.last_seq = self.journal.append(event)
        self._apply(event)

    def _apply(self, e):
        kind = e.WhichOneof("kind")
        job = self.jobs.get(e.job_id)
        if kind == "registered":
            old = self.participants.get(e.participant_id)
            self.participants[e.participant_id] = dict(
                tag=e.registered.tag, features=list(e.registered.feature_names),
                samples=e.registered.num_samples, seen=time.time(),
                job=old["job"] if old else None)    # a restarted participant keeps its job
        elif kind == "job_started":
            s = e.job_started
            self.jobs[e.job_id] = Job(e.job_id, list(s.members), list(s.feature_names),
                                      s.rounds, s.epochs, s.lr)
            for m in s.members:
                self.participants[m]["job"] = e.job_id
        elif kind == "update_accepted":
            job.updates[e.participant_id] = e.update_accepted
        elif kind == "round_completed":
            c = e.round_completed
            job.weights, job.bias = list(c.weights), c.bias
            job.losses.append(c.loss)
            job.updates = {}
            job.round += 1
        elif kind == "dropped":
            job.members.remove(e.participant_id)
            job.updates.pop(e.participant_id, None)
            self.participants[e.participant_id]["job"] = None
        elif kind == "job_ended":
            job.state, job.message = e.job_ended.state, e.job_ended.message
            for m in job.members:
                self.participants[m]["job"] = None

    # --- decisions, called with self.lock held ---
    def _end(self, job, state, message=""):
        self._record(jpb.Event(job_id=job.id, job_ended=jpb.JobEnded(state=state, message=message)))
        log.info("job %s %s %s", job.id, state, message)

    def _drop(self, job, p_id, reason):
        self._record(jpb.Event(job_id=job.id, participant_id=p_id, dropped=jpb.Dropped(reason=reason)))
        log.info("job %s: dropped %s (%s)", job.id, p_id, reason)
        self._advance(job)

    def _advance(self, job):
        """Take every step the job's state calls for: average a complete round,
        end the job. Safe to call at any time, so after a failed journal write
        the next call continues where the last one stopped."""
        if job.state != "RUNNING":
            return
        if not job.members:
            self._end(job, "FAILED", "all participants left")
            return
        if all(m in job.updates for m in job.members):
            sizes = {m: self.participants[m]["samples"] for m in job.members}
            total = sum(sizes.values())

            def avg(value):
                return sum(value(job.updates[m]) * sizes[m] for m in job.members) / total

            self._record(jpb.Event(job_id=job.id, round_completed=jpb.RoundCompleted(
                round=job.round, weights=[avg(lambda u: u.weights[i]) for i in range(len(job.weights))],
                bias=avg(lambda u: u.bias), loss=avg(lambda u: u.loss))))
            log.info("job %s round %d/%d loss %.6f", job.id, job.round - 1, job.rounds, job.losses[-1])
        if job.losses and not math.isfinite(job.losses[-1]):
            self._end(job, "FAILED", "loss became NaN/inf: use a smaller lr")
        elif job.round > job.rounds:
            self._end(job, "FINISHED")

    def _status(self, job):
        return pb.JobStatus(job_id=job.id, state=job.state, message=job.message, rounds=job.rounds,
                            participants=job.members, feature_names=job.feature_names,
                            weights=job.weights, bias=job.bias, losses=job.losses)

    # --- participants ---
    @journaled
    def Register(self, req, context):
        if req.secret != SECRET:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "wrong secret")
        old = self.participants.get(req.participant_id)
        job = self.jobs.get(old["job"]) if old else None
        self._record(jpb.Event(participant_id=req.participant_id, registered=jpb.Registered(
            tag=req.tag, feature_names=req.feature_names, num_samples=req.num_samples)))
        log.info("%s registered: tag=%s, %d samples, features=%s",
                 req.participant_id, req.tag, req.num_samples, list(req.feature_names))
        if job and job.feature_names != list(req.feature_names):
            self._drop(job, req.participant_id, "came back with different columns")
        return pb.Empty()

    @journaled
    def GetWork(self, req, context):
        p = self.participants.get(req.participant_id)
        if p is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "register first")
        p["seen"] = time.time()                  # heartbeats are not journaled
        job = self.jobs.get(p["job"])
        if job is None:
            return pb.Work()
        self._advance(job)                       # continues after a failed journal write
        if job.state != "RUNNING" or req.participant_id in job.updates:
            return pb.Work()
        return pb.Work(job_id=job.id, round=job.round, weights=job.weights, bias=job.bias,
                       lr=job.lr, epochs=job.epochs)

    @journaled
    def SubmitUpdate(self, u, context):
        job = self.jobs.get(u.job_id)
        if (job and job.state == "RUNNING" and u.round == job.round
                and u.participant_id in job.members and u.participant_id not in job.updates):
            self._record(jpb.Event(job_id=job.id, participant_id=u.participant_id,
                                   update_accepted=jpb.UpdateAccepted(
                                       round=u.round, weights=u.weights, bias=u.bias, loss=u.loss)))
            self._advance(job)
        return pb.Empty()

    # --- manager ---
    @journaled
    def StartJob(self, req, context):
        if req.rounds < 1 or req.epochs < 1 or req.lr <= 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "rounds, epochs and lr must be > 0")
        now = time.time()
        ids = [i for i, p in self.participants.items()
               if p["tag"] == req.tag and p["job"] is None and now - p["seen"] < TIMEOUT]
        if not ids:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, f"no idle participants with tag '{req.tag}'")
        features = self.participants[ids[0]]["features"]
        if any(self.participants[i]["features"] != features for i in ids):
            context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                          f"participants with tag '{req.tag}' have different columns")
        job_id = uuid.uuid4().hex[:8]
        self._record(jpb.Event(job_id=job_id, job_started=jpb.JobStarted(
            tag=req.tag, members=ids, feature_names=features,
            rounds=req.rounds, epochs=req.epochs, lr=req.lr)))
        log.info("job %s started: tag=%s participants=%s", job_id, req.tag, ids)
        return self._status(self.jobs[job_id])

    @journaled
    def GetJob(self, req, context):
        job = self.jobs.get(req.job_id)
        if job is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "no such job")
        for m in list(job.members):        # drop participants that stopped polling
            if job.state == "RUNNING" and time.time() - self.participants[m]["seen"] > TIMEOUT:
                self._drop(job, m, "stopped responding")
        self._advance(job)
        return self._status(job)


def serve():
    journal = None
    if JOURNAL_ADDR:
        journal = JournalClient(JOURNAL_ADDR, JOURNAL_SECRET)
    else:
        log.warning("JOURNAL_ADDR is not set: state is kept in memory only and is lost on restart")
    while True:
        try:
            coordinator = Coordinator(journal)
            break
        except JournalUnavailable as e:
            log.warning("cannot read the journal at %s (%s); retrying in 2 s", JOURNAL_ADDR, e)
            time.sleep(2)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    pbg.add_LinRegServicer_to_server(coordinator, server)
    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    log.info("coordinator listening on port %d", PORT)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
