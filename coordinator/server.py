import base64
import binascii
import hmac
import json
import logging
import os
import queue
import re
import threading
import time
import uuid
import zipfile
from concurrent import futures

import grpc
import numpy as np
from safetensors.numpy import load as load_safetensors, save_file as save_safetensors

import task_pb2
import task_pb2_grpc

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("coordinator")

JOIN_SECRET = os.environ.get("JOIN_SECRET", "OKOK")  # TODO: real secret management
HEARTBEAT_TIMEOUT = 30        # seconds without a pulse before a participant is dropped
REAPER_INTERVAL = 5           # how often the reaper checks
WEIGHTS_DIR = os.environ.get("WEIGHTS_DIR", "weights")
AGGREGATED_DIR = os.path.join(WEIGHTS_DIR, "aggregated")   # one folder per manager_id-tag
INSECURE_PORT = 50051
MAX_MSG = 256 * 1024 * 1024   # LoRA weights arrive in a single message (gRPC default is 4 MB)


def generate_id() -> str:
    return uuid.uuid4().hex


# --------------------------------------------------------------------------- #
# Aggregation (FedAvg of the LoRA adapters)
# --------------------------------------------------------------------------- #

ADAPTER_WEIGHTS = "adapter_model.safetensors"
ADAPTER_CONFIG = "adapter_config.json"


def aggregate_adapters(zip_paths, out_dir):
    """Average every LoRA tensor element-wise across the participants' adapters
    (equal weights) and write the result as a PEFT adapter folder, loadable with
    PeftModel.from_pretrained(unet, out_dir)."""
    sums, dtypes, config = {}, {}, None
    for path in zip_paths:
        with zipfile.ZipFile(path) as z:
            names = z.namelist()
            if ADAPTER_WEIGHTS not in names or ADAPTER_CONFIG not in names:
                raise ValueError(f"{path}: expected {ADAPTER_WEIGHTS} and {ADAPTER_CONFIG}, got {names}")
            tensors = load_safetensors(z.read(ADAPTER_WEIGHTS))
            config = config or z.read(ADAPTER_CONFIG)
        if not sums:
            sums = {k: v.astype(np.float64) for k, v in tensors.items()}
            dtypes = {k: v.dtype for k, v in tensors.items()}
            continue
        if tensors.keys() != sums.keys():
            raise ValueError(f"{path}: adapter tensors don't match the other participants'")
        for k, v in tensors.items():
            if v.shape != sums[k].shape:
                raise ValueError(f"{path}: shape mismatch for {k}: {v.shape} vs {sums[k].shape}")
            sums[k] += v

    n = len(zip_paths)
    os.makedirs(out_dir, exist_ok=True)
    save_safetensors({k: (v / n).astype(dtypes[k]) for k, v in sums.items()},
                     os.path.join(out_dir, ADAPTER_WEIGHTS))
    with open(os.path.join(out_dir, ADAPTER_CONFIG), "wb") as f:
        f.write(config)


def combo_name(manager_id, tag):
    """Folder name for a manager_id-tag combo, safe on any filesystem."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", f"{manager_id or 'manager'}-{tag}")


# --------------------------------------------------------------------------- #
# Domain models
# --------------------------------------------------------------------------- #

class Participant:
    def __init__(self, id, datasetId, gpu, dataset_tags=None, status=task_pb2.IDLE):
        self.id = id
        self.datasetId = datasetId
        self.gpu = gpu
        self.dataset_tags = list(dataset_tags or [])
        self.status = status
        self.last_pulse = time.time()
        self.current_task_id = None
        # Outbox of CoordinatorMessage; None is the "close this stream" sentinel
        self.queue = queue.Queue()


class Task:
    def __init__(self, id, p_id, job_id, task_type, training_config, lora_config=None,
                 status=task_pb2.T_PENDING):
        self.id = id
        self.p_id = p_id
        self.job_id = job_id
        self.task_type = task_type
        self.training_config = training_config
        self.lora_config = lora_config
        self.status = status
        self.weights_path = None    # the participant's adapter zip, once it FINISHes

    def to_proto(self):
        msg = task_pb2.Task(
            task_id=self.id,
            user_id=self.p_id,
            task_type=self.task_type,
            status=self.status,
        )
        if self.training_config is not None:
            msg.training_config.CopyFrom(self.training_config)
        if self.lora_config is not None:
            msg.lora_config.CopyFrom(self.lora_config)
        return msg


class Job:
    def __init__(self, id, manager_id, job_type, tag, training_config=None,
                 lora_config=None, status=task_pb2.J_PENDING):
        self.id = id
        self.manager_id = manager_id
        self.job_type = job_type
        self.tag = tag
        self.training_config = training_config
        self.lora_config = lora_config
        self.status = status
        self.tasks = []
        self.aggregated = False     # set once the job's adapters have been merged

    def to_proto(self):
        msg = task_pb2.Job(
            job_id=self.id,
            job_type=self.job_type,
            job_status=self.status,
            tag=self.tag,
            manager_id=self.manager_id,
        )
        if self.training_config is not None:
            msg.training_config.CopyFrom(self.training_config)
        if self.lora_config is not None:
            msg.lora_config.CopyFrom(self.lora_config)
        msg.tasks.extend(t.to_proto() for t in self.tasks)
        return msg


# --------------------------------------------------------------------------- #
# Participants
# --------------------------------------------------------------------------- #

class ParticipantsManager:
    def __init__(self):
        self.participants = {}          # id -> Participant
        self.lock = threading.RLock()

    def get_participant(self, p_id):
        with self.lock:
            return self.participants.get(p_id)

    def register(self, participant):
        with self.lock:
            if participant.id in self.participants:
                raise ValueError(f"Participant already exists {participant.id}")
            self.participants[participant.id] = participant

    def unregister(self, p_id):
        with self.lock:
            if self.participants.pop(p_id, None) is None:
                raise ValueError(f"Participant does not exist {p_id}")

    def send_to(self, p_id, message):
        participant = self.get_participant(p_id)
        if participant is None:
            raise ValueError(f"Participant does not exist {p_id}")
        participant.queue.put(message)

    def reserve_idle(self, tag):
        """Atomically pick every IDLE participant that has `tag` and mark it busy,
        so two concurrent StartJob calls can't grab the same participant."""
        reserved = []
        with self.lock:
            for p in self.participants.values():
                if tag in p.dataset_tags and p.status == task_pb2.IDLE:
                    p.status = task_pb2.ACTIVE
                    reserved.append(p.id)
        return reserved

    def release(self, p_id):
        p = self.get_participant(p_id)
        if p is not None:
            with self.lock:
                p.status = task_pb2.IDLE
                p.current_task_id = None

    def assign_task(self, p_id, task):
        """Push the task to the participant. Participant must already be reserved."""
        with self.lock:   # same lock as unregister: either it's still here, or we raise
            p = self.participants.get(p_id)
            if p is None:
                raise ValueError(f"Participant not existing: {p_id}")
            p.current_task_id = task.id
            p.queue.put(task_pb2.CoordinatorMessage(task=task.to_proto()))

    def pulse(self, p_id):
        p = self.get_participant(p_id)
        if p is not None:
            p.last_pulse = time.time()

    def stale_ids(self, timeout):
        now = time.time()
        with self.lock:
            return [p.id for p in self.participants.values() if now - p.last_pulse > timeout]


# --------------------------------------------------------------------------- #
# Jobs / tasks
# --------------------------------------------------------------------------- #

class TrainingManager:
    TERMINAL = (task_pb2.T_FINISHED, task_pb2.T_ERRORED)

    def __init__(self):
        self.jobs = {}                  # id -> Job
        self.lock = threading.RLock()

    def get_job(self, j_id):
        with self.lock:
            return self.jobs.get(j_id)

    def register(self, job):
        with self.lock:
            if job.id in self.jobs:
                raise ValueError(f"Job already exists {job.id}")
            self.jobs[job.id] = job
        # TODO: persist to db
        return job

    def instantiate_job(self, job_id, p_ids):
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                raise ValueError(f"Job does not exist {job_id}")
            job.tasks = [
                Task(generate_id(), p_id, job.id, job.job_type,
                     job.training_config, job.lora_config)
                for p_id in p_ids
            ]
            job.status = task_pb2.J_ACTIVE
        # TODO: sync with db
        return job

    def find_task(self, task_id, p_id):
        """Return (job, task) only if the task belongs to that participant."""
        with self.lock:
            for job in self.jobs.values():
                for t in job.tasks:
                    if t.id == task_id and t.p_id == p_id:
                        return job, t
        return None, None

    def set_task_status(self, task_id, p_id, status):
        """Update the task and its job. Returns the job if it just ended and still
        needs aggregating (only ever once per job), else None."""
        with self.lock:
            job, task = self.find_task(task_id, p_id)
            if task is None:
                return None
            task.status = status
            self._refresh_job_status(job)
            if job.status in (task_pb2.J_FINISHED, task_pb2.J_ERRORED) and not job.aggregated:
                job.aggregated = True
                return job
            return None

    def _refresh_job_status(self, job):
        if not job.tasks or any(t.status not in self.TERMINAL for t in job.tasks):
            return
        if all(t.status == task_pb2.T_FINISHED for t in job.tasks):
            job.status = task_pb2.J_FINISHED
        else:
            job.status = task_pb2.J_ERRORED


# --------------------------------------------------------------------------- #
# gRPC service
# --------------------------------------------------------------------------- #

class TasksService(task_pb2_grpc.TasksServiceServicer):

    def __init__(self):
        self.participantsManager = ParticipantsManager()
        self.trainingManager = TrainingManager()
        threading.Thread(target=self._reaper, daemon=True).start()

    # ---- background: drop participants that stopped sending heartbeats ---- #
    def _reaper(self):
        while True:
            time.sleep(REAPER_INTERVAL)
            for p_id in self.participantsManager.stale_ids(HEARTBEAT_TIMEOUT):
                log.warning("participant %s timed out", p_id)
                p = self.participantsManager.get_participant(p_id)
                if p is not None:
                    p.queue.put(None)   # makes JoinNetwork close + clean up

    # ---- aggregation: once a job ends, merge its adapters per manager_id-tag ---- #
    def _set_task_status(self, task_id, p_id, status):
        """Every task status change goes through here so a job that just ended
        gets aggregated (in the background, so the caller isn't blocked)."""
        job = self.trainingManager.set_task_status(task_id, p_id, status)
        if job is not None:
            threading.Thread(target=self._aggregate_job, args=(job,), daemon=True).start()

    @staticmethod
    def _aggregate_job(job):
        zips = [t.weights_path for t in job.tasks
                if t.status == task_pb2.T_FINISHED and t.weights_path]
        if not zips:
            log.warning("job %s ended with no adapter to aggregate", job.id)
            return
        out_dir = os.path.join(AGGREGATED_DIR, combo_name(job.manager_id, job.tag))
        try:
            aggregate_adapters(zips, out_dir)
        except Exception:
            log.exception("aggregation failed for job %s", job.id)
            return
        with open(os.path.join(out_dir, "aggregation_info.json"), "w", encoding="utf-8") as f:
            json.dump({"job_id": job.id, "manager_id": job.manager_id, "tag": job.tag,
                       "participants": [t.p_id for t in job.tasks if t.weights_path in zips],
                       "num_adapters": len(zips), "of_tasks": len(job.tasks),
                       "aggregated_at": time.strftime("%Y-%m-%dT%H:%M:%S")}, f, indent=2)
        log.info("job %s: averaged %d/%d adapters -> %s", job.id, len(zips), len(job.tasks), out_dir)

    # ---- message handlers (called from the reader thread) ---- #
    def _handle_task_comms(self, participant, comms):
        subject = comms.subject if comms.HasField("subject") else ""
        pm, tm = self.participantsManager, self.trainingManager

        if subject == "ACK":
            tm.set_task_status(comms.task_id, participant.id, task_pb2.T_ACTIVE)
            log.info("task %s ACK from %s", comms.task_id, participant.id)

        elif subject == "FINISH":
            job, task = tm.find_task(comms.task_id, participant.id)
            if task is None:
                log.warning("FINISH for unknown task %s from %s", comms.task_id, participant.id)
                return
            if comms.HasField("content"):
                path = self._save_weights(task.id, comms.content)
                if path.endswith(".zip"):
                    task.weights_path = path    # set before the status, so aggregation sees it
            self._set_task_status(task.id, participant.id, task_pb2.T_FINISHED)
            pm.release(participant.id)
            log.info("task %s finished by %s", task.id, participant.id)

        elif subject == "ERROR":
            reason = comms.content if comms.HasField("content") else ""
            self._set_task_status(comms.task_id, participant.id, task_pb2.T_ERRORED)
            pm.release(participant.id)
            log.error("task %s errored on %s: %s", comms.task_id, participant.id, reason)

        else:
            log.warning("unknown TaskComms subject %r from %s", subject, participant.id)

    @staticmethod
    def _save_weights(task_id, content):
        # Participants send the adapter folder as a zip, base64-encoded (the proto
        # field is a string). For bigger models, send a URI to object storage instead.
        os.makedirs(WEIGHTS_DIR, exist_ok=True)
        try:
            data = base64.b64decode(content, validate=True)
            path = os.path.join(WEIGHTS_DIR, f"{task_id}.zip")
            with open(path, "wb") as f:
                f.write(data)
        except (ValueError, binascii.Error):
            path = os.path.join(WEIGHTS_DIR, f"{task_id}.txt")
            with open(path, "w", encoding="utf-8") as f:
                f.write(content)
        log.info("saved weights for task %s -> %s", task_id, path)
        return path

    def _reader(self, participant, request_iterator):
        try:
            for message in request_iterator:
                self.participantsManager.pulse(participant.id)   # any message proves it's alive
                kind = message.WhichOneof("payload")
                if kind == "task_comms":
                    self._handle_task_comms(participant, message.task_comms)
                elif kind == "heartbeat":
                    participant.queue.put(task_pb2.CoordinatorMessage(
                        heartbeat=task_pb2.Heartbeat(timestamp=int(time.time()), status="OK")))
                elif kind == "join_request":
                    log.warning("duplicate JoinRequest from %s ignored", participant.id)
                else:
                    log.warning("unknown payload from %s", participant.id)
        except grpc.RpcError:
            pass
        except Exception:
            log.exception("reader crashed for %s", participant.id)
        finally:
            participant.queue.put(None)     # signal: unregister + close

    # ---- RPCs ---- #
    def JoinNetwork(self, request_iterator, context):
        # 1) first message must be a valid JoinRequest
        first = next(request_iterator, None)
        if first is None or first.WhichOneof("payload") != "join_request":
            yield task_pb2.CoordinatorMessage(join_response=task_pb2.JoinResponse(
                accepted=False, message="First message must be a JoinRequest"))
            return

        req = first.join_request
        if not hmac.compare_digest(req.join_secret.encode(), JOIN_SECRET.encode()):
            yield task_pb2.CoordinatorMessage(join_response=task_pb2.JoinResponse(
                user_id=req.user_id, accepted=False, message="Invalid join secret"))
            return
        
        if not req.user_id:
            yield task_pb2.CoordinatorMessage(join_response=task_pb2.JoinResponse(
                accepted=False, message="user_id is required"))
            return

        participant = Participant(
            id=req.user_id,
            datasetId=req.dataset_id,
            gpu=req.gpu,
            dataset_tags=list(req.dataset_tags),
        )
        try:
            self.participantsManager.register(participant)
        except ValueError as e:
            yield task_pb2.CoordinatorMessage(join_response=task_pb2.JoinResponse(
                user_id=req.user_id, accepted=False, message=str(e)))
            return

        log.info("participant %s joined (tags=%s)", participant.id, participant.dataset_tags)
        yield task_pb2.CoordinatorMessage(join_response=task_pb2.JoinResponse(
            user_id=participant.id, accepted=True, message="Welcome"))

        # 2) listen in the background, send from this generator
        threading.Thread(target=self._reader, args=(participant, request_iterator),
                         daemon=True).start()

        try:
            while context.is_active():
                try:
                    message = participant.queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                if message is None:
                    break
                yield message
        finally:
            self._on_disconnect(participant)

    def _on_disconnect(self, participant):
        log.info("participant %s leaving", participant.id)
        # Unregister first: after this, assign_task can no longer hand it a task
        # (it raises and StartJob marks the task errored itself).
        try:
            self.participantsManager.unregister(participant.id)
        except ValueError:
            pass
        # If they were mid-task, mark it errored so the job doesn't hang forever
        if participant.current_task_id:
            self._set_task_status(
                participant.current_task_id, participant.id, task_pb2.T_ERRORED)

    def CreateJob(self, request, context):
        if not request.tag:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "tag is required")
        if not request.HasField("training_config"):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "training_config is required")

        job_type = request.job_type if request.HasField("job_type") else task_pb2.TASK_NONE
        if job_type == task_pb2.LoRA_FINETUNNING and not request.HasField("lora_config"):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "lora_config is required for LoRA fine-tuning")

        job = Job(
            id=generate_id(),
            manager_id=request.manager_id,
            job_type=job_type,
            tag=request.tag,
            training_config=request.training_config,
            lora_config=request.lora_config if request.HasField("lora_config") else None,
        )
        self.trainingManager.register(job)
        log.info("job %s created (tag=%s)", job.id, job.tag)
        return job.to_proto()

    def StartJob(self, request, context):
        job = self.trainingManager.get_job(request.job_id)
        if job is None:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Job not found: {request.job_id}")
        if job.status != task_pb2.J_PENDING:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, "Job already started")

        p_ids = self.participantsManager.reserve_idle(job.tag)
        if not p_ids:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION,
                          f"No idle participants for tag '{job.tag}'")

        job = self.trainingManager.instantiate_job(job.id, p_ids)

        for task in job.tasks:
            try:
                self.participantsManager.assign_task(task.p_id, task)
            except ValueError:
                # participant vanished between reserve and send
                self._set_task_status(task.id, task.p_id, task_pb2.T_ERRORED)
                self.participantsManager.release(task.p_id)

        return job.to_proto()

    def GetJob(self, request, context):
        job = self.trainingManager.get_job(request.job_id)
        if job is None:
            context.abort(grpc.StatusCode.NOT_FOUND, f"Job not found: {request.job_id}")
        return job.to_proto()


def serve():
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=20),
        options=[("grpc.max_send_message_length", MAX_MSG),
                 ("grpc.max_receive_message_length", MAX_MSG)],
    )
    task_pb2_grpc.add_TasksServiceServicer_to_server(TasksService(), server)

    if "JOIN_SECRET" not in os.environ:
        log.warning("JOIN_SECRET not set, using the default one: set it before exposing this server")
    server.add_insecure_port(f"[::]:{INSECURE_PORT}")
    print(f"SERVER LISTENING ON PORT {INSECURE_PORT}")
    server.start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()