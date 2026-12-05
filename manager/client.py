#!/usr/bin/env python3
"""Manager program for the training coordinator: one interactive prompt to
create jobs, start them and follow their status.

Run from the project root (where task_pb2.py lives):

    python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. task.proto   # once
    python -m manager.client --addr ec2-xx-xx-xx-xx.compute.amazonaws.com:50051
"""
import argparse
import cmd
import os
import sys
import time

import grpc

try:
    import task_pb2
    import task_pb2_grpc
except ImportError:
    sys.exit("task_pb2 not found. Run from the project root as `python -m manager.client`,\n"
             "after generating it with:\n"
             "  python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. task.proto")

DEFAULT_ADDR = os.environ.get("COORDINATOR_ADDR")
CALL_TIMEOUT = 15          # seconds per RPC
CONNECT_TIMEOUT = 10       # seconds to reach the coordinator

TASK_TYPES = {"lora": task_pb2.LoRA_FINETUNNING, "full": task_pb2.FULL_FINETUNNING}
DEVICES = {"cuda": task_pb2.CUDA, "cpu": task_pb2.CPU}
TERMINAL_JOB = (task_pb2.J_FINISHED, task_pb2.J_ERRORED)


# --------------------------------------------------------------------------- #
# gRPC helpers
# --------------------------------------------------------------------------- #

class CliError(Exception):
    pass


def connect(addr, use_tls):
    """Open the channel and prove the coordinator answers, with a readable error if not."""
    # grpc.enable_http_proxy=0: ignore HTTP(S)_PROXY env vars, which silently break
    # raw gRPC connections on many Windows / corporate / VPN setups.
    options = [("grpc.enable_http_proxy", 0)]
    channel = grpc.secure_channel(addr, grpc.ssl_channel_credentials(), options=options) if use_tls \
        else grpc.insecure_channel(addr, options=options)
    stub = task_pb2_grpc.TasksServiceStub(channel)
    try:
        # a real RPC for a job that doesn't exist: NOT_FOUND means "server is alive"
        stub.GetJob(task_pb2.Job(job_id="__healthcheck__"), timeout=CONNECT_TIMEOUT)
    except grpc.RpcError as e:
        code = e.code().name
        if code == "NOT_FOUND":
            return stub
        if code == "DEADLINE_EXCEEDED":
            raise CliError(f"no answer from {addr} within {CONNECT_TIMEOUT}s "
                           "(packets are being dropped: firewall / security group / proxy / VPN)")
        if code == "UNAVAILABLE":
            raise CliError(f"cannot reach coordinator at {addr}: {e.details()}")
        raise CliError(f"{code}: {e.details()}")      # e.g. UNIMPLEMENTED = proto/server mismatch
    return stub


def call(rpc, request):
    """Run one RPC and turn gRPC errors into readable messages."""
    try:
        return rpc(request, timeout=CALL_TIMEOUT)
    except grpc.RpcError as e:
        raise CliError(f"{e.code().name}: {e.details()}")


# --------------------------------------------------------------------------- #
# display
# --------------------------------------------------------------------------- #

def print_job(job):
    print(f"job_id     : {job.job_id}")
    print(f"tag        : {job.tag}")
    print(f"manager    : {job.manager_id}")
    print(f"type       : {task_pb2.TASKS.Name(job.job_type)}")
    print(f"status     : {task_pb2.JobStatus.Name(job.job_status)}")
    if job.HasField("training_config"):
        tc = job.training_config
        print(f"training   : model={task_pb2.BASE_MODEL.Name(tc.base_model)} "
              f"batch_size={tc.batch_size} epochs={tc.num_epochs} lr={tc.lr:g}"
              + (f" device={task_pb2.DEVICE.Name(tc.device)}" if tc.HasField("device") else ""))
    if job.HasField("lora_config"):
        lc = job.lora_config
        print(f"lora       : r={lc.lora_r} alpha={lc.lora_alpha:g} bias={lc.lora_bias} "
              f"dropout={lc.lora_dropout:g} targets={','.join(lc.target_modules)}")
    if job.tasks:
        print(f"tasks      : {len(job.tasks)}")
        width = max(len(t.user_id) for t in job.tasks)
        for t in job.tasks:
            print(f"  {t.task_id}  {t.user_id:<{width}}  {task_pb2.TaskStatus.Name(t.status)}")
    else:
        print("tasks      : none yet (job not started)")


def summary_line(job):
    done = sum(t.status == task_pb2.T_FINISHED for t in job.tasks)
    failed = sum(t.status == task_pb2.T_ERRORED for t in job.tasks)
    active = sum(t.status == task_pb2.T_ACTIVE for t in job.tasks)
    return (f"{task_pb2.JobStatus.Name(job.job_status)} | "
            f"tasks={len(job.tasks)} active={active} finished={done} errored={failed}")


def watch(stub, job_id, interval=3.0):
    """Poll until the job ends. Ctrl-C stops watching, the job keeps running."""
    last = None
    try:
        while True:
            job = call(stub.GetJob, task_pb2.Job(job_id=job_id))
            if job.job_status == task_pb2.J_PENDING:
                print(f"job {job_id} is not started yet: run `start` first")
                return
            line = summary_line(job)
            if line != last:                              # only print on change
                print(f"[{time.strftime('%H:%M:%S')}] {line}")
                last = line
            if job.job_status in TERMINAL_JOB:
                print()
                print_job(job)
                return
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nstopped watching (the job keeps running)")


# --------------------------------------------------------------------------- #
# prompting
# --------------------------------------------------------------------------- #

def ask(label, default=None, cast=str, choices=None, low=0.0, high=None, allow_low=False):
    """Prompt until we get a valid answer. Blank -> default.
    Numbers must be > low (>= low if allow_low) and <= high."""
    while True:
        suffix = f" [{default}]" if default not in (None, "") else ""
        raw = input(f"  {label}{suffix}: ").strip()
        if not raw:
            if default is None:
                print("    required")
                continue
            return default
        if choices and raw not in choices:
            print(f"    pick one of: {', '.join(c for c in choices if c)}")
            continue
        try:
            value = cast(raw)
        except ValueError:
            print(f"    invalid {cast.__name__}")
            continue
        if cast in (int, float):
            too_low = value < low if allow_low else value <= low
            if value != value or too_low or (high is not None and value > high):   # value != value: NaN
                rng = f"{'>=' if allow_low else '>'} {low:g}" + (f" and <= {high:g}" if high is not None else "")
                print(f"    must be {rng}")
                continue
        return value


def yes(label):
    return input(f"  {label} [y/N]: ").strip().lower() in ("y", "yes")


# --------------------------------------------------------------------------- #
# the shell
# --------------------------------------------------------------------------- #

class ManagerShell(cmd.Cmd):
    intro = ("\nManager shell. Commands: check, create, start, status, watch, jobs, help, quit\n"
             "Job-id arguments default to the last job you created.\n")
    prompt = "manager> "

    def __init__(self, stub):
        super().__init__()
        self.stub = stub
        self.jobs = []      # job ids created in this session
        self.last = None

    def _job_id(self, arg):
        job_id = arg.strip() or self.last
        if not job_id:
            raise CliError("no job id given and none created yet")
        return job_id

    def onecmd(self, line):
        try:
            return super().onecmd(line)
        except CliError as e:
            print(f"error: {e}")
        except KeyboardInterrupt:
            print("\n(cancelled)")
        return False

    def emptyline(self):
        pass

    def do_check(self, arg):
        """check: verify the coordinator answers RPCs."""
        try:
            self.stub.GetJob(task_pb2.Job(job_id="__healthcheck__"), timeout=CALL_TIMEOUT)
        except grpc.RpcError as e:
            if e.code().name == "NOT_FOUND":     # server is alive, it just doesn't know that job
                print("coordinator is up and answering RPCs")
                return
            raise CliError(f"{e.code().name}: {e.details()}")
        print("coordinator is up")

    def do_create(self, arg):
        """create: create a job (asks for the settings, blank keeps the default)."""
        tag = ask("dataset tag (participants need this tag)")
        manager_id = ask("manager id", "manager")
        kind = ask("type (lora/full)", "lora", choices=TASK_TYPES)
        epochs = ask("epochs", 6, int)
        batch = ask("batch size", 2, int)
        lr = ask("learning rate", 1e-4, float, high=1.0)
        device = ask("device (cuda/cpu, blank = participant decides)", "", choices=["", *DEVICES])

        training = task_pb2.TrainingConfig(batch_size=batch, num_epochs=epochs, lr=lr,
                                           base_model=task_pb2.BKSDM_TINY)
        if device:
            training.device = DEVICES[device]
        job = task_pb2.Job(job_type=TASK_TYPES[kind], tag=tag, manager_id=manager_id,
                           training_config=training)

        if kind == "lora":
            r, alpha, dropout = 16, 16.0, 0.1
            targets = "to_k,to_q,to_v,to_out.0"
            bias = "lora_only"
            if yes("customize LoRA settings?"):
                r = ask("lora r", r, int)
                alpha = ask("lora alpha", alpha, float)
                bias = ask("lora bias", bias, choices=["none", "all", "lora_only"])
                dropout = ask("lora dropout", dropout, float, high=1.0, allow_low=True)
                targets = ask("target modules (comma separated)", targets)
            job.lora_config.CopyFrom(task_pb2.LoRAConfig(
                lora_r=r, lora_alpha=alpha, lora_bias=bias, lora_dropout=dropout,
                target_modules=[m.strip() for m in targets.split(",") if m.strip()]))

        created = call(self.stub.CreateJob, job)
        if not created.job_id:
            raise CliError("coordinator returned no job id: it is probably running an old "
                           "task.proto (CreateJob -> Empty). Redeploy it and regenerate its stubs.")
        self.jobs.append(created.job_id)
        self.last = created.job_id
        print(f"\ncreated job {created.job_id}")
        if yes("start it now?"):
            self.do_start(created.job_id)

    def do_start(self, arg):
        """start [job_id]: assign the job's tasks to idle participants."""
        job_id = self._job_id(arg)
        job = call(self.stub.StartJob, task_pb2.Job(job_id=job_id))
        self.last = job_id
        print(f"started job {job.job_id} on {len(job.tasks)} participant(s)")
        print_job(job)

    def do_status(self, arg):
        """status [job_id]: show the job and its tasks."""
        print_job(call(self.stub.GetJob, task_pb2.Job(job_id=self._job_id(arg))))

    def do_watch(self, arg):
        """watch [job_id]: follow the job until it finishes (Ctrl-C to stop watching)."""
        watch(self.stub, self._job_id(arg))

    def do_jobs(self, arg):
        """jobs: list the jobs created in this session."""
        if not self.jobs:
            print("none yet")
        for j in self.jobs:
            print(f"{j}{'  (last)' if j == self.last else ''}")

    def do_quit(self, arg):
        """quit: leave the shell."""
        return True

    do_exit = do_quit

    def do_EOF(self, arg):
        print()
        return True


def main(argv=None):
    p = argparse.ArgumentParser(description="Interactive manager shell")
    p.add_argument("--addr", default=DEFAULT_ADDR, help="coordinator host:port (or set $COORDINATOR_ADDR)")
    p.add_argument("--tls", action="store_true", help="use TLS")
    args = p.parse_args(argv)

    try:
        addr = args.addr or input("coordinator address (host:port): ").strip()
    except (KeyboardInterrupt, EOFError):
        print()
        return 1
    if not addr:
        print("error: no coordinator address given")
        return 1
    try:
        stub = connect(addr, args.tls)
    except CliError as e:
        print(f"error: {e}")
        return 1
    print(f"connected to {addr}")

    shell = ManagerShell(stub)
    while True:
        try:
            shell.cmdloop()
            break
        except KeyboardInterrupt:
            print()          # Ctrl-C at the prompt: new prompt, `quit` to leave
            shell.intro = None   # don't reprint the banner
    return 0


if __name__ == "__main__":
    sys.exit(main())