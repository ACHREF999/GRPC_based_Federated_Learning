"""Start a federated linear regression job and print the result.

    python manager.py --addr HOST:50052 --tag insurance [--rounds 30 --epochs 10 --lr 0.1]

Every idle participant registered with that tag takes part.
"""
import argparse
import sys
import time

import grpc

import linreg_pb2 as pb
import linreg_pb2_grpc as pbg

p = argparse.ArgumentParser()
p.add_argument("--addr", default="localhost:50052")
p.add_argument("--tag", required=True)
p.add_argument("--rounds", type=int, default=30)
p.add_argument("--epochs", type=int, default=10, help="local epochs per round")
p.add_argument("--lr", type=float, default=0.1)
args = p.parse_args()

stub = pbg.LinRegStub(grpc.insecure_channel(args.addr))
try:
    job = stub.StartJob(pb.JobRequest(tag=args.tag, rounds=args.rounds, epochs=args.epochs, lr=args.lr),
                        timeout=10)
    print(f"job {job.job_id} started with {', '.join(job.participants)}")
    shown = 0
    while job.state == "RUNNING":
        time.sleep(1)
        job = stub.GetJob(pb.JobId(job_id=job.job_id), timeout=10)
        for i in range(shown, len(job.losses)):
            print(f"round {i + 1}/{job.rounds}  loss {job.losses[i]:.6f}")
        shown = len(job.losses)
except grpc.RpcError as e:
    sys.exit(f"error: {e.details()}")

print(f"\n{job.state} {job.message}")
for name, w in zip(job.feature_names, job.weights):
    print(f"  {name:>10}  {w:+.4f}")
print(f"  {'bias':>10}  {job.bias:+.4f}")
