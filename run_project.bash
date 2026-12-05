#!/bin/bash
# Start the coordinator (run init_project.bash once first).
set -e
source venv/bin/activate
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. task.proto
python -m coordinator.server
