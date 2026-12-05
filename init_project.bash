#!/bin/bash
# One-time setup: venv, dependencies, generated gRPC stubs.
set -e
ENV_PATH="venv"

echo "Creating Virtual Env ..."
python3 -m venv "$ENV_PATH"

echo "Activating Virtual Env ..."
source "$ENV_PATH/bin/activate"

echo "Installing Dependencies ..."
pip install -r requirements.txt

echo "Generating gRPC stubs ..."
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. task.proto
