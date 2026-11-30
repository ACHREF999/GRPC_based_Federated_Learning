python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. task.proto

python -m coordinator.server

