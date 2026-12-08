### start a venv in the project and activate it then run
#### for coordinator and manager and python participant
`pip install -r requirements`
`python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. linreg.proto`
**coordinator** `python coordinator.py`
**manager** `python manager.py`
**python participant** `python participant_python/participant.py --server COORDINATOR_IP:COORDINATOR_PORT`

#### for node participant
**node participant** `npm install` ; `npm run start`
