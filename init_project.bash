#!/bin/bash
ENV_PATH = "venv"


echo "Creating Virtual Env .. "
python3 -m venv $ENV_PATH

echo "Activating Virtual Env ... "
source $ENV_PATH/bin/activate

echo "Installing Dependencies ... "
pip install -r requirements.txt
