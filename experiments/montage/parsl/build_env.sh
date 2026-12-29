rm -rf env

python -m venv env
source env/bin/activate
python -m pip install pip --upgrade
python -m pip install pandas parsl MontagePy