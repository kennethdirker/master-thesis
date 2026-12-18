ENV_NAME=dask_env

if [ -d $ENV_NAME ]; then
    echo "'$ENV_NAME' already exists! Remove before trying again."
    exit
fi

python3.12 -m venv --copies $ENV_NAME

source ./$ENV_NAME/bin/activate
python -m pip install pip --upgrade
python -m pip install cwl_utils==0.35 \
                      dask \
                      distributed \
                      dask-jobqueue \
                      wfcommons