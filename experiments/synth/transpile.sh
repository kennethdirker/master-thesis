TRANSPILER=/var/scratch/kdirker/master-thesis/transpile/Transpiler/src/CWL2DASK/transpiler.py

source pwf_env/bin/activate
python $TRANSPILER -ci cwl-wf/main.cwl -o pwf-wf/main.py