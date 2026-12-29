TRANSPILER=/var/scratch/kdirker/master-thesis/transpile/Transpiler/src/CWL2DASK/transpiler.py

source pwf_env/bin/activate
python $TRANSPILER --slurm -ci serial_50.cwl -o serial_50.py
python $TRANSPILER --slurm -ci serial_100.cwl -o serial_100.py
python $TRANSPILER --slurm -ci serial_200.cwl -o serial_200.py
python $TRANSPILER --slurm -ci serial_400.cwl -o serial_400.py
python $TRANSPILER --slurm -ci serial_800.cwl -o serial_800.py
