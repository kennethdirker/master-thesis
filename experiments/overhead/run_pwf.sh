TRANSPILER=/var/scratch/kdirker/master-thesis/transpile/Transpiler/src/CWL2DASK/transpiler.py
OUTDIR="./out"
TMPDIR="./tmp"

if test -d $OUTDIR; then rm -rf $OUTDIR; fi
if test -d $TMPDIR; then rm -rf $TMPDIR; fi

source pwf_env/bin/activate

# python $TRANSPILER -ci recursive_wf.cwl -o recursive_wf.py
# python $TRANSPILER -ci scatter_wf.cwl -o scatter_wf.py
# python $TRANSPILER --slurm -ci scatter_wf.cwl -o scatter_wf.py
# python $TRANSPILER --slurm -ci recursive_wf.cwl -o recursive_wf.py

# python \
#       recursive_wf.py \
#       10.yaml
python \
      scatter_wf.py \
      10.yaml \
      --outdir $OUTDIR \
      --tmpdir $TMPDIR

# nohup python \
#       recursive_wf.py \
#       input_object.yaml > nohup_recursive.out &
# nohup python \
#       scatter_wf.py \
#       input_object.yaml > nohup_scatter.out &