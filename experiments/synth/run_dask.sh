source /var/scratch/kdirker/master-thesis/experiments/synth/dask_env/bin/activate

TARGET=80_8_0.6_60

export PATH=$PATH:/var/scratch/kdirker/stress-ng/
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/$TARGET/dask-wf/bin/

python $TARGET/dask-wf/dask_workflow.py