source /var/scratch/kdirker/master-thesis/experiments/synth/dask_env/bin/activate

EXPERIMENT_PATH=$1/dask-wf

export PATH=$PATH:/var/scratch/kdirker/stress-ng/
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/$EXPERIMENT_PATH/dask-wf/bin/

# cd $EXPERIMENT_PATH/
if test -d $EXPERIMENT_PATH/tmp; then rm -rf $EXPERIMENT_PATH/tmp; fi
if test -d $EXPERIMENT_PATH/out; then rm -rf $EXPERIMENT_PATH/out; fi
python $EXPERIMENT_PATH/dask_workflow.py
if test -d $EXPERIMENT_PATH/tmp; then rm -rf $EXPERIMENT_PATH/tmp; fi
if test -d $EXPERIMENT_PATH/out; then rm -rf $EXPERIMENT_PATH/out; fi