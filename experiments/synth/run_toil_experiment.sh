source /var/scratch/kdirker/master-thesis/experiments/synth/toil_env/bin/activate

EXPERIMENT_PATH=$1/cwl-wf

export PATH=$PATH:/var/scratch/kdirker/stress-ng
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/$EXPERIMENT_PATH/bin

cd $EXPERIMENT_PATH
# echo $(pwd)
if test -d jobstore; then rm -rf jobstore; fi
if test -d logs; then rm -rf logs; fi
if test -d out; then rm -rf out; fi
if test -f toil.log; then rm toil.log; fi

    # --batchSystem slurm \
    # --slurmAllocateMem False \
toil-cwl-runner \
    --batchSystem single_machine \
    --defaultCores 10 \
    --defaultWalltime 900 \
    --outdir out \
    --jobStore jobstore \
    --logFile toil.log \
    --writeLogs logs \
    --batchLogsDir logs \
    --bypass-file-store \
    main.cwl \
    config.yml
    
if test -d jobstore; then rm -rf jobstore; fi
if test -d logs; then rm -rf logs; fi
if test -d out; then rm -rf out; fi
if test -f toil.log; then rm toil.log; fi
