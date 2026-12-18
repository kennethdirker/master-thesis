source /var/scratch/kdirker/master-thesis/experiments/synth/toil_env/bin/activate

export PATH=$PATH:/var/scratch/kdirker/stress-ng
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/80_8_0.6_60/cwl-wf/bin

if test -d jobstore; then rm -rf jobstore; fi
if test -d logs; then rm -rf logs; fi
if test -f toil.log; then rm toil.log; fi

    # --batchSystem single_machine \
toil-cwl-runner \
    --batchSystem slurm \
    --slurmAllocateMem False \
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
