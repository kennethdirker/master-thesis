source /var/scratch/kdirker/master-thesis/experiments/synth/pwf_env/bin/activate

if test -d tmp; then rm -rf tmp; fi
if test -d out; then rm -rf out; fi

export PATH=$PATH:/var/scratch/kdirker/stress-ng/
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/$TARGET/dask-wf/bin/

python main.py \
       config.yml \
        --outdir out \
        --tmpdir out \
        --leave_tmpdir