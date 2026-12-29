source /var/scratch/kdirker/master-thesis/experiments/synth/pwf_env/bin/activate

EXPERIMENT_PATH=$1/pwf-wf

export PATH=$PATH:/var/scratch/kdirker/stress-ng/
export PATH=$PATH:/var/scratch/kdirker/master-thesis/experiments/synth/$EXPERIMENT_PATH/pwf-wf/bin/

cd $EXPERIMENT_PATH
if test -d tmp; then rm -rf tmp; fi
if test -d out; then rm -rf out; fi
python main.py \
       config.yml \
        --outdir out \
        --tmpdir out \
        --leave_tmpdir
if test -d tmp; then rm -rf tmp; fi
if test -d out; then rm -rf out; fi