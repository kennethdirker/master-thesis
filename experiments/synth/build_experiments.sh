
cpu_work=60
data=15000
percent_cpu=0.6
tasks=300

source wfgen_env/bin/activate
python build_experiments.py \
     --cpu_work $cpu_work \
     --data $data \
     --percent_cpu $percent_cpu \
     --tasks $tasks