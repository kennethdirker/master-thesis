
cpu_work=80
data=8
percent_cpu=0.6
tasks=60

source wfgen_env/bin/activate
python build_experiments.py \
     --cpu_work $cpu_work \
     --data $data \
     --percent_cpu $percent_cpu \
     --tasks $tasks