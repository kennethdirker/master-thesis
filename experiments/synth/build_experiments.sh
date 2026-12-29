
cpu_work=60
percent_cpu=0.6
data=5000
tasks=200

source wfgen_env/bin/activate
python build_experiments.py \
     --cpu_work $cpu_work \
     --data $data \
     --percent_cpu $percent_cpu \
     --tasks $tasks