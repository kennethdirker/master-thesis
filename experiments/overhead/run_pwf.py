
import subprocess, time
from pathlib import Path

OUTDIR="./out"
TMPDIR="./tmp"
JOBSTORE="./jobstore"
LOGDIR="./log"
WRKDIR="./workDir"

# Measurements are saved here...
k = 0
LOGFILE = "measurements"
while Path(f"{LOGFILE}_{k}.csv").exists():
    k += 1
logfile = open(f"{LOGFILE}_{k}.csv", "w")

N = [10, 50, 100, 500, 1000]
REPEATS = 10

N = [10]
REPEATS = 2
logfile.write(f"Tag,N_Tasks,Mean,{','.join([str(i) for i in list(range(REPEATS))])}\n")

for n in N:
    ###   PWF   ###
    script = [
        "source", "pwf_env/bin/activate", ";",
        "python", 
            "scatter_wf.py", 
            f"{n}.yaml", 
            "--outdir", OUTDIR, 
            "--tmpdir", TMPDIR
    ]
    measurements = []
    for i in range(REPEATS):
        start = time.time()
        cmd = " ".join(script)
        subprocess.run(cmd, shell=True)
        measurements.append(time.time() - start)
    mean = sum(measurements) / REPEATS
    line = f"pwf,{n},{mean},{','.join([str(i) for i in measurements])}\n"
    logfile.write(line)

    ###   Toil   ###
    script = [
        "source", "toil_env/bin/activate", ";",
        "toil-cwl-runner",
            "--batchSystem", "slurm",
            "--slurmAllocateMem", "False",
            "--defaultCores", "16",
            "--defaultWalltime", "900",
            "--outdir", OUTDIR,
            "--jobStore", JOBSTORE,
            "--clean", "always",
            "--logFile", "toil_runtime.log",
            "--writeLogs", LOGDIR,
            "--batchLogsDir", LOGDIR,
            "--bypass-file-store",
            "scatter_wf.cwl",
            f"{n}.yaml"
    ]
    measurements = []
    for i in range(REPEATS):
        start = time.time()
        cmd = " ".join(script)
        subprocess.run(cmd, shell=True)
        measurements.append(time.time() - start)
    mean = sum(measurements) / REPEATS
    line = f"toil,{n},{i},{mean},{','.join([str(i) for i in measurements])}\n"
    logfile.write(line)
