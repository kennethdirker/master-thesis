
import subprocess, time
from pathlib import Path
from shutil import rmtree

OUTDIR="./out"
TMPDIR="./tmp"
JOBSTORE="./jobstore"
LOGDIR="./log"
WRKDIR="./workDir"

# Measurements are saved here...
k = 0
LOGFILE = "4jobs_16cores"
while Path(f"{LOGFILE}_{k}.csv").exists():
    k += 1
logfile = open(f"{LOGFILE}_{k}.csv", "w")

N = [10, 50, 100, 500, 1000]
REPEATS = 10

logfile.write(f"Tag,N_Tasks,Mean,{','.join([str(i) for i in list(range(REPEATS))])}\n")

for n in N:
    ###   PWF   ###
    script = [
        "source", "pwf_env/bin/activate", ";",
        "python", 
            "scatter_wf_16core.py", 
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
    line = f"PWF,{n},{mean},{','.join([str(i) for i in measurements])}\n"
    logfile.write(line)

    ###   Toil   ###
    script = [
        "source", "toil_env/bin/activate", ";",
        "toil-cwl-runner",
            "--batchSystem", "slurm",
            "--slurmAllocateMem", "False",
            "--maxJobs", "4",
            "--defaultCores", "16",
            "--defaultWalltime", "1800",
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
        cmd = " ".join(script)
        if Path(JOBSTORE).exists():
            rmtree(Path(JOBSTORE))
        start = time.time()
        subprocess.run(cmd, shell=True)
        measurements.append(time.time() - start)
    mean = sum(measurements) / REPEATS
    line = f"Toil,{n},{i},{mean},{','.join([str(i) for i in measurements])}\n"
    logfile.write(line)
