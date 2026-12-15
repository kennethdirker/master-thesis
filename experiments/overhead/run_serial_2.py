
import subprocess, time
from pathlib import Path
from shutil import rmtree

OUTDIR="./out2"
TMPDIR="./tmp2"
JOBSTORE="./jobstore2"
LOGDIR="./log2"

# Measurements are saved here...
k = 0
LOGFILE = "2job_serial"
while Path(f"{LOGFILE}_{k}.csv").exists():
    k += 1
logfile = open(f"{LOGFILE}_{k}.csv", "w")

N = [50, 100, 200, 400, 800]
REPEATS = 10

logfile.write(f"Tag,N_Tasks,Mean,{','.join([str(i) for i in list(range(REPEATS))])}\n")

for n in N:
    ###   PWF   ###
    script = [
        "source", "pwf_env/bin/activate", ";",
        "python", 
            f"serial_{n}_2.py", 
            "serial.yaml", 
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
            "--maxJobs", "2",
            "--defaultCores", "1",
            "--defaultWalltime", "1800",
            "--outdir", OUTDIR,
            "--jobStore", JOBSTORE,
            "--clean", "always",
            "--logFile", "toil_serial_2.log",
            "--writeLogs", LOGDIR,
            "--batchLogsDir", LOGDIR,
            "--bypass-file-store",
            f"serial_{n}.cwl",
            "serial.yaml"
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
    line = f"Toil,{n},{mean},{','.join([str(i) for i in measurements])}\n"
    logfile.write(line)
