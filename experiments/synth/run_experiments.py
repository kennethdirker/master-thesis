import subprocess, time
from pathlib import Path

ENGINES = [
    "toil",
    "pwf",
    "dask",
]
REPEATS = 5

experiments = [
    "60_5000_0.6_200",    # -
    # "60_5000_0.6_600",    # -
    # "60_5000_0.6_1000",   # -
    # "60_10000_0.6_200",   # -
    # "60_10000_0.6_600",   # -
    # "60_10000_0.6_1000",  # -
    # "60_15000_0.6_200",   # -
    # "60_15000_0.6_600",   # -
    # "60_15000_0.6_1000",  # -
    # "60_20000_0.6_200",   # -
    # "60_20000_0.6_600",   # -
    # "60_20000_0.6_1000",  # -
]

for engine in ENGINES:
    for exp in experiments:
        _, data, _, tasks = exp.split("_")

        # Measurements are saved here...
        k = 0
        while Path(f"results/{exp}_{k}.csv").exists():
            k += 1
        logfile = open(f"results/{exp}_{k}.csv", "w")
        logfile.write(f"Engine,Data,Tasks,Mean,{','.join([str(i) for i in list(range(REPEATS))])}\n")

        measurements = []
        for i in range(REPEATS):
            start = time.time()
            subprocess.run(["sh", f"./run_{engine}_experiment.sh", exp])
            measurements.append(time.time() - start)
        mean = sum(measurements) / REPEATS
        line = f"{engine},{data},{tasks},{mean},{','.join([str(i) for i in measurements])}\n"
        logfile.write(line)