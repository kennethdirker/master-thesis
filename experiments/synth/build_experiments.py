from argparse import ArgumentParser
from pathlib import Path
from shutil import move, rmtree
from subprocess import run
from wfcommons.wfchef.recipes import MontageRecipe
from wfcommons.wfbench import (
    WorkflowBenchmark,
    CWLTranslator,
    DaskTranslator
)

def main(parser):
    args = parser.parse_args()

    # parent folder
    path = Path(f"{str(args.cpu_work)}_"
                f"{str(args.data)}_"
                f"{str(args.percent_cpu)}_"
                f"{str(args.tasks)}")
    print("Creating workflow benchmark with:")
    print("\tCPU work:", str(args.cpu_work))
    print("\tData:", str(args.data))
    print("\tCPU %:", str(args.percent_cpu))
    print("\tN Tasks:", str(args.tasks))
    print("Directory for experiments: ", str(path))
    

    # Create benchmark
    print("Creating benchmark...")
    benchmark = WorkflowBenchmark(recipe=MontageRecipe, num_tasks=args.tasks)
    benchmark.create_benchmark(
        Path("/tmp/"),
        cpu_work=args.cpu_work,
        data=args.data,
        percent_cpu=args.percent_cpu
    )

    # Build CWL workflow
    translator = CWLTranslator(benchmark.workflow)
    cwlpath = path / "cwl-wf"
    if cwlpath.exists():
        rmtree(cwlpath)
    print("Creating CWL workflow in ", str(cwlpath))
    translator.translate(output_folder=cwlpath)

    # Build Dask workflow
    translator = DaskTranslator(benchmark.workflow)
    daskpath = path / "dask-wf"
    if daskpath.exists():
        rmtree(daskpath)
    print("Creating Dask workflow in ", str(daskpath))
    translator.translate(output_folder=daskpath)
    # subpath = daskpath / "dask-wf"  # Yes this is {path}/dask-wf/dask-wf/
    # print("\tMoving /data and /bin to ", str(subpath))
    # subpath.mkdir()
    # move(daskpath / "bin", subpath / "bin")
    # move(daskpath / "data", subpath / "data")

    print("Workflows created!\n\n!!! Dont forget to adjust CWL versions and add process IDs !!!\n")

if __name__ == "__main__":
    parser = ArgumentParser(description="Build synthetic benchmark workflows")
    parser.add_argument(
        "--cpu-work", "--cpu_work", dest="cpu_work", type=int, default=80
    )
    parser.add_argument("--data", type=int, default=100)
    parser.add_argument(
        "--percent-cpu", "--percent_cpu", dest="percent_cpu",
        type=float, default=0.6
    )
    parser.add_argument("--tasks", type=int, default=60)
    main(parser)