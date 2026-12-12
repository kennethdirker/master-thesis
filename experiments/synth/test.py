from shutil import rmtree
from pathlib import Path
from wfcommons.wfchef.recipes import MontageRecipe
from wfcommons.wfbench import {
    WorkflowBenchmark,
    CWLTranslator,
    DaskTranslator
}


benchmark = WorkflowBenchmark(recipe=MontageRecipe, num_tasks=60)
benchmark.create_benchmark(Path("/tmp/"), cpu_work=80, data=8, percent_cpu=0.6)

translator = CWLTranslator(benchmark.workflow)
path = Path("./cwl-wf/")
if path.exists():
    rmtree(path)
translator.translate(output_folder=path)

translator = DaskTranslator(benchmark.workflow)
path = Path("./dask-wf/")
if path.exists():
    rmtree(path)
translator.translate(output_folder=path)