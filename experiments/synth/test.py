import js2py
from CWL2DASK.scripting import (
	FileObject,
	checkout,
	finalize,
	glob,
	js_eval,
	merge_flattened,
	process_cli_args,
)

expr = [
    "function func() {"
        "var cmd = inputs.command;",
        "  if (inputs.input_files) {",
        "    for (var i = 0; i < inputs.input_files.length; i++) {",
        "      cmd = cmd.replace(new RegExp(inputs.input_files[i].basename, 'g'), inputs.input_files[i].path);",
        "    }",
        "  }",
        "  cmd = cmd + \" > \" + runtime.outdir + \"/\" + inputs.step_name + \".out 2> \" + runtime.outdir + \"/\" + inputs.step_name + \".err\";",
        "  cmd = cmd + \" ; echo '-- end of stdout for \" + inputs.step_name + \" --' >> \" + runtime.outdir + \"/\" + inputs.step_name + \".out\"; ",
        "  cmd = cmd + \" ; echo '-- end of stderr for \" + inputs.step_name + \" --' >> \" + runtime.outdir + \"/\" + inputs.step_name + \".err\"; ",
        "  return cmd;",
    "}func();"
]

context = {
    "inputs": {
        "command": "echo",
        "input_files": [FileObject("file1"), FileObject("file2")],
        "step_name": "step420"
    },
    "runtime": {
        "outdir": "out"
    }
}
js_context = js2py.EvalJs(context)
if isinstance(expr, list):
    expr = "\n".join(expr)
result = js_context.eval(expr)
print(result)

{
    'inputs': {
        'input_files': [
            FileObject({"location":"data/workflow_infile_0011", "path":"/var/scratch/kdirker/master-thesis/experiments/synth/80_8_0.6_60/pwf-wf/tmp/d0bae4fb-4021-4017-af59-d5667f1cb3f3/data/workflow_infile_0011", "basename":"workflow_infile_0011", "dirname":"/var/scratch/kdirker/master-thesis/experiments/synth/80_8_0.6_60/pwf-wf/data", "nameroot":"workflow_infile_0011", "nameext":"", "contents":"", "size":"0", "writable":"False"})
        ],
        
        'command': 'wfbench --name mProject_00000041 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files \'{"mProject_00000041_outfile_0041": 114286}\' --input-files \'["workflow_infile_0011"]\'', 
        
        'output_filenames': ['mProject_00000041_outfile_0041'], 
        
        'step_name': 'mProject_00000041'}, 
        
        'runtime': {
            'outdir': PosixPath('/var/scratch/kdirker/master-thesis/experiments/synth/80_8_0.6_60/pwf-wf/out'), 
            'tmpdir': PosixPath('/var/scratch/kdirker/master-thesis/experiments/synth/80_8_0.6_60/pwf-wf/tmp')
        }
}




def create_client():
	# Initialize cluster
	cluster = LocalCluster(n_workers=1, threads_per_worker=1)
	return Client(cluster)
	# return Client()

		expr = [
			"function func(){",
				"var cmd = inputs.command;",
				"  if (inputs.input_files) {",
				"    for (var i = 0; i < inputs.input_files.length; i++) {",
				"      cmd = cmd.replace(new RegExp(inputs.input_files[i].basename, 'g'), inputs.input_files[i].path);",
				"    }",
				"  }",
				"  cmd = cmd + \" > \" + inputs.step_name + \".out 2> \" + inputs.step_name + \".err\";",
				"  cmd = cmd + \" ; echo '-- end of stdout for \" + inputs.step_name + \" --' >> \" + inputs.step_name + \".out\"; ",
				"  cmd = cmd + \" ; echo '-- end of stderr for \" + inputs.step_name + \" --' >> \" + inputs.step_name + \".err\"; ",
				"  return cmd;",
			"} func();"
		]