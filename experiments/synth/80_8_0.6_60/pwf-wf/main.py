import dask, subprocess, sys
from CWL2DASK.scripting import (
	FileObject,
	DirectoryObject,
	checkout,
	finalize,
	glob,
	js_eval,
	merge_flattened,
	process_cli_args,
)
from dask.distributed import Client, LocalCluster, get_worker


def create_client():
	# Initialize cluster
	# cluster = LocalCluster(n_workers=1, threads_per_worker=1)
	# return Client(cluster)
	return Client()


@dask.delayed
def _folder(input_obj: dict, context: dict, env: dict) -> dict:
	"""
	class: ExpressionTool
	"""
	# Create a clean temporary working directory and fitted environment dict
	tool_env, cwd = checkout(env)

	# Gather inputs in their correct format
	inputs = {}
	inputs.update(input_obj)
	tool_context = {"inputs": inputs} | context
	# print("_folder_inputs: ", input_obj, file=sys.stderr)
	# return js_eval(
	# 	[
	# 		"function func() {",
	# 			"if (inputs.item.class == 'Directory'){",
	# 			" return {",
	# 			" 'out': {",
	# 			" 'class': 'Directory', 'basename': inputs.name, 'listing': [inputs.item] }",
	# 			" }",
	# 			" }",
	# 			"; if (inputs.item.class == 'File'){",
	# 			" var arr = [inputs.item]; }",
	# 			" else {",
	# 			" var arr = inputs.item; }",
	# 			" return {",
	# 			" 'out': {",
	# 			" 'class': 'Directory', 'basename': inputs.name, 'listing': arr }",
	# 			" }",
	# 			"",
	# 		"} func();"
	# 	],
	# 	tool_context
	# )
	if isinstance(tool_context["inputs"]["item"], DirectoryObject):
		return {
			"out": DirectoryObject({
				"path": tool_context["inputs"]["name"],
				"listing": [tool_context["inputs"]["item"]]
			})
		}
	if isinstance(tool_context["inputs"]["item"], FileObject):
		arr = [tool_context["inputs"]["item"]]
	else:
		arr = tool_context["inputs"]["item"]
	return {
		"out": DirectoryObject({
			"path": tool_context["inputs"]["name"],
			"listing": arr
		})
	}



@dask.delayed
def _shell(input_obj: dict, context: dict, env: dict) -> dict:
	"""
	class: CommandLineTool
	"""
	# print("Dask task key:", get_worker().get_current_task(), file=sys.stderr)
	# Expression functions: js_eval should be replaced with Python
	def expr_handler_0(context):
		inputs = context["inputs"]
		cmd = inputs["command"]

		for input_file in inputs["input_files"]:
			cmd = cmd.replace(input_file.basename, input_file.path)

		cmd += " > " + inputs["step_name"] + ".out 2> " + inputs["step_name"] + ".err"
		cmd += " ; echo '-- end of stdout for " + inputs["step_name"] + " --' >> " + inputs["step_name"] + ".out"
		cmd += " ; echo '-- end of stderr for " + inputs["step_name"] + " --' >> " + inputs["step_name"] + ".err"
		return cmd
	# def expr_handler_0(context: dict) -> str:
	# 	expr = [
	# 		"function func(){",
	# 			"var cmd = inputs.command;",
	# 			"  if (inputs.input_files) {",
	# 			"    for (var i = 0; i < inputs.input_files.length; i++) {",
	# 			"      cmd = cmd.replace(new RegExp(inputs.input_files[i].basename, 'g'), inputs.input_files[i].path);",
	# 			"    }",
	# 			"  }",
	# 			"  cmd = cmd + \" > \" + inputs.step_name + \".out 2> \" + inputs.step_name + \".err\";",
	# 			"  cmd = cmd + \" ; echo '-- end of stdout for \" + inputs.step_name + \" --' >> \" + inputs.step_name + \".out\"; ",
	# 			"  cmd = cmd + \" ; echo '-- end of stderr for \" + inputs.step_name + \" --' >> \" + inputs.step_name + \".err\"; ",
	# 			"  return cmd;",
	# 		"} func();"
	# 	]
	# 	return js_eval(expr, context)
	
	def outputs_out(context, cwd, cmd, result):
		pattern = js_eval("inputs.step_name + \".out\"", context)
		# print("------ START -------\ncontext: ", context, "\ncwd: ", cwd,  "\ncmd:" , cmd, "\nglob matches: ", glob(pattern, cwd), "\nreturncode: ", result.returncode, "\nstderr: ", result.stderr,"\nDask task key:", get_worker().get_current_task(),"\n------- END --------", file=sys.stderr)
		return FileObject(glob(pattern, cwd)[0])
	def outputs_err(context, cwd):
		pattern = js_eval("inputs.step_name + \".err\"", context)
		return FileObject(glob(pattern, cwd)[0])
	def outputs_output_files(context, cwd):
		pattern = js_eval("inputs.output_filenames", context)
		return [FileObject(g) for g in glob(pattern, cwd)]

	# Create a clean temporary working directory and fitted environment dict
	tool_env, cwd = checkout(env)

	# Gather inputs in their correct format
	inputs = {}
	inputs.update(input_obj)
	inputs["input_files"] = [FileObject(i) for i in inputs["input_files"]]
	inputs["output_filenames"] = [str(i) for i in inputs["output_filenames"]]
	tool_context = {"inputs": inputs} | context

	# Ready the commandline and execute the tool
	cmd = [str(expr_handler_0(tool_context))]
	cmd = [x for x in cmd if x]
	print("Running:", *cmd)
	result = subprocess.run(
		args=cmd,
		env=tool_env,
		cwd=cwd,
		shell=True,
		capture_output=True
	)

	# Collect and generate outputs
	return {
		"out": outputs_out(tool_context, cwd, cmd, result),
		"err": outputs_err(tool_context, cwd),
		"output_files": outputs_output_files(tool_context, cwd),
	}


def _main(input_obj: dict, context: dict, env: dict) -> dict:
	"""
	class: Workflow
	"""
	# Create a clean temporary working directory and switch to it
	workflow_env, cwd = checkout(env)

	# Gather inputs in their correct format
	inputs = {}
	inputs.update(input_obj)
	inputs["mProject_00000001_input"] = [FileObject(i) for i in inputs["mProject_00000001_input"]]
	inputs["mProject_00000002_input"] = [FileObject(i) for i in inputs["mProject_00000002_input"]]
	inputs["mProject_00000003_input"] = [FileObject(i) for i in inputs["mProject_00000003_input"]]
	inputs["mProject_00000004_input"] = [FileObject(i) for i in inputs["mProject_00000004_input"]]
	inputs["mProject_00000020_input"] = [FileObject(i) for i in inputs["mProject_00000020_input"]]
	inputs["mProject_00000021_input"] = [FileObject(i) for i in inputs["mProject_00000021_input"]]
	inputs["mProject_00000022_input"] = [FileObject(i) for i in inputs["mProject_00000022_input"]]
	inputs["mProject_00000023_input"] = [FileObject(i) for i in inputs["mProject_00000023_input"]]
	inputs["mProject_00000039_input"] = [FileObject(i) for i in inputs["mProject_00000039_input"]]
	inputs["mProject_00000040_input"] = [FileObject(i) for i in inputs["mProject_00000040_input"]]
	inputs["mProject_00000041_input"] = [FileObject(i) for i in inputs["mProject_00000041_input"]]
	inputs["mProject_00000042_input"] = [FileObject(i) for i in inputs["mProject_00000042_input"]]
	wf_context = {"inputs": inputs} | context

	# Step ID:    mProject_00000001
	mProject_00000001_in = {
		"input_files": inputs["mProject_00000001_input"],
		"command": "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 114286}' --input-files '[\"workflow_infile_0001\"]'",
		"output_filenames": [
			"mProject_00000001_outfile_0001",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000001_in
	mProject_00000001_in["step_name"] = "mProject_00000001"
	mProject_00000001_out = _shell(mProject_00000001_in, context, env, dask_key_name="shell:mProject_00000001")

	# Step ID:    mProject_00000002
	mProject_00000002_in = {
		"input_files": inputs["mProject_00000002_input"],
		"command": "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 114286}' --input-files '[\"workflow_infile_0002\"]'",
		"output_filenames": [
			"mProject_00000002_outfile_0002",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000002_in
	mProject_00000002_in["step_name"] = "mProject_00000002"
	mProject_00000002_out = _shell(mProject_00000002_in, context, env, dask_key_name="shell:mProject_00000002")

	# Step ID:    mProject_00000003
	mProject_00000003_in = {
		"input_files": inputs["mProject_00000003_input"],
		"command": "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 114286}' --input-files '[\"workflow_infile_0003\"]'",
		"output_filenames": [
			"mProject_00000003_outfile_0003",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000003_in
	mProject_00000003_in["step_name"] = "mProject_00000003"
	mProject_00000003_out = _shell(mProject_00000003_in, context, env, dask_key_name="shell:mProject_00000003")

	# Step ID:    mProject_00000004
	mProject_00000004_in = {
		"input_files": inputs["mProject_00000004_input"],
		"command": "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 114286}' --input-files '[\"workflow_infile_0004\"]'",
		"output_filenames": [
			"mProject_00000004_outfile_0004",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000004_in
	mProject_00000004_in["step_name"] = "mProject_00000004"
	mProject_00000004_out = _shell(mProject_00000004_in, context, env, dask_key_name="shell:mProject_00000004")

	# Step ID:    mProject_00000020
	mProject_00000020_in = {
		"input_files": inputs["mProject_00000020_input"],
		"command": "wfbench --name mProject_00000020 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000020_outfile_0020\": 114286}' --input-files '[\"workflow_infile_0005\"]'",
		"output_filenames": [
			"mProject_00000020_outfile_0020",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000020_in
	mProject_00000020_in["step_name"] = "mProject_00000020"
	mProject_00000020_out = _shell(mProject_00000020_in, context, env, dask_key_name="shell:mProject_00000020")

	# Step ID:    mProject_00000021
	mProject_00000021_in = {
		"input_files": inputs["mProject_00000021_input"],
		"command": "wfbench --name mProject_00000021 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000021_outfile_0021\": 114286}' --input-files '[\"workflow_infile_0006\"]'",
		"output_filenames": [
			"mProject_00000021_outfile_0021",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000021_in
	mProject_00000021_in["step_name"] = "mProject_00000021"
	mProject_00000021_out = _shell(mProject_00000021_in, context, env, dask_key_name="shell:mProject_00000021")

	# Step ID:    mProject_00000022
	mProject_00000022_in = {
		"input_files": inputs["mProject_00000022_input"],
		"command": "wfbench --name mProject_00000022 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000022_outfile_0022\": 114286}' --input-files '[\"workflow_infile_0007\"]'",
		"output_filenames": [
			"mProject_00000022_outfile_0022",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000022_in
	mProject_00000022_in["step_name"] = "mProject_00000022"
	mProject_00000022_out = _shell(mProject_00000022_in, context, env, dask_key_name="shell:mProject_00000022")

	# Step ID:    mProject_00000023
	mProject_00000023_in = {
		"input_files": inputs["mProject_00000023_input"],
		"command": "wfbench --name mProject_00000023 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000023_outfile_0023\": 114286}' --input-files '[\"workflow_infile_0008\"]'",
		"output_filenames": [
			"mProject_00000023_outfile_0023",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000023_in
	mProject_00000023_in["step_name"] = "mProject_00000023"
	mProject_00000023_out = _shell(mProject_00000023_in, context, env, dask_key_name="shell:mProject_00000023")

	# Step ID:    mProject_00000039
	mProject_00000039_in = {
		"input_files": inputs["mProject_00000039_input"],
		"command": "wfbench --name mProject_00000039 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000039_outfile_0039\": 114286}' --input-files '[\"workflow_infile_0009\"]'",
		"output_filenames": [
			"mProject_00000039_outfile_0039",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000039_in
	mProject_00000039_in["step_name"] = "mProject_00000039"
	mProject_00000039_out = _shell(mProject_00000039_in, context, env, dask_key_name="shell:mProject_00000039")

	# Step ID:    mProject_00000040
	mProject_00000040_in = {
		"input_files": inputs["mProject_00000040_input"],
		"command": "wfbench --name mProject_00000040 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000040_outfile_0040\": 114286}' --input-files '[\"workflow_infile_0010\"]'",
		"output_filenames": [
			"mProject_00000040_outfile_0040",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000040_in
	mProject_00000040_in["step_name"] = "mProject_00000040"
	mProject_00000040_out = _shell(mProject_00000040_in, context, env, dask_key_name="shell:mProject_00000040")

	# Step ID:    mProject_00000041
	mProject_00000041_in = {
		"input_files": inputs["mProject_00000041_input"],
		"command": "wfbench --name mProject_00000041 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000041_outfile_0041\": 114286}' --input-files '[\"workflow_infile_0011\"]'",
		"output_filenames": [
			"mProject_00000041_outfile_0041",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000041_in
	mProject_00000041_in["step_name"] = "mProject_00000041"
	mProject_00000041_out = _shell(mProject_00000041_in, context, env, dask_key_name="shell:mProject_00000041")

	# Step ID:    mProject_00000042
	mProject_00000042_in = {
		"input_files": inputs["mProject_00000042_input"],
		"command": "wfbench --name mProject_00000042 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mProject_00000042_outfile_0042\": 114286}' --input-files '[\"workflow_infile_0012\"]'",
		"output_filenames": [
			"mProject_00000042_outfile_0042",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000042_in
	mProject_00000042_in["step_name"] = "mProject_00000042"
	mProject_00000042_out = _shell(mProject_00000042_in, context, env, dask_key_name="shell:mProject_00000042")

	# Step ID:    mDiffFit_00000005
	mDiffFit_00000005_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000002_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000005 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000005_outfile_0005\": 114286}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000005_outfile_0005",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000005_in
	mDiffFit_00000005_in["step_name"] = "mDiffFit_00000005"
	mDiffFit_00000005_out = _shell(mDiffFit_00000005_in, context, env, dask_key_name="shell:mDiffFit_00000005")

	# Step ID:    mDiffFit_00000006
	mDiffFit_00000006_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000003_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000006 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000006_outfile_0006\": 114286}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mDiffFit_00000006_outfile_0006",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000006_in
	mDiffFit_00000006_in["step_name"] = "mDiffFit_00000006"
	mDiffFit_00000006_out = _shell(mDiffFit_00000006_in, context, env, dask_key_name="shell:mDiffFit_00000006")

	# Step ID:    mDiffFit_00000008
	mDiffFit_00000008_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000003_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000008 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000008_outfile_0008\": 114286}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000008_outfile_0008",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000008_in
	mDiffFit_00000008_in["step_name"] = "mDiffFit_00000008"
	mDiffFit_00000008_out = _shell(mDiffFit_00000008_in, context, env, dask_key_name="shell:mDiffFit_00000008")

	# Step ID:    mDiffFit_00000007
	mDiffFit_00000007_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000004_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000007 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000007_outfile_0007\": 114286}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000001_outfile_0001\"]'",
		"output_filenames": [
			"mDiffFit_00000007_outfile_0007",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000007_in
	mDiffFit_00000007_in["step_name"] = "mDiffFit_00000007"
	mDiffFit_00000007_out = _shell(mDiffFit_00000007_in, context, env, dask_key_name="shell:mDiffFit_00000007")

	# Step ID:    mDiffFit_00000009
	mDiffFit_00000009_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000004_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000009 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000009_outfile_0009\": 114286}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000009_outfile_0009",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000009_in
	mDiffFit_00000009_in["step_name"] = "mDiffFit_00000009"
	mDiffFit_00000009_out = _shell(mDiffFit_00000009_in, context, env, dask_key_name="shell:mDiffFit_00000009")

	# Step ID:    mDiffFit_00000010
	mDiffFit_00000010_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000004_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 114286}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mDiffFit_00000010_outfile_0010",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000010_in
	mDiffFit_00000010_in["step_name"] = "mDiffFit_00000010"
	mDiffFit_00000010_out = _shell(mDiffFit_00000010_in, context, env, dask_key_name="shell:mDiffFit_00000010")

	# Step ID:    mDiffFit_00000024
	mDiffFit_00000024_in = {
		"input_files": merge_flattened(mProject_00000020_out["output_files"], mProject_00000021_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000024 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000024_outfile_0024\": 114286}' --input-files '[\"mProject_00000021_outfile_0021\", \"mProject_00000020_outfile_0020\"]'",
		"output_filenames": [
			"mDiffFit_00000024_outfile_0024",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000024_in
	mDiffFit_00000024_in["step_name"] = "mDiffFit_00000024"
	mDiffFit_00000024_out = _shell(mDiffFit_00000024_in, context, env, dask_key_name="shell:mDiffFit_00000024")

	# Step ID:    mDiffFit_00000025
	mDiffFit_00000025_in = {
		"input_files": merge_flattened(mProject_00000020_out["output_files"], mProject_00000022_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000025 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000025_outfile_0025\": 114286}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000020_outfile_0020\"]'",
		"output_filenames": [
			"mDiffFit_00000025_outfile_0025",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000025_in
	mDiffFit_00000025_in["step_name"] = "mDiffFit_00000025"
	mDiffFit_00000025_out = _shell(mDiffFit_00000025_in, context, env, dask_key_name="shell:mDiffFit_00000025")

	# Step ID:    mDiffFit_00000027
	mDiffFit_00000027_in = {
		"input_files": merge_flattened(mProject_00000021_out["output_files"], mProject_00000022_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000027 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000027_outfile_0027\": 114286}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000021_outfile_0021\"]'",
		"output_filenames": [
			"mDiffFit_00000027_outfile_0027",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000027_in
	mDiffFit_00000027_in["step_name"] = "mDiffFit_00000027"
	mDiffFit_00000027_out = _shell(mDiffFit_00000027_in, context, env, dask_key_name="shell:mDiffFit_00000027")

	# Step ID:    mDiffFit_00000026
	mDiffFit_00000026_in = {
		"input_files": merge_flattened(mProject_00000020_out["output_files"], mProject_00000023_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000026 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000026_outfile_0026\": 114286}' --input-files '[\"mProject_00000020_outfile_0020\", \"mProject_00000023_outfile_0023\"]'",
		"output_filenames": [
			"mDiffFit_00000026_outfile_0026",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000026_in
	mDiffFit_00000026_in["step_name"] = "mDiffFit_00000026"
	mDiffFit_00000026_out = _shell(mDiffFit_00000026_in, context, env, dask_key_name="shell:mDiffFit_00000026")

	# Step ID:    mDiffFit_00000028
	mDiffFit_00000028_in = {
		"input_files": merge_flattened(mProject_00000021_out["output_files"], mProject_00000023_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000028 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000028_outfile_0028\": 114286}' --input-files '[\"mProject_00000021_outfile_0021\", \"mProject_00000023_outfile_0023\"]'",
		"output_filenames": [
			"mDiffFit_00000028_outfile_0028",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000028_in
	mDiffFit_00000028_in["step_name"] = "mDiffFit_00000028"
	mDiffFit_00000028_out = _shell(mDiffFit_00000028_in, context, env, dask_key_name="shell:mDiffFit_00000028")

	# Step ID:    mDiffFit_00000029
	mDiffFit_00000029_in = {
		"input_files": merge_flattened(mProject_00000022_out["output_files"], mProject_00000023_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000029 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000029_outfile_0029\": 114286}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000023_outfile_0023\"]'",
		"output_filenames": [
			"mDiffFit_00000029_outfile_0029",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000029_in
	mDiffFit_00000029_in["step_name"] = "mDiffFit_00000029"
	mDiffFit_00000029_out = _shell(mDiffFit_00000029_in, context, env, dask_key_name="shell:mDiffFit_00000029")

	# Step ID:    mDiffFit_00000043
	mDiffFit_00000043_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mProject_00000040_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 114286}' --input-files '[\"mProject_00000040_outfile_0040\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mDiffFit_00000043_outfile_0043",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000043_in
	mDiffFit_00000043_in["step_name"] = "mDiffFit_00000043"
	mDiffFit_00000043_out = _shell(mDiffFit_00000043_in, context, env, dask_key_name="shell:mDiffFit_00000043")

	# Step ID:    mDiffFit_00000044
	mDiffFit_00000044_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 114286}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mDiffFit_00000044_outfile_0044",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000044_in
	mDiffFit_00000044_in["step_name"] = "mDiffFit_00000044"
	mDiffFit_00000044_out = _shell(mDiffFit_00000044_in, context, env, dask_key_name="shell:mDiffFit_00000044")

	# Step ID:    mDiffFit_00000046
	mDiffFit_00000046_in = {
		"input_files": merge_flattened(mProject_00000040_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000046 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000046_outfile_0046\": 114286}' --input-files '[\"mProject_00000040_outfile_0040\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mDiffFit_00000046_outfile_0046",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000046_in
	mDiffFit_00000046_in["step_name"] = "mDiffFit_00000046"
	mDiffFit_00000046_out = _shell(mDiffFit_00000046_in, context, env, dask_key_name="shell:mDiffFit_00000046")

	# Step ID:    mDiffFit_00000045
	mDiffFit_00000045_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mProject_00000042_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 114286}' --input-files '[\"mProject_00000042_outfile_0042\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mDiffFit_00000045_outfile_0045",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000045_in
	mDiffFit_00000045_in["step_name"] = "mDiffFit_00000045"
	mDiffFit_00000045_out = _shell(mDiffFit_00000045_in, context, env, dask_key_name="shell:mDiffFit_00000045")

	# Step ID:    mDiffFit_00000047
	mDiffFit_00000047_in = {
		"input_files": merge_flattened(mProject_00000040_out["output_files"], mProject_00000042_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000047 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000047_outfile_0047\": 114286}' --input-files '[\"mProject_00000042_outfile_0042\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mDiffFit_00000047_outfile_0047",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000047_in
	mDiffFit_00000047_in["step_name"] = "mDiffFit_00000047"
	mDiffFit_00000047_out = _shell(mDiffFit_00000047_in, context, env, dask_key_name="shell:mDiffFit_00000047")

	# Step ID:    mDiffFit_00000048
	mDiffFit_00000048_in = {
		"input_files": merge_flattened(mProject_00000041_out["output_files"], mProject_00000042_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000048 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mDiffFit_00000048_outfile_0048\": 114286}' --input-files '[\"mProject_00000042_outfile_0042\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mDiffFit_00000048_outfile_0048",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000048_in
	mDiffFit_00000048_in["step_name"] = "mDiffFit_00000048"
	mDiffFit_00000048_out = _shell(mDiffFit_00000048_in, context, env, dask_key_name="shell:mDiffFit_00000048")

	# Step ID:    mConcatFit_00000011
	mConcatFit_00000011_in = {
		"input_files": merge_flattened(mDiffFit_00000005_out["output_files"], mDiffFit_00000006_out["output_files"], mDiffFit_00000007_out["output_files"], mDiffFit_00000008_out["output_files"], mDiffFit_00000009_out["output_files"], mDiffFit_00000010_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000011 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mConcatFit_00000011_outfile_0011\": 114286}' --input-files '[\"mDiffFit_00000006_outfile_0006\", \"mDiffFit_00000005_outfile_0005\", \"mDiffFit_00000007_outfile_0007\", \"mDiffFit_00000008_outfile_0008\", \"mDiffFit_00000009_outfile_0009\", \"mDiffFit_00000010_outfile_0010\"]'",
		"output_filenames": [
			"mConcatFit_00000011_outfile_0011",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000011_in
	mConcatFit_00000011_in["step_name"] = "mConcatFit_00000011"
	mConcatFit_00000011_out = _shell(mConcatFit_00000011_in, context, env, dask_key_name="shell:mConcatFit_00000011")

	# Step ID:    mConcatFit_00000030
	mConcatFit_00000030_in = {
		"input_files": merge_flattened(mDiffFit_00000024_out["output_files"], mDiffFit_00000025_out["output_files"], mDiffFit_00000026_out["output_files"], mDiffFit_00000027_out["output_files"], mDiffFit_00000028_out["output_files"], mDiffFit_00000029_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000030 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mConcatFit_00000030_outfile_0030\": 114286}' --input-files '[\"mDiffFit_00000028_outfile_0028\", \"mDiffFit_00000029_outfile_0029\", \"mDiffFit_00000025_outfile_0025\", \"mDiffFit_00000024_outfile_0024\", \"mDiffFit_00000026_outfile_0026\", \"mDiffFit_00000027_outfile_0027\"]'",
		"output_filenames": [
			"mConcatFit_00000030_outfile_0030",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000030_in
	mConcatFit_00000030_in["step_name"] = "mConcatFit_00000030"
	mConcatFit_00000030_out = _shell(mConcatFit_00000030_in, context, env, dask_key_name="shell:mConcatFit_00000030")

	# Step ID:    mConcatFit_00000049
	mConcatFit_00000049_in = {
		"input_files": merge_flattened(mDiffFit_00000043_out["output_files"], mDiffFit_00000044_out["output_files"], mDiffFit_00000045_out["output_files"], mDiffFit_00000046_out["output_files"], mDiffFit_00000047_out["output_files"], mDiffFit_00000048_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000049 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mConcatFit_00000049_outfile_0049\": 114286}' --input-files '[\"mDiffFit_00000043_outfile_0043\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000048_outfile_0048\", \"mDiffFit_00000047_outfile_0047\", \"mDiffFit_00000046_outfile_0046\", \"mDiffFit_00000045_outfile_0045\"]'",
		"output_filenames": [
			"mConcatFit_00000049_outfile_0049",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000049_in
	mConcatFit_00000049_in["step_name"] = "mConcatFit_00000049"
	mConcatFit_00000049_out = _shell(mConcatFit_00000049_in, context, env, dask_key_name="shell:mConcatFit_00000049")

	# Step ID:    mBgModel_00000012
	mBgModel_00000012_in = {
		"input_files": merge_flattened(mConcatFit_00000011_out["output_files"]),
		"command": "wfbench --name mBgModel_00000012 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBgModel_00000012_outfile_0012\": 114286}' --input-files '[\"mConcatFit_00000011_outfile_0011\"]'",
		"output_filenames": [
			"mBgModel_00000012_outfile_0012",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000012_in
	mBgModel_00000012_in["step_name"] = "mBgModel_00000012"
	mBgModel_00000012_out = _shell(mBgModel_00000012_in, context, env, dask_key_name="shell:mBgModel_00000012")

	# Step ID:    mBgModel_00000031
	mBgModel_00000031_in = {
		"input_files": merge_flattened(mConcatFit_00000030_out["output_files"]),
		"command": "wfbench --name mBgModel_00000031 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBgModel_00000031_outfile_0031\": 114286}' --input-files '[\"mConcatFit_00000030_outfile_0030\"]'",
		"output_filenames": [
			"mBgModel_00000031_outfile_0031",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000031_in
	mBgModel_00000031_in["step_name"] = "mBgModel_00000031"
	mBgModel_00000031_out = _shell(mBgModel_00000031_in, context, env, dask_key_name="shell:mBgModel_00000031")

	# Step ID:    mBgModel_00000050
	mBgModel_00000050_in = {
		"input_files": merge_flattened(mConcatFit_00000049_out["output_files"]),
		"command": "wfbench --name mBgModel_00000050 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBgModel_00000050_outfile_0050\": 114286}' --input-files '[\"mConcatFit_00000049_outfile_0049\"]'",
		"output_filenames": [
			"mBgModel_00000050_outfile_0050",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000050_in
	mBgModel_00000050_in["step_name"] = "mBgModel_00000050"
	mBgModel_00000050_out = _shell(mBgModel_00000050_in, context, env, dask_key_name="shell:mBgModel_00000050")

	# Step ID:    mBackground_00000013
	mBackground_00000013_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mBgModel_00000012_out["output_files"]),
		"command": "wfbench --name mBackground_00000013 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000013_outfile_0013\": 114286}' --input-files '[\"mProject_00000001_outfile_0001\", \"mBgModel_00000012_outfile_0012\"]'",
		"output_filenames": [
			"mBackground_00000013_outfile_0013",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000013_in
	mBackground_00000013_in["step_name"] = "mBackground_00000013"
	mBackground_00000013_out = _shell(mBackground_00000013_in, context, env, dask_key_name="shell:mBackground_00000013")

	# Step ID:    mBackground_00000014
	mBackground_00000014_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mBgModel_00000012_out["output_files"]),
		"command": "wfbench --name mBackground_00000014 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000014_outfile_0014\": 114286}' --input-files '[\"mBgModel_00000012_outfile_0012\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mBackground_00000014_outfile_0014",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000014_in
	mBackground_00000014_in["step_name"] = "mBackground_00000014"
	mBackground_00000014_out = _shell(mBackground_00000014_in, context, env, dask_key_name="shell:mBackground_00000014")

	# Step ID:    mBackground_00000015
	mBackground_00000015_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mBgModel_00000012_out["output_files"]),
		"command": "wfbench --name mBackground_00000015 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000015_outfile_0015\": 114286}' --input-files '[\"mBgModel_00000012_outfile_0012\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mBackground_00000015_outfile_0015",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000015_in
	mBackground_00000015_in["step_name"] = "mBackground_00000015"
	mBackground_00000015_out = _shell(mBackground_00000015_in, context, env, dask_key_name="shell:mBackground_00000015")

	# Step ID:    mBackground_00000016
	mBackground_00000016_in = {
		"input_files": merge_flattened(mProject_00000004_out["output_files"], mBgModel_00000012_out["output_files"]),
		"command": "wfbench --name mBackground_00000016 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000016_outfile_0016\": 114286}' --input-files '[\"mProject_00000004_outfile_0004\", \"mBgModel_00000012_outfile_0012\"]'",
		"output_filenames": [
			"mBackground_00000016_outfile_0016",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000016_in
	mBackground_00000016_in["step_name"] = "mBackground_00000016"
	mBackground_00000016_out = _shell(mBackground_00000016_in, context, env, dask_key_name="shell:mBackground_00000016")

	# Step ID:    mBackground_00000032
	mBackground_00000032_in = {
		"input_files": merge_flattened(mProject_00000020_out["output_files"], mBgModel_00000031_out["output_files"]),
		"command": "wfbench --name mBackground_00000032 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000032_outfile_0032\": 114286}' --input-files '[\"mProject_00000020_outfile_0020\", \"mBgModel_00000031_outfile_0031\"]'",
		"output_filenames": [
			"mBackground_00000032_outfile_0032",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000032_in
	mBackground_00000032_in["step_name"] = "mBackground_00000032"
	mBackground_00000032_out = _shell(mBackground_00000032_in, context, env, dask_key_name="shell:mBackground_00000032")

	# Step ID:    mBackground_00000033
	mBackground_00000033_in = {
		"input_files": merge_flattened(mProject_00000021_out["output_files"], mBgModel_00000031_out["output_files"]),
		"command": "wfbench --name mBackground_00000033 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000033_outfile_0033\": 114286}' --input-files '[\"mProject_00000021_outfile_0021\", \"mBgModel_00000031_outfile_0031\"]'",
		"output_filenames": [
			"mBackground_00000033_outfile_0033",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000033_in
	mBackground_00000033_in["step_name"] = "mBackground_00000033"
	mBackground_00000033_out = _shell(mBackground_00000033_in, context, env, dask_key_name="shell:mBackground_00000033")

	# Step ID:    mBackground_00000034
	mBackground_00000034_in = {
		"input_files": merge_flattened(mProject_00000022_out["output_files"], mBgModel_00000031_out["output_files"]),
		"command": "wfbench --name mBackground_00000034 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000034_outfile_0034\": 114286}' --input-files '[\"mProject_00000022_outfile_0022\", \"mBgModel_00000031_outfile_0031\"]'",
		"output_filenames": [
			"mBackground_00000034_outfile_0034",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000034_in
	mBackground_00000034_in["step_name"] = "mBackground_00000034"
	mBackground_00000034_out = _shell(mBackground_00000034_in, context, env, dask_key_name="shell:mBackground_00000034")

	# Step ID:    mBackground_00000035
	mBackground_00000035_in = {
		"input_files": merge_flattened(mProject_00000023_out["output_files"], mBgModel_00000031_out["output_files"]),
		"command": "wfbench --name mBackground_00000035 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000035_outfile_0035\": 114286}' --input-files '[\"mBgModel_00000031_outfile_0031\", \"mProject_00000023_outfile_0023\"]'",
		"output_filenames": [
			"mBackground_00000035_outfile_0035",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000035_in
	mBackground_00000035_in["step_name"] = "mBackground_00000035"
	mBackground_00000035_out = _shell(mBackground_00000035_in, context, env, dask_key_name="shell:mBackground_00000035")

	# Step ID:    mBackground_00000051
	mBackground_00000051_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mBgModel_00000050_out["output_files"]),
		"command": "wfbench --name mBackground_00000051 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000051_outfile_0051\": 114286}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mBackground_00000051_outfile_0051",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000051_in
	mBackground_00000051_in["step_name"] = "mBackground_00000051"
	mBackground_00000051_out = _shell(mBackground_00000051_in, context, env, dask_key_name="shell:mBackground_00000051")

	# Step ID:    mBackground_00000052
	mBackground_00000052_in = {
		"input_files": merge_flattened(mProject_00000040_out["output_files"], mBgModel_00000050_out["output_files"]),
		"command": "wfbench --name mBackground_00000052 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000052_outfile_0052\": 114286}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mBackground_00000052_outfile_0052",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000052_in
	mBackground_00000052_in["step_name"] = "mBackground_00000052"
	mBackground_00000052_out = _shell(mBackground_00000052_in, context, env, dask_key_name="shell:mBackground_00000052")

	# Step ID:    mBackground_00000053
	mBackground_00000053_in = {
		"input_files": merge_flattened(mProject_00000041_out["output_files"], mBgModel_00000050_out["output_files"]),
		"command": "wfbench --name mBackground_00000053 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000053_outfile_0053\": 114286}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mBackground_00000053_outfile_0053",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000053_in
	mBackground_00000053_in["step_name"] = "mBackground_00000053"
	mBackground_00000053_out = _shell(mBackground_00000053_in, context, env, dask_key_name="shell:mBackground_00000053")

	# Step ID:    mBackground_00000054
	mBackground_00000054_in = {
		"input_files": merge_flattened(mProject_00000042_out["output_files"], mBgModel_00000050_out["output_files"]),
		"command": "wfbench --name mBackground_00000054 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mBackground_00000054_outfile_0054\": 114286}' --input-files '[\"mProject_00000042_outfile_0042\", \"mBgModel_00000050_outfile_0050\"]'",
		"output_filenames": [
			"mBackground_00000054_outfile_0054",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000054_in
	mBackground_00000054_in["step_name"] = "mBackground_00000054"
	mBackground_00000054_out = _shell(mBackground_00000054_in, context, env, dask_key_name="shell:mBackground_00000054")

	# Step ID:    mImgtbl_00000017
	mImgtbl_00000017_in = {
		"input_files": merge_flattened(mBackground_00000013_out["output_files"], mBackground_00000014_out["output_files"], mBackground_00000015_out["output_files"], mBackground_00000016_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000017 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mImgtbl_00000017_outfile_0017\": 114286}' --input-files '[\"mBackground_00000013_outfile_0013\", \"mBackground_00000016_outfile_0016\", \"mBackground_00000014_outfile_0014\", \"mBackground_00000015_outfile_0015\"]'",
		"output_filenames": [
			"mImgtbl_00000017_outfile_0017",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000017_in
	mImgtbl_00000017_in["step_name"] = "mImgtbl_00000017"
	mImgtbl_00000017_out = _shell(mImgtbl_00000017_in, context, env, dask_key_name="shell:mImgtbl_00000017")

	# Step ID:    mImgtbl_00000036
	mImgtbl_00000036_in = {
		"input_files": merge_flattened(mBackground_00000032_out["output_files"], mBackground_00000033_out["output_files"], mBackground_00000034_out["output_files"], mBackground_00000035_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000036 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mImgtbl_00000036_outfile_0036\": 114286}' --input-files '[\"mBackground_00000035_outfile_0035\", \"mBackground_00000034_outfile_0034\", \"mBackground_00000033_outfile_0033\", \"mBackground_00000032_outfile_0032\"]'",
		"output_filenames": [
			"mImgtbl_00000036_outfile_0036",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000036_in
	mImgtbl_00000036_in["step_name"] = "mImgtbl_00000036"
	mImgtbl_00000036_out = _shell(mImgtbl_00000036_in, context, env, dask_key_name="shell:mImgtbl_00000036")

	# Step ID:    mImgtbl_00000055
	mImgtbl_00000055_in = {
		"input_files": merge_flattened(mBackground_00000051_out["output_files"], mBackground_00000052_out["output_files"], mBackground_00000053_out["output_files"], mBackground_00000054_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000055 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mImgtbl_00000055_outfile_0055\": 114286}' --input-files '[\"mBackground_00000051_outfile_0051\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000052_outfile_0052\", \"mBackground_00000053_outfile_0053\"]'",
		"output_filenames": [
			"mImgtbl_00000055_outfile_0055",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000055_in
	mImgtbl_00000055_in["step_name"] = "mImgtbl_00000055"
	mImgtbl_00000055_out = _shell(mImgtbl_00000055_in, context, env, dask_key_name="shell:mImgtbl_00000055")

	# Step ID:    mAdd_00000018
	mAdd_00000018_in = {
		"input_files": merge_flattened(mBackground_00000013_out["output_files"], mBackground_00000014_out["output_files"], mBackground_00000015_out["output_files"], mBackground_00000016_out["output_files"], mImgtbl_00000017_out["output_files"]),
		"command": "wfbench --name mAdd_00000018 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mAdd_00000018_outfile_0018\": 114286}' --input-files '[\"mImgtbl_00000017_outfile_0017\", \"mBackground_00000013_outfile_0013\", \"mBackground_00000014_outfile_0014\", \"mBackground_00000016_outfile_0016\", \"mBackground_00000015_outfile_0015\"]'",
		"output_filenames": [
			"mAdd_00000018_outfile_0018",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000018_in
	mAdd_00000018_in["step_name"] = "mAdd_00000018"
	mAdd_00000018_out = _shell(mAdd_00000018_in, context, env, dask_key_name="shell:mAdd_00000018")

	# Step ID:    mAdd_00000037
	mAdd_00000037_in = {
		"input_files": merge_flattened(mBackground_00000032_out["output_files"], mBackground_00000033_out["output_files"], mBackground_00000034_out["output_files"], mBackground_00000035_out["output_files"], mImgtbl_00000036_out["output_files"]),
		"command": "wfbench --name mAdd_00000037 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mAdd_00000037_outfile_0037\": 114286}' --input-files '[\"mBackground_00000035_outfile_0035\", \"mBackground_00000034_outfile_0034\", \"mImgtbl_00000036_outfile_0036\", \"mBackground_00000032_outfile_0032\", \"mBackground_00000033_outfile_0033\"]'",
		"output_filenames": [
			"mAdd_00000037_outfile_0037",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000037_in
	mAdd_00000037_in["step_name"] = "mAdd_00000037"
	mAdd_00000037_out = _shell(mAdd_00000037_in, context, env, dask_key_name="shell:mAdd_00000037")

	# Step ID:    mAdd_00000056
	mAdd_00000056_in = {
		"input_files": merge_flattened(mBackground_00000051_out["output_files"], mBackground_00000052_out["output_files"], mBackground_00000053_out["output_files"], mBackground_00000054_out["output_files"], mImgtbl_00000055_out["output_files"]),
		"command": "wfbench --name mAdd_00000056 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mAdd_00000056_outfile_0056\": 114286}' --input-files '[\"mBackground_00000052_outfile_0052\", \"mBackground_00000051_outfile_0051\", \"mImgtbl_00000055_outfile_0055\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000054_outfile_0054\"]'",
		"output_filenames": [
			"mAdd_00000056_outfile_0056",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000056_in
	mAdd_00000056_in["step_name"] = "mAdd_00000056"
	mAdd_00000056_out = _shell(mAdd_00000056_in, context, env, dask_key_name="shell:mAdd_00000056")

	# Step ID:    mViewer_00000019
	mViewer_00000019_in = {
		"input_files": merge_flattened(mAdd_00000018_out["output_files"]),
		"command": "wfbench --name mViewer_00000019 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mViewer_00000019_outfile_0019\": 114286}' --input-files '[\"mAdd_00000018_outfile_0018\"]'",
		"output_filenames": [
			"mViewer_00000019_outfile_0019",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000019_in
	mViewer_00000019_in["step_name"] = "mViewer_00000019"
	mViewer_00000019_out = _shell(mViewer_00000019_in, context, env, dask_key_name="shell:mViewer_00000019")

	# Step ID:    mViewer_00000038
	mViewer_00000038_in = {
		"input_files": merge_flattened(mAdd_00000037_out["output_files"]),
		"command": "wfbench --name mViewer_00000038 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mViewer_00000038_outfile_0038\": 114286}' --input-files '[\"mAdd_00000037_outfile_0037\"]'",
		"output_filenames": [
			"mViewer_00000038_outfile_0038",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000038_in
	mViewer_00000038_in["step_name"] = "mViewer_00000038"
	mViewer_00000038_out = _shell(mViewer_00000038_in, context, env, dask_key_name="shell:mViewer_00000038")

	# Step ID:    mViewer_00000058
	mViewer_00000058_in = {
		"input_files": merge_flattened(mAdd_00000018_out["output_files"], mAdd_00000037_out["output_files"], mAdd_00000056_out["output_files"]),
		"command": "wfbench --name mViewer_00000058 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mViewer_00000058_outfile_0058\": 114286}' --input-files '[\"mAdd_00000018_outfile_0018\", \"mAdd_00000037_outfile_0037\", \"mAdd_00000056_outfile_0056\"]'",
		"output_filenames": [
			"mViewer_00000058_outfile_0058",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000058_in
	mViewer_00000058_in["step_name"] = "mViewer_00000058"
	mViewer_00000058_out = _shell(mViewer_00000058_in, context, env, dask_key_name="shell:mViewer_00000058")

	# Step ID:    mViewer_00000057
	mViewer_00000057_in = {
		"input_files": merge_flattened(mAdd_00000056_out["output_files"]),
		"command": "wfbench --name mViewer_00000057 --percent-cpu 0.6 --cpu-work 80 --num-chunks 10 --output-files '{\"mViewer_00000057_outfile_0057\": 114286}' --input-files '[\"mAdd_00000056_outfile_0056\"]'",
		"output_filenames": [
			"mViewer_00000057_outfile_0057",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000057_in
	mViewer_00000057_in["step_name"] = "mViewer_00000057"
	mViewer_00000057_out = _shell(mViewer_00000057_in, context, env, dask_key_name="shell:mViewer_00000057")

	# Step ID:    compile_output_files
	compile_output_files_in = {
		"item": merge_flattened(mProject_00000001_out["output_files"], mProject_00000002_out["output_files"], mProject_00000003_out["output_files"], mProject_00000004_out["output_files"], mProject_00000020_out["output_files"], mProject_00000021_out["output_files"], mProject_00000022_out["output_files"], mProject_00000023_out["output_files"], mProject_00000039_out["output_files"], mProject_00000040_out["output_files"], mProject_00000041_out["output_files"], mProject_00000042_out["output_files"], mDiffFit_00000005_out["output_files"], mDiffFit_00000006_out["output_files"], mDiffFit_00000007_out["output_files"], mDiffFit_00000008_out["output_files"], mDiffFit_00000009_out["output_files"], mDiffFit_00000010_out["output_files"], mDiffFit_00000024_out["output_files"], mDiffFit_00000025_out["output_files"], mDiffFit_00000026_out["output_files"], mDiffFit_00000027_out["output_files"], mDiffFit_00000028_out["output_files"], mDiffFit_00000029_out["output_files"], mDiffFit_00000043_out["output_files"], mDiffFit_00000044_out["output_files"], mDiffFit_00000045_out["output_files"], mDiffFit_00000046_out["output_files"], mDiffFit_00000047_out["output_files"], mDiffFit_00000048_out["output_files"], mConcatFit_00000011_out["output_files"], mImgtbl_00000017_out["output_files"], mConcatFit_00000030_out["output_files"], mImgtbl_00000036_out["output_files"], mConcatFit_00000049_out["output_files"], mImgtbl_00000055_out["output_files"], mAdd_00000018_out["output_files"], mAdd_00000037_out["output_files"], mAdd_00000056_out["output_files"], mBgModel_00000012_out["output_files"], mBgModel_00000031_out["output_files"], mBgModel_00000050_out["output_files"], mBackground_00000013_out["output_files"], mBackground_00000014_out["output_files"], mBackground_00000015_out["output_files"], mBackground_00000016_out["output_files"], mBackground_00000032_out["output_files"], mBackground_00000033_out["output_files"], mBackground_00000034_out["output_files"], mBackground_00000035_out["output_files"], mBackground_00000051_out["output_files"], mBackground_00000052_out["output_files"], mBackground_00000053_out["output_files"], mBackground_00000054_out["output_files"], mViewer_00000019_out["output_files"], mViewer_00000058_out["output_files"], mViewer_00000038_out["output_files"], mViewer_00000057_out["output_files"]),
	}
	wf_context["inputs"] = inputs | compile_output_files_in
	compile_output_files_in["name"] = "output"
	compile_output_files_out = _folder(compile_output_files_in, context, env)

	# Step ID:    compile_log_files
	compile_log_files_in = {
		"item": merge_flattened(mProject_00000001_out["out"], mProject_00000001_out["err"], mProject_00000002_out["out"], mProject_00000002_out["err"], mProject_00000003_out["out"], mProject_00000003_out["err"], mProject_00000004_out["out"], mProject_00000004_out["err"], mProject_00000020_out["out"], mProject_00000020_out["err"], mProject_00000021_out["out"], mProject_00000021_out["err"], mProject_00000022_out["out"], mProject_00000022_out["err"], mProject_00000023_out["out"], mProject_00000023_out["err"], mProject_00000039_out["out"], mProject_00000039_out["err"], mProject_00000040_out["out"], mProject_00000040_out["err"], mProject_00000041_out["out"], mProject_00000041_out["err"], mProject_00000042_out["out"], mProject_00000042_out["err"], mDiffFit_00000005_out["out"], mDiffFit_00000005_out["err"], mDiffFit_00000006_out["out"], mDiffFit_00000006_out["err"], mDiffFit_00000007_out["out"], mDiffFit_00000007_out["err"], mDiffFit_00000008_out["out"], mDiffFit_00000008_out["err"], mDiffFit_00000009_out["out"], mDiffFit_00000009_out["err"], mDiffFit_00000010_out["out"], mDiffFit_00000010_out["err"], mDiffFit_00000024_out["out"], mDiffFit_00000024_out["err"], mDiffFit_00000025_out["out"], mDiffFit_00000025_out["err"], mDiffFit_00000026_out["out"], mDiffFit_00000026_out["err"], mDiffFit_00000027_out["out"], mDiffFit_00000027_out["err"], mDiffFit_00000028_out["out"], mDiffFit_00000028_out["err"], mDiffFit_00000029_out["out"], mDiffFit_00000029_out["err"], mDiffFit_00000043_out["out"], mDiffFit_00000043_out["err"], mDiffFit_00000044_out["out"], mDiffFit_00000044_out["err"], mDiffFit_00000045_out["out"], mDiffFit_00000045_out["err"], mDiffFit_00000046_out["out"], mDiffFit_00000046_out["err"], mDiffFit_00000047_out["out"], mDiffFit_00000047_out["err"], mDiffFit_00000048_out["out"], mDiffFit_00000048_out["err"], mConcatFit_00000011_out["out"], mConcatFit_00000011_out["err"], mImgtbl_00000017_out["out"], mImgtbl_00000017_out["err"], mConcatFit_00000030_out["out"], mConcatFit_00000030_out["err"], mImgtbl_00000036_out["out"], mImgtbl_00000036_out["err"], mConcatFit_00000049_out["out"], mConcatFit_00000049_out["err"], mImgtbl_00000055_out["out"], mImgtbl_00000055_out["err"], mAdd_00000018_out["out"], mAdd_00000018_out["err"], mAdd_00000037_out["out"], mAdd_00000037_out["err"], mAdd_00000056_out["out"], mAdd_00000056_out["err"], mBgModel_00000012_out["out"], mBgModel_00000012_out["err"], mBgModel_00000031_out["out"], mBgModel_00000031_out["err"], mBgModel_00000050_out["out"], mBgModel_00000050_out["err"], mBackground_00000013_out["out"], mBackground_00000013_out["err"], mBackground_00000014_out["out"], mBackground_00000014_out["err"], mBackground_00000015_out["out"], mBackground_00000015_out["err"], mBackground_00000016_out["out"], mBackground_00000016_out["err"], mBackground_00000032_out["out"], mBackground_00000032_out["err"], mBackground_00000033_out["out"], mBackground_00000033_out["err"], mBackground_00000034_out["out"], mBackground_00000034_out["err"], mBackground_00000035_out["out"], mBackground_00000035_out["err"], mBackground_00000051_out["out"], mBackground_00000051_out["err"], mBackground_00000052_out["out"], mBackground_00000052_out["err"], mBackground_00000053_out["out"], mBackground_00000053_out["err"], mBackground_00000054_out["out"], mBackground_00000054_out["err"], mViewer_00000019_out["out"], mViewer_00000019_out["err"], mViewer_00000058_out["out"], mViewer_00000058_out["err"], mViewer_00000038_out["out"], mViewer_00000038_out["err"], mViewer_00000057_out["out"], mViewer_00000057_out["err"]),
	}
	wf_context["inputs"] = inputs | compile_log_files_in
	compile_log_files_in["name"] = "logs"
	compile_log_files_out = _folder(compile_log_files_in, context, env)

	# Compute outputs
	return {
		"data_folder": compile_output_files_out["out"],
		"log_folder": compile_log_files_out["out"],
	}


def main():
	# Process program parameters
	input_obj, context, env, preserve_tmpdir = process_cli_args()

	# Build Dask client
	client = create_client()

	# Submit to DASK
	result = client.compute(_main(input_obj, context, env)).result()
	print(finalize(result, env, preserve_tmpdir))

if __name__ == "__main__":
	main()
