import dask, subprocess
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
from dask.distributed import Client


def create_client():
	# Initialize cluster
	# cluster = SLURMCluster(
	# 	cores=1,
	# 	memory="16GB",
	# 	walltime="00:15:00",
	# 	job_directives_skip=['--mem']
	# )
	# cluster.scale(8)
	# client = Client(cluster)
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
	def outputs_out(context, cwd):
		pattern = js_eval("inputs.step_name + \".out\"", context)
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
	subprocess.run(
		args=cmd,
		env=tool_env,
		cwd=cwd,
		shell=True,
	)

	# Collect and generate outputs
	return {
		"out": outputs_out(tool_context, cwd),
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
	inputs["mProject_00000005_input"] = [FileObject(i) for i in inputs["mProject_00000005_input"]]
	inputs["mProject_00000006_input"] = [FileObject(i) for i in inputs["mProject_00000006_input"]]
	inputs["mProject_00000007_input"] = [FileObject(i) for i in inputs["mProject_00000007_input"]]
	inputs["mProject_00000035_input"] = [FileObject(i) for i in inputs["mProject_00000035_input"]]
	inputs["mProject_00000036_input"] = [FileObject(i) for i in inputs["mProject_00000036_input"]]
	inputs["mProject_00000037_input"] = [FileObject(i) for i in inputs["mProject_00000037_input"]]
	inputs["mProject_00000038_input"] = [FileObject(i) for i in inputs["mProject_00000038_input"]]
	inputs["mProject_00000039_input"] = [FileObject(i) for i in inputs["mProject_00000039_input"]]
	inputs["mProject_00000040_input"] = [FileObject(i) for i in inputs["mProject_00000040_input"]]
	inputs["mProject_00000041_input"] = [FileObject(i) for i in inputs["mProject_00000041_input"]]
	inputs["mProject_00000069_input"] = [FileObject(i) for i in inputs["mProject_00000069_input"]]
	inputs["mProject_00000070_input"] = [FileObject(i) for i in inputs["mProject_00000070_input"]]
	inputs["mProject_00000071_input"] = [FileObject(i) for i in inputs["mProject_00000071_input"]]
	inputs["mProject_00000072_input"] = [FileObject(i) for i in inputs["mProject_00000072_input"]]
	inputs["mProject_00000073_input"] = [FileObject(i) for i in inputs["mProject_00000073_input"]]
	inputs["mProject_00000074_input"] = [FileObject(i) for i in inputs["mProject_00000074_input"]]
	inputs["mProject_00000075_input"] = [FileObject(i) for i in inputs["mProject_00000075_input"]]
	inputs["mProject_00000105_input"] = [FileObject(i) for i in inputs["mProject_00000105_input"]]
	inputs["mProject_00000110_input"] = [FileObject(i) for i in inputs["mProject_00000110_input"]]
	inputs["mProject_00000114_input"] = [FileObject(i) for i in inputs["mProject_00000114_input"]]
	inputs["mProject_00000121_input"] = [FileObject(i) for i in inputs["mProject_00000121_input"]]
	inputs["mProject_00000130_input"] = [FileObject(i) for i in inputs["mProject_00000130_input"]]
	inputs["mProject_00000133_input"] = [FileObject(i) for i in inputs["mProject_00000133_input"]]
	inputs["mProject_00000136_input"] = [FileObject(i) for i in inputs["mProject_00000136_input"]]
	inputs["mProject_00000139_input"] = [FileObject(i) for i in inputs["mProject_00000139_input"]]
	inputs["mProject_00000144_input"] = [FileObject(i) for i in inputs["mProject_00000144_input"]]
	inputs["mProject_00000148_input"] = [FileObject(i) for i in inputs["mProject_00000148_input"]]
	inputs["mProject_00000155_input"] = [FileObject(i) for i in inputs["mProject_00000155_input"]]
	inputs["mProject_00000164_input"] = [FileObject(i) for i in inputs["mProject_00000164_input"]]
	inputs["mProject_00000167_input"] = [FileObject(i) for i in inputs["mProject_00000167_input"]]
	inputs["mProject_00000170_input"] = [FileObject(i) for i in inputs["mProject_00000170_input"]]
	inputs["mProject_00000175_input"] = [FileObject(i) for i in inputs["mProject_00000175_input"]]
	inputs["mProject_00000179_input"] = [FileObject(i) for i in inputs["mProject_00000179_input"]]
	inputs["mProject_00000180_input"] = [FileObject(i) for i in inputs["mProject_00000180_input"]]
	inputs["mProject_00000188_input"] = [FileObject(i) for i in inputs["mProject_00000188_input"]]
	inputs["mProject_00000194_input"] = [FileObject(i) for i in inputs["mProject_00000194_input"]]
	wf_context = {"inputs": inputs} | context

	# Step ID:    mProject_00000001
	mProject_00000001_in = {
		"input_files": inputs["mProject_00000001_input"],
		"command": "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 21276596}' --input-files '[\"workflow_infile_0001\"]'",
		"output_filenames": [
			"mProject_00000001_outfile_0001",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000001_in
	mProject_00000001_in["step_name"] = "mProject_00000001"
	mProject_00000001_out = _shell(mProject_00000001_in, context, env)

	# Step ID:    mProject_00000002
	mProject_00000002_in = {
		"input_files": inputs["mProject_00000002_input"],
		"command": "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 21276596}' --input-files '[\"workflow_infile_0002\"]'",
		"output_filenames": [
			"mProject_00000002_outfile_0002",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000002_in
	mProject_00000002_in["step_name"] = "mProject_00000002"
	mProject_00000002_out = _shell(mProject_00000002_in, context, env)

	# Step ID:    mProject_00000003
	mProject_00000003_in = {
		"input_files": inputs["mProject_00000003_input"],
		"command": "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 21276596}' --input-files '[\"workflow_infile_0003\"]'",
		"output_filenames": [
			"mProject_00000003_outfile_0003",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000003_in
	mProject_00000003_in["step_name"] = "mProject_00000003"
	mProject_00000003_out = _shell(mProject_00000003_in, context, env)

	# Step ID:    mProject_00000004
	mProject_00000004_in = {
		"input_files": inputs["mProject_00000004_input"],
		"command": "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 21276596}' --input-files '[\"workflow_infile_0004\"]'",
		"output_filenames": [
			"mProject_00000004_outfile_0004",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000004_in
	mProject_00000004_in["step_name"] = "mProject_00000004"
	mProject_00000004_out = _shell(mProject_00000004_in, context, env)

	# Step ID:    mProject_00000005
	mProject_00000005_in = {
		"input_files": inputs["mProject_00000005_input"],
		"command": "wfbench --name mProject_00000005 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000005_outfile_0005\": 21276596}' --input-files '[\"workflow_infile_0005\"]'",
		"output_filenames": [
			"mProject_00000005_outfile_0005",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000005_in
	mProject_00000005_in["step_name"] = "mProject_00000005"
	mProject_00000005_out = _shell(mProject_00000005_in, context, env)

	# Step ID:    mProject_00000006
	mProject_00000006_in = {
		"input_files": inputs["mProject_00000006_input"],
		"command": "wfbench --name mProject_00000006 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000006_outfile_0006\": 21276596}' --input-files '[\"workflow_infile_0006\"]'",
		"output_filenames": [
			"mProject_00000006_outfile_0006",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000006_in
	mProject_00000006_in["step_name"] = "mProject_00000006"
	mProject_00000006_out = _shell(mProject_00000006_in, context, env)

	# Step ID:    mProject_00000007
	mProject_00000007_in = {
		"input_files": inputs["mProject_00000007_input"],
		"command": "wfbench --name mProject_00000007 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000007_outfile_0007\": 21276596}' --input-files '[\"workflow_infile_0007\"]'",
		"output_filenames": [
			"mProject_00000007_outfile_0007",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000007_in
	mProject_00000007_in["step_name"] = "mProject_00000007"
	mProject_00000007_out = _shell(mProject_00000007_in, context, env)

	# Step ID:    mProject_00000035
	mProject_00000035_in = {
		"input_files": inputs["mProject_00000035_input"],
		"command": "wfbench --name mProject_00000035 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000035_outfile_0035\": 21276596}' --input-files '[\"workflow_infile_0008\"]'",
		"output_filenames": [
			"mProject_00000035_outfile_0035",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000035_in
	mProject_00000035_in["step_name"] = "mProject_00000035"
	mProject_00000035_out = _shell(mProject_00000035_in, context, env)

	# Step ID:    mProject_00000036
	mProject_00000036_in = {
		"input_files": inputs["mProject_00000036_input"],
		"command": "wfbench --name mProject_00000036 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000036_outfile_0036\": 21276596}' --input-files '[\"workflow_infile_0009\"]'",
		"output_filenames": [
			"mProject_00000036_outfile_0036",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000036_in
	mProject_00000036_in["step_name"] = "mProject_00000036"
	mProject_00000036_out = _shell(mProject_00000036_in, context, env)

	# Step ID:    mProject_00000037
	mProject_00000037_in = {
		"input_files": inputs["mProject_00000037_input"],
		"command": "wfbench --name mProject_00000037 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000037_outfile_0037\": 21276596}' --input-files '[\"workflow_infile_0010\"]'",
		"output_filenames": [
			"mProject_00000037_outfile_0037",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000037_in
	mProject_00000037_in["step_name"] = "mProject_00000037"
	mProject_00000037_out = _shell(mProject_00000037_in, context, env)

	# Step ID:    mProject_00000038
	mProject_00000038_in = {
		"input_files": inputs["mProject_00000038_input"],
		"command": "wfbench --name mProject_00000038 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000038_outfile_0038\": 21276596}' --input-files '[\"workflow_infile_0011\"]'",
		"output_filenames": [
			"mProject_00000038_outfile_0038",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000038_in
	mProject_00000038_in["step_name"] = "mProject_00000038"
	mProject_00000038_out = _shell(mProject_00000038_in, context, env)

	# Step ID:    mProject_00000039
	mProject_00000039_in = {
		"input_files": inputs["mProject_00000039_input"],
		"command": "wfbench --name mProject_00000039 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000039_outfile_0039\": 21276596}' --input-files '[\"workflow_infile_0012\"]'",
		"output_filenames": [
			"mProject_00000039_outfile_0039",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000039_in
	mProject_00000039_in["step_name"] = "mProject_00000039"
	mProject_00000039_out = _shell(mProject_00000039_in, context, env)

	# Step ID:    mProject_00000040
	mProject_00000040_in = {
		"input_files": inputs["mProject_00000040_input"],
		"command": "wfbench --name mProject_00000040 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000040_outfile_0040\": 21276596}' --input-files '[\"workflow_infile_0013\"]'",
		"output_filenames": [
			"mProject_00000040_outfile_0040",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000040_in
	mProject_00000040_in["step_name"] = "mProject_00000040"
	mProject_00000040_out = _shell(mProject_00000040_in, context, env)

	# Step ID:    mProject_00000041
	mProject_00000041_in = {
		"input_files": inputs["mProject_00000041_input"],
		"command": "wfbench --name mProject_00000041 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000041_outfile_0041\": 21276596}' --input-files '[\"workflow_infile_0014\"]'",
		"output_filenames": [
			"mProject_00000041_outfile_0041",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000041_in
	mProject_00000041_in["step_name"] = "mProject_00000041"
	mProject_00000041_out = _shell(mProject_00000041_in, context, env)

	# Step ID:    mProject_00000069
	mProject_00000069_in = {
		"input_files": inputs["mProject_00000069_input"],
		"command": "wfbench --name mProject_00000069 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000069_outfile_0069\": 21276596}' --input-files '[\"workflow_infile_0015\"]'",
		"output_filenames": [
			"mProject_00000069_outfile_0069",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000069_in
	mProject_00000069_in["step_name"] = "mProject_00000069"
	mProject_00000069_out = _shell(mProject_00000069_in, context, env)

	# Step ID:    mProject_00000070
	mProject_00000070_in = {
		"input_files": inputs["mProject_00000070_input"],
		"command": "wfbench --name mProject_00000070 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000070_outfile_0070\": 21276596}' --input-files '[\"workflow_infile_0016\"]'",
		"output_filenames": [
			"mProject_00000070_outfile_0070",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000070_in
	mProject_00000070_in["step_name"] = "mProject_00000070"
	mProject_00000070_out = _shell(mProject_00000070_in, context, env)

	# Step ID:    mProject_00000071
	mProject_00000071_in = {
		"input_files": inputs["mProject_00000071_input"],
		"command": "wfbench --name mProject_00000071 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000071_outfile_0071\": 21276596}' --input-files '[\"workflow_infile_0017\"]'",
		"output_filenames": [
			"mProject_00000071_outfile_0071",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000071_in
	mProject_00000071_in["step_name"] = "mProject_00000071"
	mProject_00000071_out = _shell(mProject_00000071_in, context, env)

	# Step ID:    mProject_00000072
	mProject_00000072_in = {
		"input_files": inputs["mProject_00000072_input"],
		"command": "wfbench --name mProject_00000072 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000072_outfile_0072\": 21276596}' --input-files '[\"workflow_infile_0018\"]'",
		"output_filenames": [
			"mProject_00000072_outfile_0072",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000072_in
	mProject_00000072_in["step_name"] = "mProject_00000072"
	mProject_00000072_out = _shell(mProject_00000072_in, context, env)

	# Step ID:    mProject_00000073
	mProject_00000073_in = {
		"input_files": inputs["mProject_00000073_input"],
		"command": "wfbench --name mProject_00000073 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000073_outfile_0073\": 21276596}' --input-files '[\"workflow_infile_0019\"]'",
		"output_filenames": [
			"mProject_00000073_outfile_0073",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000073_in
	mProject_00000073_in["step_name"] = "mProject_00000073"
	mProject_00000073_out = _shell(mProject_00000073_in, context, env)

	# Step ID:    mProject_00000074
	mProject_00000074_in = {
		"input_files": inputs["mProject_00000074_input"],
		"command": "wfbench --name mProject_00000074 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000074_outfile_0074\": 21276596}' --input-files '[\"workflow_infile_0020\"]'",
		"output_filenames": [
			"mProject_00000074_outfile_0074",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000074_in
	mProject_00000074_in["step_name"] = "mProject_00000074"
	mProject_00000074_out = _shell(mProject_00000074_in, context, env)

	# Step ID:    mProject_00000075
	mProject_00000075_in = {
		"input_files": inputs["mProject_00000075_input"],
		"command": "wfbench --name mProject_00000075 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000075_outfile_0075\": 21276596}' --input-files '[\"workflow_infile_0021\"]'",
		"output_filenames": [
			"mProject_00000075_outfile_0075",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000075_in
	mProject_00000075_in["step_name"] = "mProject_00000075"
	mProject_00000075_out = _shell(mProject_00000075_in, context, env)

	# Step ID:    mProject_00000105
	mProject_00000105_in = {
		"input_files": inputs["mProject_00000105_input"],
		"command": "wfbench --name mProject_00000105 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000105_outfile_0105\": 21276596}' --input-files '[\"workflow_infile_0022\"]'",
		"output_filenames": [
			"mProject_00000105_outfile_0105",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000105_in
	mProject_00000105_in["step_name"] = "mProject_00000105"
	mProject_00000105_out = _shell(mProject_00000105_in, context, env)

	# Step ID:    mProject_00000110
	mProject_00000110_in = {
		"input_files": inputs["mProject_00000110_input"],
		"command": "wfbench --name mProject_00000110 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000110_outfile_0110\": 21276596}' --input-files '[\"workflow_infile_0023\"]'",
		"output_filenames": [
			"mProject_00000110_outfile_0110",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000110_in
	mProject_00000110_in["step_name"] = "mProject_00000110"
	mProject_00000110_out = _shell(mProject_00000110_in, context, env)

	# Step ID:    mProject_00000114
	mProject_00000114_in = {
		"input_files": inputs["mProject_00000114_input"],
		"command": "wfbench --name mProject_00000114 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000114_outfile_0114\": 21276596}' --input-files '[\"workflow_infile_0024\"]'",
		"output_filenames": [
			"mProject_00000114_outfile_0114",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000114_in
	mProject_00000114_in["step_name"] = "mProject_00000114"
	mProject_00000114_out = _shell(mProject_00000114_in, context, env)

	# Step ID:    mProject_00000121
	mProject_00000121_in = {
		"input_files": inputs["mProject_00000121_input"],
		"command": "wfbench --name mProject_00000121 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000121_outfile_0121\": 21276596}' --input-files '[\"workflow_infile_0025\"]'",
		"output_filenames": [
			"mProject_00000121_outfile_0121",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000121_in
	mProject_00000121_in["step_name"] = "mProject_00000121"
	mProject_00000121_out = _shell(mProject_00000121_in, context, env)

	# Step ID:    mProject_00000130
	mProject_00000130_in = {
		"input_files": inputs["mProject_00000130_input"],
		"command": "wfbench --name mProject_00000130 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000130_outfile_0130\": 21276596}' --input-files '[\"workflow_infile_0026\"]'",
		"output_filenames": [
			"mProject_00000130_outfile_0130",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000130_in
	mProject_00000130_in["step_name"] = "mProject_00000130"
	mProject_00000130_out = _shell(mProject_00000130_in, context, env)

	# Step ID:    mProject_00000133
	mProject_00000133_in = {
		"input_files": inputs["mProject_00000133_input"],
		"command": "wfbench --name mProject_00000133 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000133_outfile_0133\": 21276596}' --input-files '[\"workflow_infile_0027\"]'",
		"output_filenames": [
			"mProject_00000133_outfile_0133",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000133_in
	mProject_00000133_in["step_name"] = "mProject_00000133"
	mProject_00000133_out = _shell(mProject_00000133_in, context, env)

	# Step ID:    mProject_00000136
	mProject_00000136_in = {
		"input_files": inputs["mProject_00000136_input"],
		"command": "wfbench --name mProject_00000136 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000136_outfile_0136\": 21276596}' --input-files '[\"workflow_infile_0028\"]'",
		"output_filenames": [
			"mProject_00000136_outfile_0136",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000136_in
	mProject_00000136_in["step_name"] = "mProject_00000136"
	mProject_00000136_out = _shell(mProject_00000136_in, context, env)

	# Step ID:    mProject_00000139
	mProject_00000139_in = {
		"input_files": inputs["mProject_00000139_input"],
		"command": "wfbench --name mProject_00000139 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000139_outfile_0139\": 21276596}' --input-files '[\"workflow_infile_0029\"]'",
		"output_filenames": [
			"mProject_00000139_outfile_0139",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000139_in
	mProject_00000139_in["step_name"] = "mProject_00000139"
	mProject_00000139_out = _shell(mProject_00000139_in, context, env)

	# Step ID:    mProject_00000144
	mProject_00000144_in = {
		"input_files": inputs["mProject_00000144_input"],
		"command": "wfbench --name mProject_00000144 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000144_outfile_0144\": 21276596}' --input-files '[\"workflow_infile_0030\"]'",
		"output_filenames": [
			"mProject_00000144_outfile_0144",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000144_in
	mProject_00000144_in["step_name"] = "mProject_00000144"
	mProject_00000144_out = _shell(mProject_00000144_in, context, env)

	# Step ID:    mProject_00000148
	mProject_00000148_in = {
		"input_files": inputs["mProject_00000148_input"],
		"command": "wfbench --name mProject_00000148 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000148_outfile_0148\": 21276596}' --input-files '[\"workflow_infile_0031\"]'",
		"output_filenames": [
			"mProject_00000148_outfile_0148",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000148_in
	mProject_00000148_in["step_name"] = "mProject_00000148"
	mProject_00000148_out = _shell(mProject_00000148_in, context, env)

	# Step ID:    mProject_00000155
	mProject_00000155_in = {
		"input_files": inputs["mProject_00000155_input"],
		"command": "wfbench --name mProject_00000155 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000155_outfile_0155\": 21276596}' --input-files '[\"workflow_infile_0032\"]'",
		"output_filenames": [
			"mProject_00000155_outfile_0155",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000155_in
	mProject_00000155_in["step_name"] = "mProject_00000155"
	mProject_00000155_out = _shell(mProject_00000155_in, context, env)

	# Step ID:    mProject_00000164
	mProject_00000164_in = {
		"input_files": inputs["mProject_00000164_input"],
		"command": "wfbench --name mProject_00000164 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000164_outfile_0164\": 21276596}' --input-files '[\"workflow_infile_0033\"]'",
		"output_filenames": [
			"mProject_00000164_outfile_0164",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000164_in
	mProject_00000164_in["step_name"] = "mProject_00000164"
	mProject_00000164_out = _shell(mProject_00000164_in, context, env)

	# Step ID:    mProject_00000167
	mProject_00000167_in = {
		"input_files": inputs["mProject_00000167_input"],
		"command": "wfbench --name mProject_00000167 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000167_outfile_0167\": 21276596}' --input-files '[\"workflow_infile_0034\"]'",
		"output_filenames": [
			"mProject_00000167_outfile_0167",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000167_in
	mProject_00000167_in["step_name"] = "mProject_00000167"
	mProject_00000167_out = _shell(mProject_00000167_in, context, env)

	# Step ID:    mProject_00000170
	mProject_00000170_in = {
		"input_files": inputs["mProject_00000170_input"],
		"command": "wfbench --name mProject_00000170 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000170_outfile_0170\": 21276596}' --input-files '[\"workflow_infile_0035\"]'",
		"output_filenames": [
			"mProject_00000170_outfile_0170",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000170_in
	mProject_00000170_in["step_name"] = "mProject_00000170"
	mProject_00000170_out = _shell(mProject_00000170_in, context, env)

	# Step ID:    mProject_00000175
	mProject_00000175_in = {
		"input_files": inputs["mProject_00000175_input"],
		"command": "wfbench --name mProject_00000175 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000175_outfile_0175\": 21276596}' --input-files '[\"workflow_infile_0036\"]'",
		"output_filenames": [
			"mProject_00000175_outfile_0175",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000175_in
	mProject_00000175_in["step_name"] = "mProject_00000175"
	mProject_00000175_out = _shell(mProject_00000175_in, context, env)

	# Step ID:    mProject_00000179
	mProject_00000179_in = {
		"input_files": inputs["mProject_00000179_input"],
		"command": "wfbench --name mProject_00000179 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000179_outfile_0179\": 21276596}' --input-files '[\"workflow_infile_0037\"]'",
		"output_filenames": [
			"mProject_00000179_outfile_0179",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000179_in
	mProject_00000179_in["step_name"] = "mProject_00000179"
	mProject_00000179_out = _shell(mProject_00000179_in, context, env)

	# Step ID:    mProject_00000180
	mProject_00000180_in = {
		"input_files": inputs["mProject_00000180_input"],
		"command": "wfbench --name mProject_00000180 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000180_outfile_0180\": 21276596}' --input-files '[\"workflow_infile_0038\"]'",
		"output_filenames": [
			"mProject_00000180_outfile_0180",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000180_in
	mProject_00000180_in["step_name"] = "mProject_00000180"
	mProject_00000180_out = _shell(mProject_00000180_in, context, env)

	# Step ID:    mProject_00000188
	mProject_00000188_in = {
		"input_files": inputs["mProject_00000188_input"],
		"command": "wfbench --name mProject_00000188 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000188_outfile_0188\": 21276596}' --input-files '[\"workflow_infile_0039\"]'",
		"output_filenames": [
			"mProject_00000188_outfile_0188",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000188_in
	mProject_00000188_in["step_name"] = "mProject_00000188"
	mProject_00000188_out = _shell(mProject_00000188_in, context, env)

	# Step ID:    mProject_00000194
	mProject_00000194_in = {
		"input_files": inputs["mProject_00000194_input"],
		"command": "wfbench --name mProject_00000194 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000194_outfile_0194\": 21276596}' --input-files '[\"workflow_infile_0040\"]'",
		"output_filenames": [
			"mProject_00000194_outfile_0194",
		],
	}
	wf_context["inputs"] = inputs | mProject_00000194_in
	mProject_00000194_in["step_name"] = "mProject_00000194"
	mProject_00000194_out = _shell(mProject_00000194_in, context, env)

	# Step ID:    mDiffFit_00000008
	mDiffFit_00000008_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000002_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000008 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000008_outfile_0008\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000001_outfile_0001\"]'",
		"output_filenames": [
			"mDiffFit_00000008_outfile_0008",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000008_in
	mDiffFit_00000008_in["step_name"] = "mDiffFit_00000008"
	mDiffFit_00000008_out = _shell(mDiffFit_00000008_in, context, env)

	# Step ID:    mDiffFit_00000009
	mDiffFit_00000009_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000003_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000009 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000009_outfile_0009\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000001_outfile_0001\"]'",
		"output_filenames": [
			"mDiffFit_00000009_outfile_0009",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000009_in
	mDiffFit_00000009_in["step_name"] = "mDiffFit_00000009"
	mDiffFit_00000009_out = _shell(mDiffFit_00000009_in, context, env)

	# Step ID:    mDiffFit_00000012
	mDiffFit_00000012_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000003_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000012 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000012_outfile_0012\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000012_outfile_0012",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000012_in
	mDiffFit_00000012_in["step_name"] = "mDiffFit_00000012"
	mDiffFit_00000012_out = _shell(mDiffFit_00000012_in, context, env)

	# Step ID:    mDiffFit_00000013
	mDiffFit_00000013_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000004_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000013 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000013_outfile_0013\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000004_outfile_0004\"]'",
		"output_filenames": [
			"mDiffFit_00000013_outfile_0013",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000013_in
	mDiffFit_00000013_in["step_name"] = "mDiffFit_00000013"
	mDiffFit_00000013_out = _shell(mDiffFit_00000013_in, context, env)

	# Step ID:    mDiffFit_00000017
	mDiffFit_00000017_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000004_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000017 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000017_outfile_0017\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000004_outfile_0004\"]'",
		"output_filenames": [
			"mDiffFit_00000017_outfile_0017",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000017_in
	mDiffFit_00000017_in["step_name"] = "mDiffFit_00000017"
	mDiffFit_00000017_out = _shell(mDiffFit_00000017_in, context, env)

	# Step ID:    mDiffFit_00000014
	mDiffFit_00000014_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000005_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000014 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000014_outfile_0014\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000014_outfile_0014",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000014_in
	mDiffFit_00000014_in["step_name"] = "mDiffFit_00000014"
	mDiffFit_00000014_out = _shell(mDiffFit_00000014_in, context, env)

	# Step ID:    mDiffFit_00000018
	mDiffFit_00000018_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000005_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000018 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000018_outfile_0018\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mDiffFit_00000018_outfile_0018",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000018_in
	mDiffFit_00000018_in["step_name"] = "mDiffFit_00000018"
	mDiffFit_00000018_out = _shell(mDiffFit_00000018_in, context, env)

	# Step ID:    mDiffFit_00000021
	mDiffFit_00000021_in = {
		"input_files": merge_flattened(mProject_00000004_out["output_files"], mProject_00000005_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000021 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000021_outfile_0021\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000004_outfile_0004\"]'",
		"output_filenames": [
			"mDiffFit_00000021_outfile_0021",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000021_in
	mDiffFit_00000021_in["step_name"] = "mDiffFit_00000021"
	mDiffFit_00000021_out = _shell(mDiffFit_00000021_in, context, env)

	# Step ID:    mDiffFit_00000010
	mDiffFit_00000010_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000006_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000001_outfile_0001\"]'",
		"output_filenames": [
			"mDiffFit_00000010_outfile_0010",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000010_in
	mDiffFit_00000010_in["step_name"] = "mDiffFit_00000010"
	mDiffFit_00000010_out = _shell(mDiffFit_00000010_in, context, env)

	# Step ID:    mDiffFit_00000015
	mDiffFit_00000015_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000006_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000015 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000015_outfile_0015\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000015_outfile_0015",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000015_in
	mDiffFit_00000015_in["step_name"] = "mDiffFit_00000015"
	mDiffFit_00000015_out = _shell(mDiffFit_00000015_in, context, env)

	# Step ID:    mDiffFit_00000019
	mDiffFit_00000019_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000006_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000019 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000019_outfile_0019\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mDiffFit_00000019_outfile_0019",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000019_in
	mDiffFit_00000019_in["step_name"] = "mDiffFit_00000019"
	mDiffFit_00000019_out = _shell(mDiffFit_00000019_in, context, env)

	# Step ID:    mDiffFit_00000016
	mDiffFit_00000016_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000007_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000016 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000016_outfile_0016\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000007_outfile_0007\"]'",
		"output_filenames": [
			"mDiffFit_00000016_outfile_0016",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000016_in
	mDiffFit_00000016_in["step_name"] = "mDiffFit_00000016"
	mDiffFit_00000016_out = _shell(mDiffFit_00000016_in, context, env)

	# Step ID:    mDiffFit_00000020
	mDiffFit_00000020_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000007_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000020 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000020_outfile_0020\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000007_outfile_0007\"]'",
		"output_filenames": [
			"mDiffFit_00000020_outfile_0020",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000020_in
	mDiffFit_00000020_in["step_name"] = "mDiffFit_00000020"
	mDiffFit_00000020_out = _shell(mDiffFit_00000020_in, context, env)

	# Step ID:    mDiffFit_00000022
	mDiffFit_00000022_in = {
		"input_files": merge_flattened(mProject_00000006_out["output_files"], mProject_00000007_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000022 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000022_outfile_0022\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000007_outfile_0007\"]'",
		"output_filenames": [
			"mDiffFit_00000022_outfile_0022",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000022_in
	mDiffFit_00000022_in["step_name"] = "mDiffFit_00000022"
	mDiffFit_00000022_out = _shell(mDiffFit_00000022_in, context, env)

	# Step ID:    mDiffFit_00000042
	mDiffFit_00000042_in = {
		"input_files": merge_flattened(mProject_00000035_out["output_files"], mProject_00000037_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000042 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000042_outfile_0042\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000037_outfile_0037\"]'",
		"output_filenames": [
			"mDiffFit_00000042_outfile_0042",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000042_in
	mDiffFit_00000042_in["step_name"] = "mDiffFit_00000042"
	mDiffFit_00000042_out = _shell(mDiffFit_00000042_in, context, env)

	# Step ID:    mDiffFit_00000046
	mDiffFit_00000046_in = {
		"input_files": merge_flattened(mProject_00000036_out["output_files"], mProject_00000037_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000046 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000046_outfile_0046\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000036_outfile_0036\"]'",
		"output_filenames": [
			"mDiffFit_00000046_outfile_0046",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000046_in
	mDiffFit_00000046_in["step_name"] = "mDiffFit_00000046"
	mDiffFit_00000046_out = _shell(mDiffFit_00000046_in, context, env)

	# Step ID:    mDiffFit_00000047
	mDiffFit_00000047_in = {
		"input_files": merge_flattened(mProject_00000036_out["output_files"], mProject_00000038_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000047 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000047_outfile_0047\": 21276596}' --input-files '[\"mProject_00000038_outfile_0038\", \"mProject_00000036_outfile_0036\"]'",
		"output_filenames": [
			"mDiffFit_00000047_outfile_0047",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000047_in
	mDiffFit_00000047_in["step_name"] = "mDiffFit_00000047"
	mDiffFit_00000047_out = _shell(mDiffFit_00000047_in, context, env)

	# Step ID:    mDiffFit_00000049
	mDiffFit_00000049_in = {
		"input_files": merge_flattened(mProject_00000037_out["output_files"], mProject_00000038_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000049 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000049_outfile_0049\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000038_outfile_0038\"]'",
		"output_filenames": [
			"mDiffFit_00000049_outfile_0049",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000049_in
	mDiffFit_00000049_in["step_name"] = "mDiffFit_00000049"
	mDiffFit_00000049_out = _shell(mDiffFit_00000049_in, context, env)

	# Step ID:    mDiffFit_00000043
	mDiffFit_00000043_in = {
		"input_files": merge_flattened(mProject_00000035_out["output_files"], mProject_00000039_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mDiffFit_00000043_outfile_0043",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000043_in
	mDiffFit_00000043_in["step_name"] = "mDiffFit_00000043"
	mDiffFit_00000043_out = _shell(mDiffFit_00000043_in, context, env)

	# Step ID:    mDiffFit_00000050
	mDiffFit_00000050_in = {
		"input_files": merge_flattened(mProject_00000037_out["output_files"], mProject_00000039_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000050 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000050_outfile_0050\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000039_outfile_0039\"]'",
		"output_filenames": [
			"mDiffFit_00000050_outfile_0050",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000050_in
	mDiffFit_00000050_in["step_name"] = "mDiffFit_00000050"
	mDiffFit_00000050_out = _shell(mDiffFit_00000050_in, context, env)

	# Step ID:    mDiffFit_00000044
	mDiffFit_00000044_in = {
		"input_files": merge_flattened(mProject_00000035_out["output_files"], mProject_00000040_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mDiffFit_00000044_outfile_0044",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000044_in
	mDiffFit_00000044_in["step_name"] = "mDiffFit_00000044"
	mDiffFit_00000044_out = _shell(mDiffFit_00000044_in, context, env)

	# Step ID:    mDiffFit_00000051
	mDiffFit_00000051_in = {
		"input_files": merge_flattened(mProject_00000037_out["output_files"], mProject_00000040_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000051 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000051_outfile_0051\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mDiffFit_00000051_outfile_0051",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000051_in
	mDiffFit_00000051_in["step_name"] = "mDiffFit_00000051"
	mDiffFit_00000051_out = _shell(mDiffFit_00000051_in, context, env)

	# Step ID:    mDiffFit_00000054
	mDiffFit_00000054_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mProject_00000040_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000054 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000054_outfile_0054\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mDiffFit_00000054_outfile_0054",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000054_in
	mDiffFit_00000054_in["step_name"] = "mDiffFit_00000054"
	mDiffFit_00000054_out = _shell(mDiffFit_00000054_in, context, env)

	# Step ID:    mDiffFit_00000045
	mDiffFit_00000045_in = {
		"input_files": merge_flattened(mProject_00000035_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mDiffFit_00000045_outfile_0045",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000045_in
	mDiffFit_00000045_in["step_name"] = "mDiffFit_00000045"
	mDiffFit_00000045_out = _shell(mDiffFit_00000045_in, context, env)

	# Step ID:    mDiffFit_00000048
	mDiffFit_00000048_in = {
		"input_files": merge_flattened(mProject_00000036_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000048 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000048_outfile_0048\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000036_outfile_0036\"]'",
		"output_filenames": [
			"mDiffFit_00000048_outfile_0048",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000048_in
	mDiffFit_00000048_in["step_name"] = "mDiffFit_00000048"
	mDiffFit_00000048_out = _shell(mDiffFit_00000048_in, context, env)

	# Step ID:    mDiffFit_00000052
	mDiffFit_00000052_in = {
		"input_files": merge_flattened(mProject_00000037_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000052 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000052_outfile_0052\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mDiffFit_00000052_outfile_0052",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000052_in
	mDiffFit_00000052_in["step_name"] = "mDiffFit_00000052"
	mDiffFit_00000052_out = _shell(mDiffFit_00000052_in, context, env)

	# Step ID:    mDiffFit_00000053
	mDiffFit_00000053_in = {
		"input_files": merge_flattened(mProject_00000038_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000053 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000053_outfile_0053\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000038_outfile_0038\"]'",
		"output_filenames": [
			"mDiffFit_00000053_outfile_0053",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000053_in
	mDiffFit_00000053_in["step_name"] = "mDiffFit_00000053"
	mDiffFit_00000053_out = _shell(mDiffFit_00000053_in, context, env)

	# Step ID:    mDiffFit_00000055
	mDiffFit_00000055_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000055 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000055_outfile_0055\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000041_outfile_0041\"]'",
		"output_filenames": [
			"mDiffFit_00000055_outfile_0055",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000055_in
	mDiffFit_00000055_in["step_name"] = "mDiffFit_00000055"
	mDiffFit_00000055_out = _shell(mDiffFit_00000055_in, context, env)

	# Step ID:    mDiffFit_00000056
	mDiffFit_00000056_in = {
		"input_files": merge_flattened(mProject_00000040_out["output_files"], mProject_00000041_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000056 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000056_outfile_0056\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mDiffFit_00000056_outfile_0056",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000056_in
	mDiffFit_00000056_in["step_name"] = "mDiffFit_00000056"
	mDiffFit_00000056_out = _shell(mDiffFit_00000056_in, context, env)

	# Step ID:    mDiffFit_00000081
	mDiffFit_00000081_in = {
		"input_files": merge_flattened(mProject_00000071_out["output_files"], mProject_00000072_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000081 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000081_outfile_0081\": 21276596}' --input-files '[\"mProject_00000072_outfile_0072\", \"mProject_00000071_outfile_0071\"]'",
		"output_filenames": [
			"mDiffFit_00000081_outfile_0081",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000081_in
	mDiffFit_00000081_in["step_name"] = "mDiffFit_00000081"
	mDiffFit_00000081_out = _shell(mDiffFit_00000081_in, context, env)

	# Step ID:    mDiffFit_00000077
	mDiffFit_00000077_in = {
		"input_files": merge_flattened(mProject_00000069_out["output_files"], mProject_00000073_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000077 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000077_outfile_0077\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000069_outfile_0069\"]'",
		"output_filenames": [
			"mDiffFit_00000077_outfile_0077",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000077_in
	mDiffFit_00000077_in["step_name"] = "mDiffFit_00000077"
	mDiffFit_00000077_out = _shell(mDiffFit_00000077_in, context, env)

	# Step ID:    mDiffFit_00000079
	mDiffFit_00000079_in = {
		"input_files": merge_flattened(mProject_00000070_out["output_files"], mProject_00000073_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000079 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000079_outfile_0079\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000079_outfile_0079",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000079_in
	mDiffFit_00000079_in["step_name"] = "mDiffFit_00000079"
	mDiffFit_00000079_out = _shell(mDiffFit_00000079_in, context, env)

	# Step ID:    mDiffFit_00000082
	mDiffFit_00000082_in = {
		"input_files": merge_flattened(mProject_00000071_out["output_files"], mProject_00000073_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000082 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000082_outfile_0082\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000071_outfile_0071\"]'",
		"output_filenames": [
			"mDiffFit_00000082_outfile_0082",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000082_in
	mDiffFit_00000082_in["step_name"] = "mDiffFit_00000082"
	mDiffFit_00000082_out = _shell(mDiffFit_00000082_in, context, env)

	# Step ID:    mDiffFit_00000085
	mDiffFit_00000085_in = {
		"input_files": merge_flattened(mProject_00000072_out["output_files"], mProject_00000073_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000085 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000085_outfile_0085\": 21276596}' --input-files '[\"mProject_00000072_outfile_0072\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000085_outfile_0085",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000085_in
	mDiffFit_00000085_in["step_name"] = "mDiffFit_00000085"
	mDiffFit_00000085_out = _shell(mDiffFit_00000085_in, context, env)

	# Step ID:    mDiffFit_00000083
	mDiffFit_00000083_in = {
		"input_files": merge_flattened(mProject_00000071_out["output_files"], mProject_00000074_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000083 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000083_outfile_0083\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000071_outfile_0071\"]'",
		"output_filenames": [
			"mDiffFit_00000083_outfile_0083",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000083_in
	mDiffFit_00000083_in["step_name"] = "mDiffFit_00000083"
	mDiffFit_00000083_out = _shell(mDiffFit_00000083_in, context, env)

	# Step ID:    mDiffFit_00000086
	mDiffFit_00000086_in = {
		"input_files": merge_flattened(mProject_00000072_out["output_files"], mProject_00000074_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000086 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000086_outfile_0086\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000072_outfile_0072\"]'",
		"output_filenames": [
			"mDiffFit_00000086_outfile_0086",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000086_in
	mDiffFit_00000086_in["step_name"] = "mDiffFit_00000086"
	mDiffFit_00000086_out = _shell(mDiffFit_00000086_in, context, env)

	# Step ID:    mDiffFit_00000088
	mDiffFit_00000088_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000074_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000088 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000088_outfile_0088\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000088_outfile_0088",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000088_in
	mDiffFit_00000088_in["step_name"] = "mDiffFit_00000088"
	mDiffFit_00000088_out = _shell(mDiffFit_00000088_in, context, env)

	# Step ID:    mDiffFit_00000078
	mDiffFit_00000078_in = {
		"input_files": merge_flattened(mProject_00000069_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000078 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000078_outfile_0078\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000069_outfile_0069\"]'",
		"output_filenames": [
			"mDiffFit_00000078_outfile_0078",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000078_in
	mDiffFit_00000078_in["step_name"] = "mDiffFit_00000078"
	mDiffFit_00000078_out = _shell(mDiffFit_00000078_in, context, env)

	# Step ID:    mDiffFit_00000080
	mDiffFit_00000080_in = {
		"input_files": merge_flattened(mProject_00000070_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000080 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000080_outfile_0080\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000070_outfile_0070\"]'",
		"output_filenames": [
			"mDiffFit_00000080_outfile_0080",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000080_in
	mDiffFit_00000080_in["step_name"] = "mDiffFit_00000080"
	mDiffFit_00000080_out = _shell(mDiffFit_00000080_in, context, env)

	# Step ID:    mDiffFit_00000084
	mDiffFit_00000084_in = {
		"input_files": merge_flattened(mProject_00000071_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000084 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000084_outfile_0084\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000071_outfile_0071\"]'",
		"output_filenames": [
			"mDiffFit_00000084_outfile_0084",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000084_in
	mDiffFit_00000084_in["step_name"] = "mDiffFit_00000084"
	mDiffFit_00000084_out = _shell(mDiffFit_00000084_in, context, env)

	# Step ID:    mDiffFit_00000087
	mDiffFit_00000087_in = {
		"input_files": merge_flattened(mProject_00000072_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000087 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000087_outfile_0087\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000072_outfile_0072\"]'",
		"output_filenames": [
			"mDiffFit_00000087_outfile_0087",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000087_in
	mDiffFit_00000087_in["step_name"] = "mDiffFit_00000087"
	mDiffFit_00000087_out = _shell(mDiffFit_00000087_in, context, env)

	# Step ID:    mDiffFit_00000089
	mDiffFit_00000089_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000089 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000089_outfile_0089\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000089_outfile_0089",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000089_in
	mDiffFit_00000089_in["step_name"] = "mDiffFit_00000089"
	mDiffFit_00000089_out = _shell(mDiffFit_00000089_in, context, env)

	# Step ID:    mDiffFit_00000090
	mDiffFit_00000090_in = {
		"input_files": merge_flattened(mProject_00000074_out["output_files"], mProject_00000075_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000090 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000090_outfile_0090\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000075_outfile_0075\"]'",
		"output_filenames": [
			"mDiffFit_00000090_outfile_0090",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000090_in
	mDiffFit_00000090_in["step_name"] = "mDiffFit_00000090"
	mDiffFit_00000090_out = _shell(mDiffFit_00000090_in, context, env)

	# Step ID:    mDiffFit_00000134
	mDiffFit_00000134_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000110_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000134 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000134_outfile_0134\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000110_outfile_0110\"]'",
		"output_filenames": [
			"mDiffFit_00000134_outfile_0134",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000134_in
	mDiffFit_00000134_in["step_name"] = "mDiffFit_00000134"
	mDiffFit_00000134_out = _shell(mDiffFit_00000134_in, context, env)

	# Step ID:    mDiffFit_00000132
	mDiffFit_00000132_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000114_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000132 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000132_outfile_0132\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000114_outfile_0114\"]'",
		"output_filenames": [
			"mDiffFit_00000132_outfile_0132",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000132_in
	mDiffFit_00000132_in["step_name"] = "mDiffFit_00000132"
	mDiffFit_00000132_out = _shell(mDiffFit_00000132_in, context, env)

	# Step ID:    mDiffFit_00000118
	mDiffFit_00000118_in = {
		"input_files": merge_flattened(mProject_00000110_out["output_files"], mProject_00000114_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000118 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000118_outfile_0118\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mProject_00000114_outfile_0114\"]'",
		"output_filenames": [
			"mDiffFit_00000118_outfile_0118",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000118_in
	mDiffFit_00000118_in["step_name"] = "mDiffFit_00000118"
	mDiffFit_00000118_out = _shell(mDiffFit_00000118_in, context, env)

	# Step ID:    mDiffFit_00000129
	mDiffFit_00000129_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000121_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000129 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000129_outfile_0129\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000121_outfile_0121\"]'",
		"output_filenames": [
			"mDiffFit_00000129_outfile_0129",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000129_in
	mDiffFit_00000129_in["step_name"] = "mDiffFit_00000129"
	mDiffFit_00000129_out = _shell(mDiffFit_00000129_in, context, env)

	# Step ID:    mDiffFit_00000112
	mDiffFit_00000112_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000130_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000112 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000112_outfile_0112\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000130_outfile_0130\"]'",
		"output_filenames": [
			"mDiffFit_00000112_outfile_0112",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000112_in
	mDiffFit_00000112_in["step_name"] = "mDiffFit_00000112"
	mDiffFit_00000112_out = _shell(mDiffFit_00000112_in, context, env)

	# Step ID:    mDiffFit_00000125
	mDiffFit_00000125_in = {
		"input_files": merge_flattened(mProject_00000121_out["output_files"], mProject_00000130_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000125 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000125_outfile_0125\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000121_outfile_0121\"]'",
		"output_filenames": [
			"mDiffFit_00000125_outfile_0125",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000125_in
	mDiffFit_00000125_in["step_name"] = "mDiffFit_00000125"
	mDiffFit_00000125_out = _shell(mDiffFit_00000125_in, context, env)

	# Step ID:    mDiffFit_00000104
	mDiffFit_00000104_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000104 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000104_outfile_0104\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000133_outfile_0133\"]'",
		"output_filenames": [
			"mDiffFit_00000104_outfile_0104",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000104_in
	mDiffFit_00000104_in["step_name"] = "mDiffFit_00000104"
	mDiffFit_00000104_out = _shell(mDiffFit_00000104_in, context, env)

	# Step ID:    mDiffFit_00000116
	mDiffFit_00000116_in = {
		"input_files": merge_flattened(mProject_00000110_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000116 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000116_outfile_0116\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mProject_00000133_outfile_0133\"]'",
		"output_filenames": [
			"mDiffFit_00000116_outfile_0116",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000116_in
	mDiffFit_00000116_in["step_name"] = "mDiffFit_00000116"
	mDiffFit_00000116_out = _shell(mDiffFit_00000116_in, context, env)

	# Step ID:    mDiffFit_00000109
	mDiffFit_00000109_in = {
		"input_files": merge_flattened(mProject_00000114_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000109 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000109_outfile_0109\": 21276596}' --input-files '[\"mProject_00000114_outfile_0114\", \"mProject_00000133_outfile_0133\"]'",
		"output_filenames": [
			"mDiffFit_00000109_outfile_0109",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000109_in
	mDiffFit_00000109_in["step_name"] = "mDiffFit_00000109"
	mDiffFit_00000109_out = _shell(mDiffFit_00000109_in, context, env)

	# Step ID:    mDiffFit_00000122
	mDiffFit_00000122_in = {
		"input_files": merge_flattened(mProject_00000121_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000122 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000122_outfile_0122\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000133_outfile_0133\"]'",
		"output_filenames": [
			"mDiffFit_00000122_outfile_0122",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000122_in
	mDiffFit_00000122_in["step_name"] = "mDiffFit_00000122"
	mDiffFit_00000122_out = _shell(mDiffFit_00000122_in, context, env)

	# Step ID:    mDiffFit_00000131
	mDiffFit_00000131_in = {
		"input_files": merge_flattened(mProject_00000130_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000131 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000131_outfile_0131\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000133_outfile_0133\"]'",
		"output_filenames": [
			"mDiffFit_00000131_outfile_0131",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000131_in
	mDiffFit_00000131_in["step_name"] = "mDiffFit_00000131"
	mDiffFit_00000131_out = _shell(mDiffFit_00000131_in, context, env)

	# Step ID:    mDiffFit_00000111
	mDiffFit_00000111_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mProject_00000136_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000111 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000111_outfile_0111\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000136_outfile_0136\"]'",
		"output_filenames": [
			"mDiffFit_00000111_outfile_0111",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000111_in
	mDiffFit_00000111_in["step_name"] = "mDiffFit_00000111"
	mDiffFit_00000111_out = _shell(mDiffFit_00000111_in, context, env)

	# Step ID:    mDiffFit_00000106
	mDiffFit_00000106_in = {
		"input_files": merge_flattened(mProject_00000121_out["output_files"], mProject_00000136_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000106 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000106_outfile_0106\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000136_outfile_0136\"]'",
		"output_filenames": [
			"mDiffFit_00000106_outfile_0106",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000106_in
	mDiffFit_00000106_in["step_name"] = "mDiffFit_00000106"
	mDiffFit_00000106_out = _shell(mDiffFit_00000106_in, context, env)

	# Step ID:    mDiffFit_00000126
	mDiffFit_00000126_in = {
		"input_files": merge_flattened(mProject_00000130_out["output_files"], mProject_00000136_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000126 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000126_outfile_0126\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000136_outfile_0136\"]'",
		"output_filenames": [
			"mDiffFit_00000126_outfile_0126",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000126_in
	mDiffFit_00000126_in["step_name"] = "mDiffFit_00000126"
	mDiffFit_00000126_out = _shell(mDiffFit_00000126_in, context, env)

	# Step ID:    mDiffFit_00000117
	mDiffFit_00000117_in = {
		"input_files": merge_flattened(mProject_00000133_out["output_files"], mProject_00000136_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000117 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000117_outfile_0117\": 21276596}' --input-files '[\"mProject_00000133_outfile_0133\", \"mProject_00000136_outfile_0136\"]'",
		"output_filenames": [
			"mDiffFit_00000117_outfile_0117",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000117_in
	mDiffFit_00000117_in["step_name"] = "mDiffFit_00000117"
	mDiffFit_00000117_out = _shell(mDiffFit_00000117_in, context, env)

	# Step ID:    mDiffFit_00000168
	mDiffFit_00000168_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000144_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000168 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000168_outfile_0168\": 21276596}' --input-files '[\"mProject_00000144_outfile_0144\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mDiffFit_00000168_outfile_0168",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000168_in
	mDiffFit_00000168_in["step_name"] = "mDiffFit_00000168"
	mDiffFit_00000168_out = _shell(mDiffFit_00000168_in, context, env)

	# Step ID:    mDiffFit_00000166
	mDiffFit_00000166_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000148_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000166 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000166_outfile_0166\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mDiffFit_00000166_outfile_0166",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000166_in
	mDiffFit_00000166_in["step_name"] = "mDiffFit_00000166"
	mDiffFit_00000166_out = _shell(mDiffFit_00000166_in, context, env)

	# Step ID:    mDiffFit_00000152
	mDiffFit_00000152_in = {
		"input_files": merge_flattened(mProject_00000144_out["output_files"], mProject_00000148_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000152 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000152_outfile_0152\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000144_outfile_0144\"]'",
		"output_filenames": [
			"mDiffFit_00000152_outfile_0152",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000152_in
	mDiffFit_00000152_in["step_name"] = "mDiffFit_00000152"
	mDiffFit_00000152_out = _shell(mDiffFit_00000152_in, context, env)

	# Step ID:    mDiffFit_00000163
	mDiffFit_00000163_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000155_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000163 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000163_outfile_0163\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mDiffFit_00000163_outfile_0163",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000163_in
	mDiffFit_00000163_in["step_name"] = "mDiffFit_00000163"
	mDiffFit_00000163_out = _shell(mDiffFit_00000163_in, context, env)

	# Step ID:    mDiffFit_00000146
	mDiffFit_00000146_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000164_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000146 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000146_outfile_0146\": 21276596}' --input-files '[\"mProject_00000139_outfile_0139\", \"mProject_00000164_outfile_0164\"]'",
		"output_filenames": [
			"mDiffFit_00000146_outfile_0146",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000146_in
	mDiffFit_00000146_in["step_name"] = "mDiffFit_00000146"
	mDiffFit_00000146_out = _shell(mDiffFit_00000146_in, context, env)

	# Step ID:    mDiffFit_00000159
	mDiffFit_00000159_in = {
		"input_files": merge_flattened(mProject_00000155_out["output_files"], mProject_00000164_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000159 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000159_outfile_0159\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000164_outfile_0164\"]'",
		"output_filenames": [
			"mDiffFit_00000159_outfile_0159",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000159_in
	mDiffFit_00000159_in["step_name"] = "mDiffFit_00000159"
	mDiffFit_00000159_out = _shell(mDiffFit_00000159_in, context, env)

	# Step ID:    mDiffFit_00000138
	mDiffFit_00000138_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000138 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000138_outfile_0138\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mDiffFit_00000138_outfile_0138",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000138_in
	mDiffFit_00000138_in["step_name"] = "mDiffFit_00000138"
	mDiffFit_00000138_out = _shell(mDiffFit_00000138_in, context, env)

	# Step ID:    mDiffFit_00000150
	mDiffFit_00000150_in = {
		"input_files": merge_flattened(mProject_00000144_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000150 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000150_outfile_0150\": 21276596}' --input-files '[\"mProject_00000144_outfile_0144\", \"mProject_00000167_outfile_0167\"]'",
		"output_filenames": [
			"mDiffFit_00000150_outfile_0150",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000150_in
	mDiffFit_00000150_in["step_name"] = "mDiffFit_00000150"
	mDiffFit_00000150_out = _shell(mDiffFit_00000150_in, context, env)

	# Step ID:    mDiffFit_00000143
	mDiffFit_00000143_in = {
		"input_files": merge_flattened(mProject_00000148_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000143 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000143_outfile_0143\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000167_outfile_0167\"]'",
		"output_filenames": [
			"mDiffFit_00000143_outfile_0143",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000143_in
	mDiffFit_00000143_in["step_name"] = "mDiffFit_00000143"
	mDiffFit_00000143_out = _shell(mDiffFit_00000143_in, context, env)

	# Step ID:    mDiffFit_00000156
	mDiffFit_00000156_in = {
		"input_files": merge_flattened(mProject_00000155_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000156 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000156_outfile_0156\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000167_outfile_0167\"]'",
		"output_filenames": [
			"mDiffFit_00000156_outfile_0156",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000156_in
	mDiffFit_00000156_in["step_name"] = "mDiffFit_00000156"
	mDiffFit_00000156_out = _shell(mDiffFit_00000156_in, context, env)

	# Step ID:    mDiffFit_00000165
	mDiffFit_00000165_in = {
		"input_files": merge_flattened(mProject_00000164_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000165 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000165_outfile_0165\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000164_outfile_0164\"]'",
		"output_filenames": [
			"mDiffFit_00000165_outfile_0165",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000165_in
	mDiffFit_00000165_in["step_name"] = "mDiffFit_00000165"
	mDiffFit_00000165_out = _shell(mDiffFit_00000165_in, context, env)

	# Step ID:    mDiffFit_00000145
	mDiffFit_00000145_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mProject_00000170_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000145 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000145_outfile_0145\": 21276596}' --input-files '[\"mProject_00000170_outfile_0170\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mDiffFit_00000145_outfile_0145",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000145_in
	mDiffFit_00000145_in["step_name"] = "mDiffFit_00000145"
	mDiffFit_00000145_out = _shell(mDiffFit_00000145_in, context, env)

	# Step ID:    mDiffFit_00000140
	mDiffFit_00000140_in = {
		"input_files": merge_flattened(mProject_00000155_out["output_files"], mProject_00000170_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000140 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000140_outfile_0140\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000170_outfile_0170\"]'",
		"output_filenames": [
			"mDiffFit_00000140_outfile_0140",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000140_in
	mDiffFit_00000140_in["step_name"] = "mDiffFit_00000140"
	mDiffFit_00000140_out = _shell(mDiffFit_00000140_in, context, env)

	# Step ID:    mDiffFit_00000160
	mDiffFit_00000160_in = {
		"input_files": merge_flattened(mProject_00000164_out["output_files"], mProject_00000170_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000160 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000160_outfile_0160\": 21276596}' --input-files '[\"mProject_00000170_outfile_0170\", \"mProject_00000164_outfile_0164\"]'",
		"output_filenames": [
			"mDiffFit_00000160_outfile_0160",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000160_in
	mDiffFit_00000160_in["step_name"] = "mDiffFit_00000160"
	mDiffFit_00000160_out = _shell(mDiffFit_00000160_in, context, env)

	# Step ID:    mDiffFit_00000151
	mDiffFit_00000151_in = {
		"input_files": merge_flattened(mProject_00000167_out["output_files"], mProject_00000170_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000151 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000151_outfile_0151\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000170_outfile_0170\"]'",
		"output_filenames": [
			"mDiffFit_00000151_outfile_0151",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000151_in
	mDiffFit_00000151_in["step_name"] = "mDiffFit_00000151"
	mDiffFit_00000151_out = _shell(mDiffFit_00000151_in, context, env)

	# Step ID:    mDiffFit_00000182
	mDiffFit_00000182_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000175_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000182 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000182_outfile_0182\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000175_outfile_0175\"]'",
		"output_filenames": [
			"mDiffFit_00000182_outfile_0182",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000182_in
	mDiffFit_00000182_in["step_name"] = "mDiffFit_00000182"
	mDiffFit_00000182_out = _shell(mDiffFit_00000182_in, context, env)

	# Step ID:    mDiffFit_00000184
	mDiffFit_00000184_in = {
		"input_files": merge_flattened(mProject_00000075_out["output_files"], mProject_00000175_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000184 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000184_outfile_0184\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000175_outfile_0175\"]'",
		"output_filenames": [
			"mDiffFit_00000184_outfile_0184",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000184_in
	mDiffFit_00000184_in["step_name"] = "mDiffFit_00000184"
	mDiffFit_00000184_out = _shell(mDiffFit_00000184_in, context, env)

	# Step ID:    mDiffFit_00000186
	mDiffFit_00000186_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000179_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000186 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000186_outfile_0186\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000186_outfile_0186",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000186_in
	mDiffFit_00000186_in["step_name"] = "mDiffFit_00000186"
	mDiffFit_00000186_out = _shell(mDiffFit_00000186_in, context, env)

	# Step ID:    mDiffFit_00000177
	mDiffFit_00000177_in = {
		"input_files": merge_flattened(mProject_00000075_out["output_files"], mProject_00000179_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000177 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000177_outfile_0177\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000179_outfile_0179\"]'",
		"output_filenames": [
			"mDiffFit_00000177_outfile_0177",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000177_in
	mDiffFit_00000177_in["step_name"] = "mDiffFit_00000177"
	mDiffFit_00000177_out = _shell(mDiffFit_00000177_in, context, env)

	# Step ID:    mDiffFit_00000178
	mDiffFit_00000178_in = {
		"input_files": merge_flattened(mProject_00000175_out["output_files"], mProject_00000179_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000178 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000178_outfile_0178\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000175_outfile_0175\"]'",
		"output_filenames": [
			"mDiffFit_00000178_outfile_0178",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000178_in
	mDiffFit_00000178_in["step_name"] = "mDiffFit_00000178"
	mDiffFit_00000178_out = _shell(mDiffFit_00000178_in, context, env)

	# Step ID:    mDiffFit_00000176
	mDiffFit_00000176_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000180_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000176 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000176_outfile_0176\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000180_outfile_0180\"]'",
		"output_filenames": [
			"mDiffFit_00000176_outfile_0176",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000176_in
	mDiffFit_00000176_in["step_name"] = "mDiffFit_00000176"
	mDiffFit_00000176_out = _shell(mDiffFit_00000176_in, context, env)

	# Step ID:    mDiffFit_00000172
	mDiffFit_00000172_in = {
		"input_files": merge_flattened(mProject_00000075_out["output_files"], mProject_00000180_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000172 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000172_outfile_0172\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000180_outfile_0180\"]'",
		"output_filenames": [
			"mDiffFit_00000172_outfile_0172",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000172_in
	mDiffFit_00000172_in["step_name"] = "mDiffFit_00000172"
	mDiffFit_00000172_out = _shell(mDiffFit_00000172_in, context, env)

	# Step ID:    mDiffFit_00000185
	mDiffFit_00000185_in = {
		"input_files": merge_flattened(mProject_00000175_out["output_files"], mProject_00000180_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000185 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000185_outfile_0185\": 21276596}' --input-files '[\"mProject_00000180_outfile_0180\", \"mProject_00000175_outfile_0175\"]'",
		"output_filenames": [
			"mDiffFit_00000185_outfile_0185",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000185_in
	mDiffFit_00000185_in["step_name"] = "mDiffFit_00000185"
	mDiffFit_00000185_out = _shell(mDiffFit_00000185_in, context, env)

	# Step ID:    mDiffFit_00000181
	mDiffFit_00000181_in = {
		"input_files": merge_flattened(mProject_00000179_out["output_files"], mProject_00000180_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000181 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000181_outfile_0181\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000180_outfile_0180\"]'",
		"output_filenames": [
			"mDiffFit_00000181_outfile_0181",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000181_in
	mDiffFit_00000181_in["step_name"] = "mDiffFit_00000181"
	mDiffFit_00000181_out = _shell(mDiffFit_00000181_in, context, env)

	# Step ID:    mDiffFit_00000011
	mDiffFit_00000011_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mProject_00000007_out["output_files"], mProject_00000188_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000011 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000011_outfile_0011\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000001_outfile_0001\", \"mProject_00000007_outfile_0007\"]'",
		"output_filenames": [
			"mDiffFit_00000011_outfile_0011",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000011_in
	mDiffFit_00000011_in["step_name"] = "mDiffFit_00000011"
	mDiffFit_00000011_out = _shell(mDiffFit_00000011_in, context, env)

	# Step ID:    mDiffFit_00000190
	mDiffFit_00000190_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mProject_00000188_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000190 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000190_outfile_0190\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000002_outfile_0002\"]'",
		"output_filenames": [
			"mDiffFit_00000190_outfile_0190",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000190_in
	mDiffFit_00000190_in["step_name"] = "mDiffFit_00000190"
	mDiffFit_00000190_out = _shell(mDiffFit_00000190_in, context, env)

	# Step ID:    mDiffFit_00000189
	mDiffFit_00000189_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mProject_00000188_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000189 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000189_outfile_0189\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000003_outfile_0003\"]'",
		"output_filenames": [
			"mDiffFit_00000189_outfile_0189",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000189_in
	mDiffFit_00000189_in["step_name"] = "mDiffFit_00000189"
	mDiffFit_00000189_out = _shell(mDiffFit_00000189_in, context, env)

	# Step ID:    mDiffFit_00000187
	mDiffFit_00000187_in = {
		"input_files": merge_flattened(mProject_00000006_out["output_files"], mProject_00000188_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000187 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000187_outfile_0187\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000188_outfile_0188\"]'",
		"output_filenames": [
			"mDiffFit_00000187_outfile_0187",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000187_in
	mDiffFit_00000187_in["step_name"] = "mDiffFit_00000187"
	mDiffFit_00000187_out = _shell(mDiffFit_00000187_in, context, env)

	# Step ID:    mDiffFit_00000076
	mDiffFit_00000076_in = {
		"input_files": merge_flattened(mProject_00000069_out["output_files"], mProject_00000070_out["output_files"], mProject_00000194_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000076 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000076_outfile_0076\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mProject_00000194_outfile_0194\", \"mProject_00000069_outfile_0069\"]'",
		"output_filenames": [
			"mDiffFit_00000076_outfile_0076",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000076_in
	mDiffFit_00000076_in["step_name"] = "mDiffFit_00000076"
	mDiffFit_00000076_out = _shell(mDiffFit_00000076_in, context, env)

	# Step ID:    mDiffFit_00000193
	mDiffFit_00000193_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mProject_00000194_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000193 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000193_outfile_0193\": 21276596}' --input-files '[\"mProject_00000194_outfile_0194\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mDiffFit_00000193_outfile_0193",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000193_in
	mDiffFit_00000193_in["step_name"] = "mDiffFit_00000193"
	mDiffFit_00000193_out = _shell(mDiffFit_00000193_in, context, env)

	# Step ID:    mDiffFit_00000195
	mDiffFit_00000195_in = {
		"input_files": merge_flattened(mProject_00000075_out["output_files"], mProject_00000194_out["output_files"]),
		"command": "wfbench --name mDiffFit_00000195 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000195_outfile_0195\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000194_outfile_0194\"]'",
		"output_filenames": [
			"mDiffFit_00000195_outfile_0195",
		],
	}
	wf_context["inputs"] = inputs | mDiffFit_00000195_in
	mDiffFit_00000195_in["step_name"] = "mDiffFit_00000195"
	mDiffFit_00000195_out = _shell(mDiffFit_00000195_in, context, env)

	# Step ID:    mConcatFit_00000057
	mConcatFit_00000057_in = {
		"input_files": merge_flattened(mDiffFit_00000042_out["output_files"], mDiffFit_00000043_out["output_files"], mDiffFit_00000044_out["output_files"], mDiffFit_00000045_out["output_files"], mDiffFit_00000046_out["output_files"], mDiffFit_00000047_out["output_files"], mDiffFit_00000048_out["output_files"], mDiffFit_00000049_out["output_files"], mDiffFit_00000050_out["output_files"], mDiffFit_00000051_out["output_files"], mDiffFit_00000052_out["output_files"], mDiffFit_00000053_out["output_files"], mDiffFit_00000054_out["output_files"], mDiffFit_00000055_out["output_files"], mDiffFit_00000056_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000057 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000057_outfile_0057\": 21276596}' --input-files '[\"mDiffFit_00000055_outfile_0055\", \"mDiffFit_00000046_outfile_0046\", \"mDiffFit_00000048_outfile_0048\", \"mDiffFit_00000042_outfile_0042\", \"mDiffFit_00000053_outfile_0053\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000056_outfile_0056\", \"mDiffFit_00000054_outfile_0054\", \"mDiffFit_00000049_outfile_0049\", \"mDiffFit_00000047_outfile_0047\", \"mDiffFit_00000052_outfile_0052\", \"mDiffFit_00000051_outfile_0051\", \"mDiffFit_00000050_outfile_0050\", \"mDiffFit_00000045_outfile_0045\", \"mDiffFit_00000043_outfile_0043\"]'",
		"output_filenames": [
			"mConcatFit_00000057_outfile_0057",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000057_in
	mConcatFit_00000057_in["step_name"] = "mConcatFit_00000057"
	mConcatFit_00000057_out = _shell(mConcatFit_00000057_in, context, env)

	# Step ID:    mConcatFit_00000113
	mConcatFit_00000113_in = {
		"input_files": merge_flattened(mDiffFit_00000104_out["output_files"], mDiffFit_00000106_out["output_files"], mDiffFit_00000109_out["output_files"], mDiffFit_00000111_out["output_files"], mDiffFit_00000112_out["output_files"], mDiffFit_00000116_out["output_files"], mDiffFit_00000117_out["output_files"], mDiffFit_00000118_out["output_files"], mDiffFit_00000122_out["output_files"], mDiffFit_00000125_out["output_files"], mDiffFit_00000126_out["output_files"], mDiffFit_00000129_out["output_files"], mDiffFit_00000131_out["output_files"], mDiffFit_00000132_out["output_files"], mDiffFit_00000134_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000113 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000113_outfile_0113\": 21276596}' --input-files '[\"mDiffFit_00000109_outfile_0109\", \"mDiffFit_00000126_outfile_0126\", \"mDiffFit_00000106_outfile_0106\", \"mDiffFit_00000116_outfile_0116\", \"mDiffFit_00000125_outfile_0125\", \"mDiffFit_00000111_outfile_0111\", \"mDiffFit_00000118_outfile_0118\", \"mDiffFit_00000122_outfile_0122\", \"mDiffFit_00000104_outfile_0104\", \"mDiffFit_00000132_outfile_0132\", \"mDiffFit_00000131_outfile_0131\", \"mDiffFit_00000134_outfile_0134\", \"mDiffFit_00000129_outfile_0129\", \"mDiffFit_00000112_outfile_0112\", \"mDiffFit_00000117_outfile_0117\"]'",
		"output_filenames": [
			"mConcatFit_00000113_outfile_0113",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000113_in
	mConcatFit_00000113_in["step_name"] = "mConcatFit_00000113"
	mConcatFit_00000113_out = _shell(mConcatFit_00000113_in, context, env)

	# Step ID:    mConcatFit_00000147
	mConcatFit_00000147_in = {
		"input_files": merge_flattened(mDiffFit_00000138_out["output_files"], mDiffFit_00000140_out["output_files"], mDiffFit_00000143_out["output_files"], mDiffFit_00000145_out["output_files"], mDiffFit_00000146_out["output_files"], mDiffFit_00000150_out["output_files"], mDiffFit_00000151_out["output_files"], mDiffFit_00000152_out["output_files"], mDiffFit_00000156_out["output_files"], mDiffFit_00000159_out["output_files"], mDiffFit_00000160_out["output_files"], mDiffFit_00000163_out["output_files"], mDiffFit_00000165_out["output_files"], mDiffFit_00000166_out["output_files"], mDiffFit_00000168_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000147 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000147_outfile_0147\": 21276596}' --input-files '[\"mDiffFit_00000146_outfile_0146\", \"mDiffFit_00000159_outfile_0159\", \"mDiffFit_00000168_outfile_0168\", \"mDiffFit_00000151_outfile_0151\", \"mDiffFit_00000145_outfile_0145\", \"mDiffFit_00000150_outfile_0150\", \"mDiffFit_00000152_outfile_0152\", \"mDiffFit_00000160_outfile_0160\", \"mDiffFit_00000165_outfile_0165\", \"mDiffFit_00000163_outfile_0163\", \"mDiffFit_00000156_outfile_0156\", \"mDiffFit_00000138_outfile_0138\", \"mDiffFit_00000140_outfile_0140\", \"mDiffFit_00000143_outfile_0143\", \"mDiffFit_00000166_outfile_0166\"]'",
		"output_filenames": [
			"mConcatFit_00000147_outfile_0147",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000147_in
	mConcatFit_00000147_in["step_name"] = "mConcatFit_00000147"
	mConcatFit_00000147_out = _shell(mConcatFit_00000147_in, context, env)

	# Step ID:    mConcatFit_00000023
	mConcatFit_00000023_in = {
		"input_files": merge_flattened(mDiffFit_00000008_out["output_files"], mDiffFit_00000009_out["output_files"], mDiffFit_00000010_out["output_files"], mDiffFit_00000011_out["output_files"], mDiffFit_00000012_out["output_files"], mDiffFit_00000013_out["output_files"], mDiffFit_00000014_out["output_files"], mDiffFit_00000015_out["output_files"], mDiffFit_00000016_out["output_files"], mDiffFit_00000017_out["output_files"], mDiffFit_00000018_out["output_files"], mDiffFit_00000019_out["output_files"], mDiffFit_00000020_out["output_files"], mDiffFit_00000021_out["output_files"], mDiffFit_00000022_out["output_files"], mDiffFit_00000187_out["output_files"], mDiffFit_00000189_out["output_files"], mDiffFit_00000190_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000023 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000023_outfile_0023\": 21276596}' --input-files '[\"mDiffFit_00000010_outfile_0010\", \"mDiffFit_00000017_outfile_0017\", \"mDiffFit_00000018_outfile_0018\", \"mDiffFit_00000187_outfile_0187\", \"mDiffFit_00000190_outfile_0190\", \"mDiffFit_00000013_outfile_0013\", \"mDiffFit_00000015_outfile_0015\", \"mDiffFit_00000014_outfile_0014\", \"mDiffFit_00000020_outfile_0020\", \"mDiffFit_00000008_outfile_0008\", \"mDiffFit_00000021_outfile_0021\", \"mDiffFit_00000189_outfile_0189\", \"mDiffFit_00000022_outfile_0022\", \"mDiffFit_00000019_outfile_0019\", \"mDiffFit_00000016_outfile_0016\", \"mDiffFit_00000011_outfile_0011\", \"mDiffFit_00000009_outfile_0009\", \"mDiffFit_00000012_outfile_0012\"]'",
		"output_filenames": [
			"mConcatFit_00000023_outfile_0023",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000023_in
	mConcatFit_00000023_in["step_name"] = "mConcatFit_00000023"
	mConcatFit_00000023_out = _shell(mConcatFit_00000023_in, context, env)

	# Step ID:    mConcatFit_00000091
	mConcatFit_00000091_in = {
		"input_files": merge_flattened(mDiffFit_00000076_out["output_files"], mDiffFit_00000077_out["output_files"], mDiffFit_00000078_out["output_files"], mDiffFit_00000079_out["output_files"], mDiffFit_00000080_out["output_files"], mDiffFit_00000081_out["output_files"], mDiffFit_00000082_out["output_files"], mDiffFit_00000083_out["output_files"], mDiffFit_00000084_out["output_files"], mDiffFit_00000085_out["output_files"], mDiffFit_00000086_out["output_files"], mDiffFit_00000087_out["output_files"], mDiffFit_00000088_out["output_files"], mDiffFit_00000089_out["output_files"], mDiffFit_00000090_out["output_files"], mDiffFit_00000172_out["output_files"], mDiffFit_00000176_out["output_files"], mDiffFit_00000177_out["output_files"], mDiffFit_00000178_out["output_files"], mDiffFit_00000181_out["output_files"], mDiffFit_00000182_out["output_files"], mDiffFit_00000184_out["output_files"], mDiffFit_00000185_out["output_files"], mDiffFit_00000186_out["output_files"], mDiffFit_00000193_out["output_files"], mDiffFit_00000195_out["output_files"]),
		"command": "wfbench --name mConcatFit_00000091 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000091_outfile_0091\": 21276596}' --input-files '[\"mDiffFit_00000078_outfile_0078\", \"mDiffFit_00000081_outfile_0081\", \"mDiffFit_00000079_outfile_0079\", \"mDiffFit_00000182_outfile_0182\", \"mDiffFit_00000087_outfile_0087\", \"mDiffFit_00000084_outfile_0084\", \"mDiffFit_00000082_outfile_0082\", \"mDiffFit_00000090_outfile_0090\", \"mDiffFit_00000089_outfile_0089\", \"mDiffFit_00000184_outfile_0184\", \"mDiffFit_00000186_outfile_0186\", \"mDiffFit_00000181_outfile_0181\", \"mDiffFit_00000080_outfile_0080\", \"mDiffFit_00000077_outfile_0077\", \"mDiffFit_00000172_outfile_0172\", \"mDiffFit_00000076_outfile_0076\", \"mDiffFit_00000176_outfile_0176\", \"mDiffFit_00000085_outfile_0085\", \"mDiffFit_00000193_outfile_0193\", \"mDiffFit_00000178_outfile_0178\", \"mDiffFit_00000086_outfile_0086\", \"mDiffFit_00000195_outfile_0195\", \"mDiffFit_00000083_outfile_0083\", \"mDiffFit_00000185_outfile_0185\", \"mDiffFit_00000088_outfile_0088\", \"mDiffFit_00000177_outfile_0177\"]'",
		"output_filenames": [
			"mConcatFit_00000091_outfile_0091",
		],
	}
	wf_context["inputs"] = inputs | mConcatFit_00000091_in
	mConcatFit_00000091_in["step_name"] = "mConcatFit_00000091"
	mConcatFit_00000091_out = _shell(mConcatFit_00000091_in, context, env)

	# Step ID:    mBgModel_00000058
	mBgModel_00000058_in = {
		"input_files": merge_flattened(mConcatFit_00000057_out["output_files"]),
		"command": "wfbench --name mBgModel_00000058 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000058_outfile_0058\": 21276596}' --input-files '[\"mConcatFit_00000057_outfile_0057\"]'",
		"output_filenames": [
			"mBgModel_00000058_outfile_0058",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000058_in
	mBgModel_00000058_in["step_name"] = "mBgModel_00000058"
	mBgModel_00000058_out = _shell(mBgModel_00000058_in, context, env)

	# Step ID:    mBgModel_00000128
	mBgModel_00000128_in = {
		"input_files": merge_flattened(mConcatFit_00000113_out["output_files"]),
		"command": "wfbench --name mBgModel_00000128 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000128_outfile_0128\": 21276596}' --input-files '[\"mConcatFit_00000113_outfile_0113\"]'",
		"output_filenames": [
			"mBgModel_00000128_outfile_0128",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000128_in
	mBgModel_00000128_in["step_name"] = "mBgModel_00000128"
	mBgModel_00000128_out = _shell(mBgModel_00000128_in, context, env)

	# Step ID:    mBgModel_00000162
	mBgModel_00000162_in = {
		"input_files": merge_flattened(mConcatFit_00000147_out["output_files"]),
		"command": "wfbench --name mBgModel_00000162 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000162_outfile_0162\": 21276596}' --input-files '[\"mConcatFit_00000147_outfile_0147\"]'",
		"output_filenames": [
			"mBgModel_00000162_outfile_0162",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000162_in
	mBgModel_00000162_in["step_name"] = "mBgModel_00000162"
	mBgModel_00000162_out = _shell(mBgModel_00000162_in, context, env)

	# Step ID:    mBgModel_00000024
	mBgModel_00000024_in = {
		"input_files": merge_flattened(mConcatFit_00000023_out["output_files"]),
		"command": "wfbench --name mBgModel_00000024 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000024_outfile_0024\": 21276596}' --input-files '[\"mConcatFit_00000023_outfile_0023\"]'",
		"output_filenames": [
			"mBgModel_00000024_outfile_0024",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000024_in
	mBgModel_00000024_in["step_name"] = "mBgModel_00000024"
	mBgModel_00000024_out = _shell(mBgModel_00000024_in, context, env)

	# Step ID:    mBgModel_00000092
	mBgModel_00000092_in = {
		"input_files": merge_flattened(mConcatFit_00000091_out["output_files"]),
		"command": "wfbench --name mBgModel_00000092 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000092_outfile_0092\": 21276596}' --input-files '[\"mConcatFit_00000091_outfile_0091\"]'",
		"output_filenames": [
			"mBgModel_00000092_outfile_0092",
		],
	}
	wf_context["inputs"] = inputs | mBgModel_00000092_in
	mBgModel_00000092_in["step_name"] = "mBgModel_00000092"
	mBgModel_00000092_out = _shell(mBgModel_00000092_in, context, env)

	# Step ID:    mBackground_00000059
	mBackground_00000059_in = {
		"input_files": merge_flattened(mProject_00000035_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000059 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000059_outfile_0059\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mBgModel_00000058_outfile_0058\"]'",
		"output_filenames": [
			"mBackground_00000059_outfile_0059",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000059_in
	mBackground_00000059_in["step_name"] = "mBackground_00000059"
	mBackground_00000059_out = _shell(mBackground_00000059_in, context, env)

	# Step ID:    mBackground_00000060
	mBackground_00000060_in = {
		"input_files": merge_flattened(mProject_00000036_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000060 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000060_outfile_0060\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000036_outfile_0036\"]'",
		"output_filenames": [
			"mBackground_00000060_outfile_0060",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000060_in
	mBackground_00000060_in["step_name"] = "mBackground_00000060"
	mBackground_00000060_out = _shell(mBackground_00000060_in, context, env)

	# Step ID:    mBackground_00000061
	mBackground_00000061_in = {
		"input_files": merge_flattened(mProject_00000037_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000061 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000061_outfile_0061\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mBgModel_00000058_outfile_0058\"]'",
		"output_filenames": [
			"mBackground_00000061_outfile_0061",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000061_in
	mBackground_00000061_in["step_name"] = "mBackground_00000061"
	mBackground_00000061_out = _shell(mBackground_00000061_in, context, env)

	# Step ID:    mBackground_00000062
	mBackground_00000062_in = {
		"input_files": merge_flattened(mProject_00000038_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000062 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000062_outfile_0062\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000038_outfile_0038\"]'",
		"output_filenames": [
			"mBackground_00000062_outfile_0062",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000062_in
	mBackground_00000062_in["step_name"] = "mBackground_00000062"
	mBackground_00000062_out = _shell(mBackground_00000062_in, context, env)

	# Step ID:    mBackground_00000063
	mBackground_00000063_in = {
		"input_files": merge_flattened(mProject_00000039_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000063 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000063_outfile_0063\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mBgModel_00000058_outfile_0058\"]'",
		"output_filenames": [
			"mBackground_00000063_outfile_0063",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000063_in
	mBackground_00000063_in["step_name"] = "mBackground_00000063"
	mBackground_00000063_out = _shell(mBackground_00000063_in, context, env)

	# Step ID:    mBackground_00000064
	mBackground_00000064_in = {
		"input_files": merge_flattened(mProject_00000040_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000064 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000064_outfile_0064\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000040_outfile_0040\"]'",
		"output_filenames": [
			"mBackground_00000064_outfile_0064",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000064_in
	mBackground_00000064_in["step_name"] = "mBackground_00000064"
	mBackground_00000064_out = _shell(mBackground_00000064_in, context, env)

	# Step ID:    mBackground_00000065
	mBackground_00000065_in = {
		"input_files": merge_flattened(mProject_00000041_out["output_files"], mBgModel_00000058_out["output_files"]),
		"command": "wfbench --name mBackground_00000065 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000065_outfile_0065\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mBgModel_00000058_outfile_0058\"]'",
		"output_filenames": [
			"mBackground_00000065_outfile_0065",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000065_in
	mBackground_00000065_in["step_name"] = "mBackground_00000065"
	mBackground_00000065_out = _shell(mBackground_00000065_in, context, env)

	# Step ID:    mBackground_00000137
	mBackground_00000137_in = {
		"input_files": merge_flattened(mProject_00000105_out["output_files"], mBgModel_00000128_out["output_files"]),
		"command": "wfbench --name mBackground_00000137 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000137_outfile_0137\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000137_outfile_0137",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000137_in
	mBackground_00000137_in["step_name"] = "mBackground_00000137"
	mBackground_00000137_out = _shell(mBackground_00000137_in, context, env)

	# Step ID:    mBackground_00000127
	mBackground_00000127_in = {
		"input_files": merge_flattened(mProject_00000110_out["output_files"], mBgModel_00000128_out["output_files"]),
		"command": "wfbench --name mBackground_00000127 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000127_outfile_0127\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000127_outfile_0127",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000127_in
	mBackground_00000127_in["step_name"] = "mBackground_00000127"
	mBackground_00000127_out = _shell(mBackground_00000127_in, context, env)

	# Step ID:    mBackground_00000108
	mBackground_00000108_in = {
		"input_files": merge_flattened(mProject_00000114_out["output_files"], mBgModel_00000128_out["output_files"]),
		"command": "wfbench --name mBackground_00000108 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000108_outfile_0108\": 21276596}' --input-files '[\"mProject_00000114_outfile_0114\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000108_outfile_0108",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000108_in
	mBackground_00000108_in["step_name"] = "mBackground_00000108"
	mBackground_00000108_out = _shell(mBackground_00000108_in, context, env)

	# Step ID:    mBackground_00000115
	mBackground_00000115_in = {
		"input_files": merge_flattened(mProject_00000121_out["output_files"], mBgModel_00000128_out["output_files"]),
		"command": "wfbench --name mBackground_00000115 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000115_outfile_0115\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000115_outfile_0115",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000115_in
	mBackground_00000115_in["step_name"] = "mBackground_00000115"
	mBackground_00000115_out = _shell(mBackground_00000115_in, context, env)

	# Step ID:    mBackground_00000120
	mBackground_00000120_in = {
		"input_files": merge_flattened(mBgModel_00000128_out["output_files"], mProject_00000130_out["output_files"]),
		"command": "wfbench --name mBackground_00000120 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000120_outfile_0120\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000120_outfile_0120",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000120_in
	mBackground_00000120_in["step_name"] = "mBackground_00000120"
	mBackground_00000120_out = _shell(mBackground_00000120_in, context, env)

	# Step ID:    mBackground_00000123
	mBackground_00000123_in = {
		"input_files": merge_flattened(mBgModel_00000128_out["output_files"], mProject_00000133_out["output_files"]),
		"command": "wfbench --name mBackground_00000123 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000123_outfile_0123\": 21276596}' --input-files '[\"mProject_00000133_outfile_0133\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000123_outfile_0123",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000123_in
	mBackground_00000123_in["step_name"] = "mBackground_00000123"
	mBackground_00000123_out = _shell(mBackground_00000123_in, context, env)

	# Step ID:    mBackground_00000135
	mBackground_00000135_in = {
		"input_files": merge_flattened(mBgModel_00000128_out["output_files"], mProject_00000136_out["output_files"]),
		"command": "wfbench --name mBackground_00000135 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000135_outfile_0135\": 21276596}' --input-files '[\"mProject_00000136_outfile_0136\", \"mBgModel_00000128_outfile_0128\"]'",
		"output_filenames": [
			"mBackground_00000135_outfile_0135",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000135_in
	mBackground_00000135_in["step_name"] = "mBackground_00000135"
	mBackground_00000135_out = _shell(mBackground_00000135_in, context, env)

	# Step ID:    mBackground_00000171
	mBackground_00000171_in = {
		"input_files": merge_flattened(mProject_00000139_out["output_files"], mBgModel_00000162_out["output_files"]),
		"command": "wfbench --name mBackground_00000171 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000171_outfile_0171\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000139_outfile_0139\"]'",
		"output_filenames": [
			"mBackground_00000171_outfile_0171",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000171_in
	mBackground_00000171_in["step_name"] = "mBackground_00000171"
	mBackground_00000171_out = _shell(mBackground_00000171_in, context, env)

	# Step ID:    mBackground_00000161
	mBackground_00000161_in = {
		"input_files": merge_flattened(mProject_00000144_out["output_files"], mBgModel_00000162_out["output_files"]),
		"command": "wfbench --name mBackground_00000161 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000161_outfile_0161\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000144_outfile_0144\"]'",
		"output_filenames": [
			"mBackground_00000161_outfile_0161",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000161_in
	mBackground_00000161_in["step_name"] = "mBackground_00000161"
	mBackground_00000161_out = _shell(mBackground_00000161_in, context, env)

	# Step ID:    mBackground_00000142
	mBackground_00000142_in = {
		"input_files": merge_flattened(mProject_00000148_out["output_files"], mBgModel_00000162_out["output_files"]),
		"command": "wfbench --name mBackground_00000142 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000142_outfile_0142\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000148_outfile_0148\"]'",
		"output_filenames": [
			"mBackground_00000142_outfile_0142",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000142_in
	mBackground_00000142_in["step_name"] = "mBackground_00000142"
	mBackground_00000142_out = _shell(mBackground_00000142_in, context, env)

	# Step ID:    mBackground_00000149
	mBackground_00000149_in = {
		"input_files": merge_flattened(mProject_00000155_out["output_files"], mBgModel_00000162_out["output_files"]),
		"command": "wfbench --name mBackground_00000149 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000149_outfile_0149\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000155_outfile_0155\"]'",
		"output_filenames": [
			"mBackground_00000149_outfile_0149",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000149_in
	mBackground_00000149_in["step_name"] = "mBackground_00000149"
	mBackground_00000149_out = _shell(mBackground_00000149_in, context, env)

	# Step ID:    mBackground_00000154
	mBackground_00000154_in = {
		"input_files": merge_flattened(mBgModel_00000162_out["output_files"], mProject_00000164_out["output_files"]),
		"command": "wfbench --name mBackground_00000154 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000154_outfile_0154\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000164_outfile_0164\"]'",
		"output_filenames": [
			"mBackground_00000154_outfile_0154",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000154_in
	mBackground_00000154_in["step_name"] = "mBackground_00000154"
	mBackground_00000154_out = _shell(mBackground_00000154_in, context, env)

	# Step ID:    mBackground_00000157
	mBackground_00000157_in = {
		"input_files": merge_flattened(mBgModel_00000162_out["output_files"], mProject_00000167_out["output_files"]),
		"command": "wfbench --name mBackground_00000157 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000157_outfile_0157\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000167_outfile_0167\"]'",
		"output_filenames": [
			"mBackground_00000157_outfile_0157",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000157_in
	mBackground_00000157_in["step_name"] = "mBackground_00000157"
	mBackground_00000157_out = _shell(mBackground_00000157_in, context, env)

	# Step ID:    mBackground_00000169
	mBackground_00000169_in = {
		"input_files": merge_flattened(mBgModel_00000162_out["output_files"], mProject_00000170_out["output_files"]),
		"command": "wfbench --name mBackground_00000169 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000169_outfile_0169\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000170_outfile_0170\"]'",
		"output_filenames": [
			"mBackground_00000169_outfile_0169",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000169_in
	mBackground_00000169_in["step_name"] = "mBackground_00000169"
	mBackground_00000169_out = _shell(mBackground_00000169_in, context, env)

	# Step ID:    mBackground_00000025
	mBackground_00000025_in = {
		"input_files": merge_flattened(mProject_00000001_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000025 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000025_outfile_0025\": 21276596}' --input-files '[\"mProject_00000001_outfile_0001\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000025_outfile_0025",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000025_in
	mBackground_00000025_in["step_name"] = "mBackground_00000025"
	mBackground_00000025_out = _shell(mBackground_00000025_in, context, env)

	# Step ID:    mBackground_00000026
	mBackground_00000026_in = {
		"input_files": merge_flattened(mProject_00000002_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000026 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000026_outfile_0026\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000026_outfile_0026",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000026_in
	mBackground_00000026_in["step_name"] = "mBackground_00000026"
	mBackground_00000026_out = _shell(mBackground_00000026_in, context, env)

	# Step ID:    mBackground_00000027
	mBackground_00000027_in = {
		"input_files": merge_flattened(mProject_00000003_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000027 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000027_outfile_0027\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000027_outfile_0027",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000027_in
	mBackground_00000027_in["step_name"] = "mBackground_00000027"
	mBackground_00000027_out = _shell(mBackground_00000027_in, context, env)

	# Step ID:    mBackground_00000028
	mBackground_00000028_in = {
		"input_files": merge_flattened(mProject_00000004_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000028 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000028_outfile_0028\": 21276596}' --input-files '[\"mBgModel_00000024_outfile_0024\", \"mProject_00000004_outfile_0004\"]'",
		"output_filenames": [
			"mBackground_00000028_outfile_0028",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000028_in
	mBackground_00000028_in["step_name"] = "mBackground_00000028"
	mBackground_00000028_out = _shell(mBackground_00000028_in, context, env)

	# Step ID:    mBackground_00000029
	mBackground_00000029_in = {
		"input_files": merge_flattened(mProject_00000005_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000029 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000029_outfile_0029\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000029_outfile_0029",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000029_in
	mBackground_00000029_in["step_name"] = "mBackground_00000029"
	mBackground_00000029_out = _shell(mBackground_00000029_in, context, env)

	# Step ID:    mBackground_00000030
	mBackground_00000030_in = {
		"input_files": merge_flattened(mProject_00000006_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000030 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000030_outfile_0030\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000030_outfile_0030",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000030_in
	mBackground_00000030_in["step_name"] = "mBackground_00000030"
	mBackground_00000030_out = _shell(mBackground_00000030_in, context, env)

	# Step ID:    mBackground_00000031
	mBackground_00000031_in = {
		"input_files": merge_flattened(mProject_00000007_out["output_files"], mBgModel_00000024_out["output_files"]),
		"command": "wfbench --name mBackground_00000031 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000031_outfile_0031\": 21276596}' --input-files '[\"mBgModel_00000024_outfile_0024\", \"mProject_00000007_outfile_0007\"]'",
		"output_filenames": [
			"mBackground_00000031_outfile_0031",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000031_in
	mBackground_00000031_in["step_name"] = "mBackground_00000031"
	mBackground_00000031_out = _shell(mBackground_00000031_in, context, env)

	# Step ID:    mBackground_00000191
	mBackground_00000191_in = {
		"input_files": merge_flattened(mBgModel_00000024_out["output_files"], mProject_00000188_out["output_files"]),
		"command": "wfbench --name mBackground_00000191 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000191_outfile_0191\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mBgModel_00000024_outfile_0024\"]'",
		"output_filenames": [
			"mBackground_00000191_outfile_0191",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000191_in
	mBackground_00000191_in["step_name"] = "mBackground_00000191"
	mBackground_00000191_out = _shell(mBackground_00000191_in, context, env)

	# Step ID:    mBackground_00000093
	mBackground_00000093_in = {
		"input_files": merge_flattened(mProject_00000069_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000093 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000093_outfile_0093\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000069_outfile_0069\"]'",
		"output_filenames": [
			"mBackground_00000093_outfile_0093",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000093_in
	mBackground_00000093_in["step_name"] = "mBackground_00000093"
	mBackground_00000093_out = _shell(mBackground_00000093_in, context, env)

	# Step ID:    mBackground_00000094
	mBackground_00000094_in = {
		"input_files": merge_flattened(mProject_00000070_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000094 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000094_outfile_0094\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mBgModel_00000092_outfile_0092\"]'",
		"output_filenames": [
			"mBackground_00000094_outfile_0094",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000094_in
	mBackground_00000094_in["step_name"] = "mBackground_00000094"
	mBackground_00000094_out = _shell(mBackground_00000094_in, context, env)

	# Step ID:    mBackground_00000095
	mBackground_00000095_in = {
		"input_files": merge_flattened(mProject_00000071_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000095 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000095_outfile_0095\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000071_outfile_0071\"]'",
		"output_filenames": [
			"mBackground_00000095_outfile_0095",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000095_in
	mBackground_00000095_in["step_name"] = "mBackground_00000095"
	mBackground_00000095_out = _shell(mBackground_00000095_in, context, env)

	# Step ID:    mBackground_00000096
	mBackground_00000096_in = {
		"input_files": merge_flattened(mProject_00000072_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000096 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000096_outfile_0096\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000072_outfile_0072\"]'",
		"output_filenames": [
			"mBackground_00000096_outfile_0096",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000096_in
	mBackground_00000096_in["step_name"] = "mBackground_00000096"
	mBackground_00000096_out = _shell(mBackground_00000096_in, context, env)

	# Step ID:    mBackground_00000097
	mBackground_00000097_in = {
		"input_files": merge_flattened(mProject_00000073_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000097 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000097_outfile_0097\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000073_outfile_0073\"]'",
		"output_filenames": [
			"mBackground_00000097_outfile_0097",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000097_in
	mBackground_00000097_in["step_name"] = "mBackground_00000097"
	mBackground_00000097_out = _shell(mBackground_00000097_in, context, env)

	# Step ID:    mBackground_00000098
	mBackground_00000098_in = {
		"input_files": merge_flattened(mProject_00000074_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000098 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000098_outfile_0098\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mBgModel_00000092_outfile_0092\"]'",
		"output_filenames": [
			"mBackground_00000098_outfile_0098",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000098_in
	mBackground_00000098_in["step_name"] = "mBackground_00000098"
	mBackground_00000098_out = _shell(mBackground_00000098_in, context, env)

	# Step ID:    mBackground_00000099
	mBackground_00000099_in = {
		"input_files": merge_flattened(mProject_00000075_out["output_files"], mBgModel_00000092_out["output_files"]),
		"command": "wfbench --name mBackground_00000099 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000099_outfile_0099\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mBgModel_00000092_outfile_0092\"]'",
		"output_filenames": [
			"mBackground_00000099_outfile_0099",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000099_in
	mBackground_00000099_in["step_name"] = "mBackground_00000099"
	mBackground_00000099_out = _shell(mBackground_00000099_in, context, env)

	# Step ID:    mBackground_00000174
	mBackground_00000174_in = {
		"input_files": merge_flattened(mBgModel_00000092_out["output_files"], mProject_00000175_out["output_files"]),
		"command": "wfbench --name mBackground_00000174 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000174_outfile_0174\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000175_outfile_0175\"]'",
		"output_filenames": [
			"mBackground_00000174_outfile_0174",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000174_in
	mBackground_00000174_in["step_name"] = "mBackground_00000174"
	mBackground_00000174_out = _shell(mBackground_00000174_in, context, env)

	# Step ID:    mBackground_00000173
	mBackground_00000173_in = {
		"input_files": merge_flattened(mBgModel_00000092_out["output_files"], mProject_00000179_out["output_files"]),
		"command": "wfbench --name mBackground_00000173 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000173_outfile_0173\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mBgModel_00000092_outfile_0092\"]'",
		"output_filenames": [
			"mBackground_00000173_outfile_0173",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000173_in
	mBackground_00000173_in["step_name"] = "mBackground_00000173"
	mBackground_00000173_out = _shell(mBackground_00000173_in, context, env)

	# Step ID:    mBackground_00000183
	mBackground_00000183_in = {
		"input_files": merge_flattened(mBgModel_00000092_out["output_files"], mProject_00000180_out["output_files"]),
		"command": "wfbench --name mBackground_00000183 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000183_outfile_0183\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000180_outfile_0180\"]'",
		"output_filenames": [
			"mBackground_00000183_outfile_0183",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000183_in
	mBackground_00000183_in["step_name"] = "mBackground_00000183"
	mBackground_00000183_out = _shell(mBackground_00000183_in, context, env)

	# Step ID:    mBackground_00000192
	mBackground_00000192_in = {
		"input_files": merge_flattened(mBgModel_00000092_out["output_files"], mProject_00000194_out["output_files"]),
		"command": "wfbench --name mBackground_00000192 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000192_outfile_0192\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000194_outfile_0194\"]'",
		"output_filenames": [
			"mBackground_00000192_outfile_0192",
		],
	}
	wf_context["inputs"] = inputs | mBackground_00000192_in
	mBackground_00000192_in["step_name"] = "mBackground_00000192"
	mBackground_00000192_out = _shell(mBackground_00000192_in, context, env)

	# Step ID:    mImgtbl_00000066
	mImgtbl_00000066_in = {
		"input_files": merge_flattened(mBackground_00000059_out["output_files"], mBackground_00000060_out["output_files"], mBackground_00000061_out["output_files"], mBackground_00000062_out["output_files"], mBackground_00000063_out["output_files"], mBackground_00000064_out["output_files"], mBackground_00000065_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000066 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000066_outfile_0066\": 21276596}' --input-files '[\"mBackground_00000059_outfile_0059\", \"mBackground_00000061_outfile_0061\", \"mBackground_00000063_outfile_0063\", \"mBackground_00000060_outfile_0060\", \"mBackground_00000064_outfile_0064\", \"mBackground_00000065_outfile_0065\", \"mBackground_00000062_outfile_0062\"]'",
		"output_filenames": [
			"mImgtbl_00000066_outfile_0066",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000066_in
	mImgtbl_00000066_in["step_name"] = "mImgtbl_00000066"
	mImgtbl_00000066_out = _shell(mImgtbl_00000066_in, context, env)

	# Step ID:    mImgtbl_00000119
	mImgtbl_00000119_in = {
		"input_files": merge_flattened(mBackground_00000108_out["output_files"], mBackground_00000115_out["output_files"], mBackground_00000120_out["output_files"], mBackground_00000123_out["output_files"], mBackground_00000127_out["output_files"], mBackground_00000135_out["output_files"], mBackground_00000137_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000119 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000119_outfile_0119\": 21276596}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000123_outfile_0123\", \"mBackground_00000137_outfile_0137\", \"mBackground_00000127_outfile_0127\", \"mBackground_00000135_outfile_0135\", \"mBackground_00000120_outfile_0120\", \"mBackground_00000115_outfile_0115\"]'",
		"output_filenames": [
			"mImgtbl_00000119_outfile_0119",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000119_in
	mImgtbl_00000119_in["step_name"] = "mImgtbl_00000119"
	mImgtbl_00000119_out = _shell(mImgtbl_00000119_in, context, env)

	# Step ID:    mImgtbl_00000153
	mImgtbl_00000153_in = {
		"input_files": merge_flattened(mBackground_00000142_out["output_files"], mBackground_00000149_out["output_files"], mBackground_00000154_out["output_files"], mBackground_00000157_out["output_files"], mBackground_00000161_out["output_files"], mBackground_00000169_out["output_files"], mBackground_00000171_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000153 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000153_outfile_0153\": 21276596}' --input-files '[\"mBackground_00000161_outfile_0161\", \"mBackground_00000157_outfile_0157\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000142_outfile_0142\", \"mBackground_00000154_outfile_0154\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000149_outfile_0149\"]'",
		"output_filenames": [
			"mImgtbl_00000153_outfile_0153",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000153_in
	mImgtbl_00000153_in["step_name"] = "mImgtbl_00000153"
	mImgtbl_00000153_out = _shell(mImgtbl_00000153_in, context, env)

	# Step ID:    mImgtbl_00000032
	mImgtbl_00000032_in = {
		"input_files": merge_flattened(mBackground_00000025_out["output_files"], mBackground_00000026_out["output_files"], mBackground_00000027_out["output_files"], mBackground_00000028_out["output_files"], mBackground_00000029_out["output_files"], mBackground_00000030_out["output_files"], mBackground_00000031_out["output_files"], mBackground_00000191_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000032 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000032_outfile_0032\": 21276596}' --input-files '[\"mBackground_00000028_outfile_0028\", \"mBackground_00000025_outfile_0025\", \"mBackground_00000030_outfile_0030\", \"mBackground_00000026_outfile_0026\", \"mBackground_00000027_outfile_0027\", \"mBackground_00000029_outfile_0029\", \"mBackground_00000031_outfile_0031\", \"mBackground_00000191_outfile_0191\"]'",
		"output_filenames": [
			"mImgtbl_00000032_outfile_0032",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000032_in
	mImgtbl_00000032_in["step_name"] = "mImgtbl_00000032"
	mImgtbl_00000032_out = _shell(mImgtbl_00000032_in, context, env)

	# Step ID:    mImgtbl_00000100
	mImgtbl_00000100_in = {
		"input_files": merge_flattened(mBackground_00000093_out["output_files"], mBackground_00000094_out["output_files"], mBackground_00000095_out["output_files"], mBackground_00000096_out["output_files"], mBackground_00000097_out["output_files"], mBackground_00000098_out["output_files"], mBackground_00000099_out["output_files"], mBackground_00000173_out["output_files"], mBackground_00000174_out["output_files"], mBackground_00000183_out["output_files"], mBackground_00000192_out["output_files"]),
		"command": "wfbench --name mImgtbl_00000100 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000100_outfile_0100\": 21276596}' --input-files '[\"mBackground_00000173_outfile_0173\", \"mBackground_00000095_outfile_0095\", \"mBackground_00000099_outfile_0099\", \"mBackground_00000192_outfile_0192\", \"mBackground_00000097_outfile_0097\", \"mBackground_00000098_outfile_0098\", \"mBackground_00000174_outfile_0174\", \"mBackground_00000096_outfile_0096\", \"mBackground_00000183_outfile_0183\", \"mBackground_00000093_outfile_0093\", \"mBackground_00000094_outfile_0094\"]'",
		"output_filenames": [
			"mImgtbl_00000100_outfile_0100",
		],
	}
	wf_context["inputs"] = inputs | mImgtbl_00000100_in
	mImgtbl_00000100_in["step_name"] = "mImgtbl_00000100"
	mImgtbl_00000100_out = _shell(mImgtbl_00000100_in, context, env)

	# Step ID:    mAdd_00000067
	mAdd_00000067_in = {
		"input_files": merge_flattened(mBackground_00000059_out["output_files"], mBackground_00000060_out["output_files"], mBackground_00000061_out["output_files"], mBackground_00000062_out["output_files"], mBackground_00000063_out["output_files"], mBackground_00000064_out["output_files"], mBackground_00000065_out["output_files"], mImgtbl_00000066_out["output_files"]),
		"command": "wfbench --name mAdd_00000067 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000067_outfile_0067\": 21276596}' --input-files '[\"mBackground_00000059_outfile_0059\", \"mBackground_00000061_outfile_0061\", \"mBackground_00000063_outfile_0063\", \"mBackground_00000060_outfile_0060\", \"mBackground_00000064_outfile_0064\", \"mBackground_00000065_outfile_0065\", \"mImgtbl_00000066_outfile_0066\", \"mBackground_00000062_outfile_0062\"]'",
		"output_filenames": [
			"mAdd_00000067_outfile_0067",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000067_in
	mAdd_00000067_in["step_name"] = "mAdd_00000067"
	mAdd_00000067_out = _shell(mAdd_00000067_in, context, env)

	# Step ID:    mAdd_00000124
	mAdd_00000124_in = {
		"input_files": merge_flattened(mBackground_00000108_out["output_files"], mBackground_00000115_out["output_files"], mImgtbl_00000119_out["output_files"], mBackground_00000120_out["output_files"], mBackground_00000123_out["output_files"], mBackground_00000127_out["output_files"], mBackground_00000135_out["output_files"], mBackground_00000137_out["output_files"]),
		"command": "wfbench --name mAdd_00000124 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000124_outfile_0124\": 21276596}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000123_outfile_0123\", \"mBackground_00000137_outfile_0137\", \"mBackground_00000127_outfile_0127\", \"mBackground_00000135_outfile_0135\", \"mImgtbl_00000119_outfile_0119\", \"mBackground_00000120_outfile_0120\", \"mBackground_00000115_outfile_0115\"]'",
		"output_filenames": [
			"mAdd_00000124_outfile_0124",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000124_in
	mAdd_00000124_in["step_name"] = "mAdd_00000124"
	mAdd_00000124_out = _shell(mAdd_00000124_in, context, env)

	# Step ID:    mAdd_00000158
	mAdd_00000158_in = {
		"input_files": merge_flattened(mBackground_00000142_out["output_files"], mBackground_00000149_out["output_files"], mImgtbl_00000153_out["output_files"], mBackground_00000154_out["output_files"], mBackground_00000157_out["output_files"], mBackground_00000161_out["output_files"], mBackground_00000169_out["output_files"], mBackground_00000171_out["output_files"]),
		"command": "wfbench --name mAdd_00000158 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000158_outfile_0158\": 21276596}' --input-files '[\"mBackground_00000161_outfile_0161\", \"mBackground_00000157_outfile_0157\", \"mBackground_00000169_outfile_0169\", \"mImgtbl_00000153_outfile_0153\", \"mBackground_00000142_outfile_0142\", \"mBackground_00000154_outfile_0154\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000149_outfile_0149\"]'",
		"output_filenames": [
			"mAdd_00000158_outfile_0158",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000158_in
	mAdd_00000158_in["step_name"] = "mAdd_00000158"
	mAdd_00000158_out = _shell(mAdd_00000158_in, context, env)

	# Step ID:    mAdd_00000033
	mAdd_00000033_in = {
		"input_files": merge_flattened(mBackground_00000025_out["output_files"], mBackground_00000026_out["output_files"], mBackground_00000027_out["output_files"], mBackground_00000028_out["output_files"], mBackground_00000029_out["output_files"], mBackground_00000030_out["output_files"], mBackground_00000031_out["output_files"], mImgtbl_00000032_out["output_files"], mBackground_00000191_out["output_files"]),
		"command": "wfbench --name mAdd_00000033 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000033_outfile_0033\": 21276596}' --input-files '[\"mImgtbl_00000032_outfile_0032\", \"mBackground_00000028_outfile_0028\", \"mBackground_00000025_outfile_0025\", \"mBackground_00000030_outfile_0030\", \"mBackground_00000026_outfile_0026\", \"mBackground_00000027_outfile_0027\", \"mBackground_00000029_outfile_0029\", \"mBackground_00000031_outfile_0031\", \"mBackground_00000191_outfile_0191\"]'",
		"output_filenames": [
			"mAdd_00000033_outfile_0033",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000033_in
	mAdd_00000033_in["step_name"] = "mAdd_00000033"
	mAdd_00000033_out = _shell(mAdd_00000033_in, context, env)

	# Step ID:    mAdd_00000101
	mAdd_00000101_in = {
		"input_files": merge_flattened(mBackground_00000093_out["output_files"], mBackground_00000094_out["output_files"], mBackground_00000095_out["output_files"], mBackground_00000096_out["output_files"], mBackground_00000097_out["output_files"], mBackground_00000098_out["output_files"], mBackground_00000099_out["output_files"], mImgtbl_00000100_out["output_files"], mBackground_00000173_out["output_files"], mBackground_00000174_out["output_files"], mBackground_00000183_out["output_files"], mBackground_00000192_out["output_files"]),
		"command": "wfbench --name mAdd_00000101 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000101_outfile_0101\": 21276596}' --input-files '[\"mBackground_00000173_outfile_0173\", \"mBackground_00000095_outfile_0095\", \"mBackground_00000099_outfile_0099\", \"mImgtbl_00000100_outfile_0100\", \"mBackground_00000192_outfile_0192\", \"mBackground_00000097_outfile_0097\", \"mBackground_00000098_outfile_0098\", \"mBackground_00000174_outfile_0174\", \"mBackground_00000096_outfile_0096\", \"mBackground_00000183_outfile_0183\", \"mBackground_00000093_outfile_0093\", \"mBackground_00000094_outfile_0094\"]'",
		"output_filenames": [
			"mAdd_00000101_outfile_0101",
		],
	}
	wf_context["inputs"] = inputs | mAdd_00000101_in
	mAdd_00000101_in["step_name"] = "mAdd_00000101"
	mAdd_00000101_out = _shell(mAdd_00000101_in, context, env)

	# Step ID:    mViewer_00000068
	mViewer_00000068_in = {
		"input_files": merge_flattened(mAdd_00000067_out["output_files"]),
		"command": "wfbench --name mViewer_00000068 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000068_outfile_0068\": 21276596}' --input-files '[\"mAdd_00000067_outfile_0067\"]'",
		"output_filenames": [
			"mViewer_00000068_outfile_0068",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000068_in
	mViewer_00000068_in["step_name"] = "mViewer_00000068"
	mViewer_00000068_out = _shell(mViewer_00000068_in, context, env)

	# Step ID:    mViewer_00000107
	mViewer_00000107_in = {
		"input_files": merge_flattened(mAdd_00000124_out["output_files"]),
		"command": "wfbench --name mViewer_00000107 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000107_outfile_0107\": 21276596}' --input-files '[\"mAdd_00000124_outfile_0124\"]'",
		"output_filenames": [
			"mViewer_00000107_outfile_0107",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000107_in
	mViewer_00000107_in["step_name"] = "mViewer_00000107"
	mViewer_00000107_out = _shell(mViewer_00000107_in, context, env)

	# Step ID:    mViewer_00000141
	mViewer_00000141_in = {
		"input_files": merge_flattened(mAdd_00000158_out["output_files"]),
		"command": "wfbench --name mViewer_00000141 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000141_outfile_0141\": 21276596}' --input-files '[\"mAdd_00000158_outfile_0158\"]'",
		"output_filenames": [
			"mViewer_00000141_outfile_0141",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000141_in
	mViewer_00000141_in["step_name"] = "mViewer_00000141"
	mViewer_00000141_out = _shell(mViewer_00000141_in, context, env)

	# Step ID:    mViewer_00000034
	mViewer_00000034_in = {
		"input_files": merge_flattened(mAdd_00000033_out["output_files"]),
		"command": "wfbench --name mViewer_00000034 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000034_outfile_0034\": 21276596}' --input-files '[\"mAdd_00000033_outfile_0033\"]'",
		"output_filenames": [
			"mViewer_00000034_outfile_0034",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000034_in
	mViewer_00000034_in["step_name"] = "mViewer_00000034"
	mViewer_00000034_out = _shell(mViewer_00000034_in, context, env)

	# Step ID:    mViewer_00000103
	mViewer_00000103_in = {
		"input_files": merge_flattened(mAdd_00000033_out["output_files"], mAdd_00000067_out["output_files"], mAdd_00000101_out["output_files"], mAdd_00000124_out["output_files"], mAdd_00000158_out["output_files"]),
		"command": "wfbench --name mViewer_00000103 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000103_outfile_0103\": 21276596}' --input-files '[\"mAdd_00000158_outfile_0158\", \"mAdd_00000101_outfile_0101\", \"mAdd_00000124_outfile_0124\", \"mAdd_00000067_outfile_0067\", \"mAdd_00000033_outfile_0033\"]'",
		"output_filenames": [
			"mViewer_00000103_outfile_0103",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000103_in
	mViewer_00000103_in["step_name"] = "mViewer_00000103"
	mViewer_00000103_out = _shell(mViewer_00000103_in, context, env)

	# Step ID:    mViewer_00000102
	mViewer_00000102_in = {
		"input_files": merge_flattened(mAdd_00000101_out["output_files"]),
		"command": "wfbench --name mViewer_00000102 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000102_outfile_0102\": 21276596}' --input-files '[\"mAdd_00000101_outfile_0101\"]'",
		"output_filenames": [
			"mViewer_00000102_outfile_0102",
		],
	}
	wf_context["inputs"] = inputs | mViewer_00000102_in
	mViewer_00000102_in["step_name"] = "mViewer_00000102"
	mViewer_00000102_out = _shell(mViewer_00000102_in, context, env)

	# Step ID:    compile_output_files
	compile_output_files_in = {
		"item": merge_flattened(mProject_00000001_out["output_files"], mProject_00000002_out["output_files"], mProject_00000003_out["output_files"], mProject_00000004_out["output_files"], mProject_00000005_out["output_files"], mProject_00000006_out["output_files"], mProject_00000007_out["output_files"], mProject_00000035_out["output_files"], mProject_00000036_out["output_files"], mProject_00000037_out["output_files"], mProject_00000038_out["output_files"], mProject_00000039_out["output_files"], mProject_00000040_out["output_files"], mProject_00000041_out["output_files"], mProject_00000069_out["output_files"], mProject_00000070_out["output_files"], mProject_00000071_out["output_files"], mProject_00000072_out["output_files"], mProject_00000073_out["output_files"], mProject_00000074_out["output_files"], mProject_00000075_out["output_files"], mProject_00000105_out["output_files"], mProject_00000110_out["output_files"], mProject_00000114_out["output_files"], mProject_00000121_out["output_files"], mProject_00000130_out["output_files"], mProject_00000133_out["output_files"], mProject_00000136_out["output_files"], mProject_00000139_out["output_files"], mProject_00000144_out["output_files"], mProject_00000148_out["output_files"], mProject_00000155_out["output_files"], mProject_00000164_out["output_files"], mProject_00000167_out["output_files"], mProject_00000170_out["output_files"], mProject_00000175_out["output_files"], mProject_00000179_out["output_files"], mProject_00000180_out["output_files"], mProject_00000188_out["output_files"], mProject_00000194_out["output_files"], mDiffFit_00000008_out["output_files"], mDiffFit_00000009_out["output_files"], mDiffFit_00000010_out["output_files"], mDiffFit_00000011_out["output_files"], mDiffFit_00000012_out["output_files"], mDiffFit_00000013_out["output_files"], mDiffFit_00000014_out["output_files"], mDiffFit_00000015_out["output_files"], mDiffFit_00000016_out["output_files"], mDiffFit_00000190_out["output_files"], mDiffFit_00000017_out["output_files"], mDiffFit_00000018_out["output_files"], mDiffFit_00000019_out["output_files"], mDiffFit_00000020_out["output_files"], mDiffFit_00000189_out["output_files"], mDiffFit_00000021_out["output_files"], mDiffFit_00000022_out["output_files"], mDiffFit_00000187_out["output_files"], mDiffFit_00000042_out["output_files"], mDiffFit_00000043_out["output_files"], mDiffFit_00000044_out["output_files"], mDiffFit_00000045_out["output_files"], mDiffFit_00000046_out["output_files"], mDiffFit_00000047_out["output_files"], mDiffFit_00000048_out["output_files"], mDiffFit_00000049_out["output_files"], mDiffFit_00000050_out["output_files"], mDiffFit_00000051_out["output_files"], mDiffFit_00000052_out["output_files"], mDiffFit_00000053_out["output_files"], mDiffFit_00000054_out["output_files"], mDiffFit_00000055_out["output_files"], mDiffFit_00000056_out["output_files"], mDiffFit_00000076_out["output_files"], mDiffFit_00000077_out["output_files"], mDiffFit_00000078_out["output_files"], mDiffFit_00000079_out["output_files"], mDiffFit_00000080_out["output_files"], mDiffFit_00000081_out["output_files"], mDiffFit_00000082_out["output_files"], mDiffFit_00000083_out["output_files"], mDiffFit_00000084_out["output_files"], mDiffFit_00000085_out["output_files"], mDiffFit_00000086_out["output_files"], mDiffFit_00000087_out["output_files"], mDiffFit_00000088_out["output_files"], mDiffFit_00000089_out["output_files"], mDiffFit_00000176_out["output_files"], mDiffFit_00000182_out["output_files"], mDiffFit_00000186_out["output_files"], mDiffFit_00000193_out["output_files"], mDiffFit_00000090_out["output_files"], mDiffFit_00000172_out["output_files"], mDiffFit_00000177_out["output_files"], mDiffFit_00000184_out["output_files"], mDiffFit_00000195_out["output_files"], mDiffFit_00000104_out["output_files"], mDiffFit_00000111_out["output_files"], mDiffFit_00000132_out["output_files"], mDiffFit_00000134_out["output_files"], mDiffFit_00000112_out["output_files"], mDiffFit_00000129_out["output_files"], mDiffFit_00000118_out["output_files"], mDiffFit_00000116_out["output_files"], mDiffFit_00000109_out["output_files"], mDiffFit_00000106_out["output_files"], mDiffFit_00000125_out["output_files"], mDiffFit_00000122_out["output_files"], mDiffFit_00000126_out["output_files"], mDiffFit_00000131_out["output_files"], mDiffFit_00000117_out["output_files"], mDiffFit_00000138_out["output_files"], mDiffFit_00000145_out["output_files"], mDiffFit_00000166_out["output_files"], mDiffFit_00000168_out["output_files"], mDiffFit_00000146_out["output_files"], mDiffFit_00000163_out["output_files"], mDiffFit_00000152_out["output_files"], mDiffFit_00000150_out["output_files"], mDiffFit_00000143_out["output_files"], mDiffFit_00000140_out["output_files"], mDiffFit_00000159_out["output_files"], mDiffFit_00000156_out["output_files"], mDiffFit_00000160_out["output_files"], mDiffFit_00000165_out["output_files"], mDiffFit_00000151_out["output_files"], mDiffFit_00000185_out["output_files"], mDiffFit_00000178_out["output_files"], mDiffFit_00000181_out["output_files"], mConcatFit_00000023_out["output_files"], mImgtbl_00000032_out["output_files"], mConcatFit_00000057_out["output_files"], mImgtbl_00000066_out["output_files"], mConcatFit_00000091_out["output_files"], mImgtbl_00000100_out["output_files"], mConcatFit_00000113_out["output_files"], mImgtbl_00000119_out["output_files"], mConcatFit_00000147_out["output_files"], mImgtbl_00000153_out["output_files"], mAdd_00000033_out["output_files"], mAdd_00000067_out["output_files"], mAdd_00000101_out["output_files"], mAdd_00000124_out["output_files"], mAdd_00000158_out["output_files"], mBgModel_00000024_out["output_files"], mBgModel_00000058_out["output_files"], mBgModel_00000092_out["output_files"], mBgModel_00000128_out["output_files"], mBgModel_00000162_out["output_files"], mBackground_00000025_out["output_files"], mBackground_00000026_out["output_files"], mBackground_00000027_out["output_files"], mBackground_00000028_out["output_files"], mBackground_00000029_out["output_files"], mBackground_00000030_out["output_files"], mBackground_00000031_out["output_files"], mBackground_00000059_out["output_files"], mBackground_00000060_out["output_files"], mBackground_00000061_out["output_files"], mBackground_00000062_out["output_files"], mBackground_00000063_out["output_files"], mBackground_00000064_out["output_files"], mBackground_00000065_out["output_files"], mBackground_00000093_out["output_files"], mBackground_00000094_out["output_files"], mBackground_00000095_out["output_files"], mBackground_00000096_out["output_files"], mBackground_00000097_out["output_files"], mBackground_00000098_out["output_files"], mBackground_00000099_out["output_files"], mBackground_00000137_out["output_files"], mBackground_00000127_out["output_files"], mBackground_00000108_out["output_files"], mBackground_00000115_out["output_files"], mBackground_00000120_out["output_files"], mBackground_00000123_out["output_files"], mBackground_00000135_out["output_files"], mBackground_00000171_out["output_files"], mBackground_00000161_out["output_files"], mBackground_00000142_out["output_files"], mBackground_00000149_out["output_files"], mBackground_00000154_out["output_files"], mBackground_00000157_out["output_files"], mBackground_00000169_out["output_files"], mBackground_00000174_out["output_files"], mBackground_00000173_out["output_files"], mBackground_00000183_out["output_files"], mBackground_00000191_out["output_files"], mBackground_00000192_out["output_files"], mViewer_00000034_out["output_files"], mViewer_00000103_out["output_files"], mViewer_00000068_out["output_files"], mViewer_00000102_out["output_files"], mViewer_00000107_out["output_files"], mViewer_00000141_out["output_files"]),
	}
	wf_context["inputs"] = inputs | compile_output_files_in
	compile_output_files_in["name"] = "output"
	compile_output_files_out = _folder(compile_output_files_in, context, env)

	# Step ID:    compile_log_files
	compile_log_files_in = {
		"item": merge_flattened(mProject_00000001_out["out"], mProject_00000001_out["err"], mProject_00000002_out["out"], mProject_00000002_out["err"], mProject_00000003_out["out"], mProject_00000003_out["err"], mProject_00000004_out["out"], mProject_00000004_out["err"], mProject_00000005_out["out"], mProject_00000005_out["err"], mProject_00000006_out["out"], mProject_00000006_out["err"], mProject_00000007_out["out"], mProject_00000007_out["err"], mProject_00000035_out["out"], mProject_00000035_out["err"], mProject_00000036_out["out"], mProject_00000036_out["err"], mProject_00000037_out["out"], mProject_00000037_out["err"], mProject_00000038_out["out"], mProject_00000038_out["err"], mProject_00000039_out["out"], mProject_00000039_out["err"], mProject_00000040_out["out"], mProject_00000040_out["err"], mProject_00000041_out["out"], mProject_00000041_out["err"], mProject_00000069_out["out"], mProject_00000069_out["err"], mProject_00000070_out["out"], mProject_00000070_out["err"], mProject_00000071_out["out"], mProject_00000071_out["err"], mProject_00000072_out["out"], mProject_00000072_out["err"], mProject_00000073_out["out"], mProject_00000073_out["err"], mProject_00000074_out["out"], mProject_00000074_out["err"], mProject_00000075_out["out"], mProject_00000075_out["err"], mProject_00000105_out["out"], mProject_00000105_out["err"], mProject_00000110_out["out"], mProject_00000110_out["err"], mProject_00000114_out["out"], mProject_00000114_out["err"], mProject_00000121_out["out"], mProject_00000121_out["err"], mProject_00000130_out["out"], mProject_00000130_out["err"], mProject_00000133_out["out"], mProject_00000133_out["err"], mProject_00000136_out["out"], mProject_00000136_out["err"], mProject_00000139_out["out"], mProject_00000139_out["err"], mProject_00000144_out["out"], mProject_00000144_out["err"], mProject_00000148_out["out"], mProject_00000148_out["err"], mProject_00000155_out["out"], mProject_00000155_out["err"], mProject_00000164_out["out"], mProject_00000164_out["err"], mProject_00000167_out["out"], mProject_00000167_out["err"], mProject_00000170_out["out"], mProject_00000170_out["err"], mProject_00000175_out["out"], mProject_00000175_out["err"], mProject_00000179_out["out"], mProject_00000179_out["err"], mProject_00000180_out["out"], mProject_00000180_out["err"], mProject_00000188_out["out"], mProject_00000188_out["err"], mProject_00000194_out["out"], mProject_00000194_out["err"], mDiffFit_00000008_out["out"], mDiffFit_00000008_out["err"], mDiffFit_00000009_out["out"], mDiffFit_00000009_out["err"], mDiffFit_00000010_out["out"], mDiffFit_00000010_out["err"], mDiffFit_00000011_out["out"], mDiffFit_00000011_out["err"], mDiffFit_00000012_out["out"], mDiffFit_00000012_out["err"], mDiffFit_00000013_out["out"], mDiffFit_00000013_out["err"], mDiffFit_00000014_out["out"], mDiffFit_00000014_out["err"], mDiffFit_00000015_out["out"], mDiffFit_00000015_out["err"], mDiffFit_00000016_out["out"], mDiffFit_00000016_out["err"], mDiffFit_00000190_out["out"], mDiffFit_00000190_out["err"], mDiffFit_00000017_out["out"], mDiffFit_00000017_out["err"], mDiffFit_00000018_out["out"], mDiffFit_00000018_out["err"], mDiffFit_00000019_out["out"], mDiffFit_00000019_out["err"], mDiffFit_00000020_out["out"], mDiffFit_00000020_out["err"], mDiffFit_00000189_out["out"], mDiffFit_00000189_out["err"], mDiffFit_00000021_out["out"], mDiffFit_00000021_out["err"], mDiffFit_00000022_out["out"], mDiffFit_00000022_out["err"], mDiffFit_00000187_out["out"], mDiffFit_00000187_out["err"], mDiffFit_00000042_out["out"], mDiffFit_00000042_out["err"], mDiffFit_00000043_out["out"], mDiffFit_00000043_out["err"], mDiffFit_00000044_out["out"], mDiffFit_00000044_out["err"], mDiffFit_00000045_out["out"], mDiffFit_00000045_out["err"], mDiffFit_00000046_out["out"], mDiffFit_00000046_out["err"], mDiffFit_00000047_out["out"], mDiffFit_00000047_out["err"], mDiffFit_00000048_out["out"], mDiffFit_00000048_out["err"], mDiffFit_00000049_out["out"], mDiffFit_00000049_out["err"], mDiffFit_00000050_out["out"], mDiffFit_00000050_out["err"], mDiffFit_00000051_out["out"], mDiffFit_00000051_out["err"], mDiffFit_00000052_out["out"], mDiffFit_00000052_out["err"], mDiffFit_00000053_out["out"], mDiffFit_00000053_out["err"], mDiffFit_00000054_out["out"], mDiffFit_00000054_out["err"], mDiffFit_00000055_out["out"], mDiffFit_00000055_out["err"], mDiffFit_00000056_out["out"], mDiffFit_00000056_out["err"], mDiffFit_00000076_out["out"], mDiffFit_00000076_out["err"], mDiffFit_00000077_out["out"], mDiffFit_00000077_out["err"], mDiffFit_00000078_out["out"], mDiffFit_00000078_out["err"], mDiffFit_00000079_out["out"], mDiffFit_00000079_out["err"], mDiffFit_00000080_out["out"], mDiffFit_00000080_out["err"], mDiffFit_00000081_out["out"], mDiffFit_00000081_out["err"], mDiffFit_00000082_out["out"], mDiffFit_00000082_out["err"], mDiffFit_00000083_out["out"], mDiffFit_00000083_out["err"], mDiffFit_00000084_out["out"], mDiffFit_00000084_out["err"], mDiffFit_00000085_out["out"], mDiffFit_00000085_out["err"], mDiffFit_00000086_out["out"], mDiffFit_00000086_out["err"], mDiffFit_00000087_out["out"], mDiffFit_00000087_out["err"], mDiffFit_00000088_out["out"], mDiffFit_00000088_out["err"], mDiffFit_00000089_out["out"], mDiffFit_00000089_out["err"], mDiffFit_00000176_out["out"], mDiffFit_00000176_out["err"], mDiffFit_00000182_out["out"], mDiffFit_00000182_out["err"], mDiffFit_00000186_out["out"], mDiffFit_00000186_out["err"], mDiffFit_00000193_out["out"], mDiffFit_00000193_out["err"], mDiffFit_00000090_out["out"], mDiffFit_00000090_out["err"], mDiffFit_00000172_out["out"], mDiffFit_00000172_out["err"], mDiffFit_00000177_out["out"], mDiffFit_00000177_out["err"], mDiffFit_00000184_out["out"], mDiffFit_00000184_out["err"], mDiffFit_00000195_out["out"], mDiffFit_00000195_out["err"], mDiffFit_00000104_out["out"], mDiffFit_00000104_out["err"], mDiffFit_00000111_out["out"], mDiffFit_00000111_out["err"], mDiffFit_00000132_out["out"], mDiffFit_00000132_out["err"], mDiffFit_00000134_out["out"], mDiffFit_00000134_out["err"], mDiffFit_00000112_out["out"], mDiffFit_00000112_out["err"], mDiffFit_00000129_out["out"], mDiffFit_00000129_out["err"], mDiffFit_00000118_out["out"], mDiffFit_00000118_out["err"], mDiffFit_00000116_out["out"], mDiffFit_00000116_out["err"], mDiffFit_00000109_out["out"], mDiffFit_00000109_out["err"], mDiffFit_00000106_out["out"], mDiffFit_00000106_out["err"], mDiffFit_00000125_out["out"], mDiffFit_00000125_out["err"], mDiffFit_00000122_out["out"], mDiffFit_00000122_out["err"], mDiffFit_00000126_out["out"], mDiffFit_00000126_out["err"], mDiffFit_00000131_out["out"], mDiffFit_00000131_out["err"], mDiffFit_00000117_out["out"], mDiffFit_00000117_out["err"], mDiffFit_00000138_out["out"], mDiffFit_00000138_out["err"], mDiffFit_00000145_out["out"], mDiffFit_00000145_out["err"], mDiffFit_00000166_out["out"], mDiffFit_00000166_out["err"], mDiffFit_00000168_out["out"], mDiffFit_00000168_out["err"], mDiffFit_00000146_out["out"], mDiffFit_00000146_out["err"], mDiffFit_00000163_out["out"], mDiffFit_00000163_out["err"], mDiffFit_00000152_out["out"], mDiffFit_00000152_out["err"], mDiffFit_00000150_out["out"], mDiffFit_00000150_out["err"], mDiffFit_00000143_out["out"], mDiffFit_00000143_out["err"], mDiffFit_00000140_out["out"], mDiffFit_00000140_out["err"], mDiffFit_00000159_out["out"], mDiffFit_00000159_out["err"], mDiffFit_00000156_out["out"], mDiffFit_00000156_out["err"], mDiffFit_00000160_out["out"], mDiffFit_00000160_out["err"], mDiffFit_00000165_out["out"], mDiffFit_00000165_out["err"], mDiffFit_00000151_out["out"], mDiffFit_00000151_out["err"], mDiffFit_00000185_out["out"], mDiffFit_00000185_out["err"], mDiffFit_00000178_out["out"], mDiffFit_00000178_out["err"], mDiffFit_00000181_out["out"], mDiffFit_00000181_out["err"], mConcatFit_00000023_out["out"], mConcatFit_00000023_out["err"], mImgtbl_00000032_out["out"], mImgtbl_00000032_out["err"], mConcatFit_00000057_out["out"], mConcatFit_00000057_out["err"], mImgtbl_00000066_out["out"], mImgtbl_00000066_out["err"], mConcatFit_00000091_out["out"], mConcatFit_00000091_out["err"], mImgtbl_00000100_out["out"], mImgtbl_00000100_out["err"], mConcatFit_00000113_out["out"], mConcatFit_00000113_out["err"], mImgtbl_00000119_out["out"], mImgtbl_00000119_out["err"], mConcatFit_00000147_out["out"], mConcatFit_00000147_out["err"], mImgtbl_00000153_out["out"], mImgtbl_00000153_out["err"], mAdd_00000033_out["out"], mAdd_00000033_out["err"], mAdd_00000067_out["out"], mAdd_00000067_out["err"], mAdd_00000101_out["out"], mAdd_00000101_out["err"], mAdd_00000124_out["out"], mAdd_00000124_out["err"], mAdd_00000158_out["out"], mAdd_00000158_out["err"], mBgModel_00000024_out["out"], mBgModel_00000024_out["err"], mBgModel_00000058_out["out"], mBgModel_00000058_out["err"], mBgModel_00000092_out["out"], mBgModel_00000092_out["err"], mBgModel_00000128_out["out"], mBgModel_00000128_out["err"], mBgModel_00000162_out["out"], mBgModel_00000162_out["err"], mBackground_00000025_out["out"], mBackground_00000025_out["err"], mBackground_00000026_out["out"], mBackground_00000026_out["err"], mBackground_00000027_out["out"], mBackground_00000027_out["err"], mBackground_00000028_out["out"], mBackground_00000028_out["err"], mBackground_00000029_out["out"], mBackground_00000029_out["err"], mBackground_00000030_out["out"], mBackground_00000030_out["err"], mBackground_00000031_out["out"], mBackground_00000031_out["err"], mBackground_00000059_out["out"], mBackground_00000059_out["err"], mBackground_00000060_out["out"], mBackground_00000060_out["err"], mBackground_00000061_out["out"], mBackground_00000061_out["err"], mBackground_00000062_out["out"], mBackground_00000062_out["err"], mBackground_00000063_out["out"], mBackground_00000063_out["err"], mBackground_00000064_out["out"], mBackground_00000064_out["err"], mBackground_00000065_out["out"], mBackground_00000065_out["err"], mBackground_00000093_out["out"], mBackground_00000093_out["err"], mBackground_00000094_out["out"], mBackground_00000094_out["err"], mBackground_00000095_out["out"], mBackground_00000095_out["err"], mBackground_00000096_out["out"], mBackground_00000096_out["err"], mBackground_00000097_out["out"], mBackground_00000097_out["err"], mBackground_00000098_out["out"], mBackground_00000098_out["err"], mBackground_00000099_out["out"], mBackground_00000099_out["err"], mBackground_00000137_out["out"], mBackground_00000137_out["err"], mBackground_00000127_out["out"], mBackground_00000127_out["err"], mBackground_00000108_out["out"], mBackground_00000108_out["err"], mBackground_00000115_out["out"], mBackground_00000115_out["err"], mBackground_00000120_out["out"], mBackground_00000120_out["err"], mBackground_00000123_out["out"], mBackground_00000123_out["err"], mBackground_00000135_out["out"], mBackground_00000135_out["err"], mBackground_00000171_out["out"], mBackground_00000171_out["err"], mBackground_00000161_out["out"], mBackground_00000161_out["err"], mBackground_00000142_out["out"], mBackground_00000142_out["err"], mBackground_00000149_out["out"], mBackground_00000149_out["err"], mBackground_00000154_out["out"], mBackground_00000154_out["err"], mBackground_00000157_out["out"], mBackground_00000157_out["err"], mBackground_00000169_out["out"], mBackground_00000169_out["err"], mBackground_00000174_out["out"], mBackground_00000174_out["err"], mBackground_00000173_out["out"], mBackground_00000173_out["err"], mBackground_00000183_out["out"], mBackground_00000183_out["err"], mBackground_00000191_out["out"], mBackground_00000191_out["err"], mBackground_00000192_out["out"], mBackground_00000192_out["err"], mViewer_00000034_out["out"], mViewer_00000034_out["err"], mViewer_00000103_out["out"], mViewer_00000103_out["err"], mViewer_00000068_out["out"], mViewer_00000068_out["err"], mViewer_00000102_out["out"], mViewer_00000102_out["err"], mViewer_00000107_out["out"], mViewer_00000107_out["err"], mViewer_00000141_out["out"], mViewer_00000141_out["err"]),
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
