import dask, subprocess
from CWL2DASK.scripting import (
	checkout,
	finalize,
	js_eval,
	process_cli_args,
)
from dask.distributed import Client

from dask_jobqueue.slurm import SLURMCluster


@dask.delayed
def _no_op(input_obj: dict, context: dict, env: dict) -> dict:
	"""
	class: CommandLineTool
	"""
	# Expression functions: js_eval should be replaced with Python
	def outputs_output_int(context, cwd):
		return js_eval("inputs.input_int", context)

	# Create a clean temporary working directory and fitted environment dict
	tool_env, cwd = checkout(env)

	# Gather inputs in their correct format
	inputs = {}
	inputs.update(input_obj)
	tool_context = {"inputs": inputs} | context

	# Ready the commandline and execute the tool
	cmd = [":"]
	print("Running:", *cmd)
	subprocess.run(
		args=cmd,
		env=tool_env,
		cwd=cwd,
		shell=True,
	)

	# Collect and generate outputs
	return {
		"output_int": outputs_output_int(tool_context, cwd),
	}


def _serial_no_op_wf(input_obj: dict, context: dict, env: dict) -> dict:
	"""
	class: Workflow
	"""
	# Create a clean temporary working directory and switch to it
	workflow_env, cwd = checkout(env)

	# Gather inputs in their correct format
	inputs = {
		"i": 10,
	}
	inputs.update(input_obj)
	wf_context = {"inputs": inputs} | context

	# Step ID:    step1
	step1_in = {
		"input_int": inputs["i"],
	}
	step1_out = _no_op(step1_in, context, env)

	# Step ID:    step2
	step2_in = {
		"input_int": step1_out["output_int"],
	}
	step2_out = _no_op(step2_in, context, env)

	# Step ID:    step3
	step3_in = {
		"input_int": step2_out["output_int"],
	}
	step3_out = _no_op(step3_in, context, env)

	# Step ID:    step4
	step4_in = {
		"input_int": step3_out["output_int"],
	}
	step4_out = _no_op(step4_in, context, env)

	# Step ID:    step5
	step5_in = {
		"input_int": step4_out["output_int"],
	}
	step5_out = _no_op(step5_in, context, env)

	# Step ID:    step6
	step6_in = {
		"input_int": step5_out["output_int"],
	}
	step6_out = _no_op(step6_in, context, env)

	# Step ID:    step7
	step7_in = {
		"input_int": step6_out["output_int"],
	}
	step7_out = _no_op(step7_in, context, env)

	# Step ID:    step8
	step8_in = {
		"input_int": step7_out["output_int"],
	}
	step8_out = _no_op(step8_in, context, env)

	# Step ID:    step9
	step9_in = {
		"input_int": step8_out["output_int"],
	}
	step9_out = _no_op(step9_in, context, env)

	# Step ID:    step10
	step10_in = {
		"input_int": step9_out["output_int"],
	}
	step10_out = _no_op(step10_in, context, env)

	# Step ID:    step11
	step11_in = {
		"input_int": step10_out["output_int"],
	}
	step11_out = _no_op(step11_in, context, env)

	# Step ID:    step12
	step12_in = {
		"input_int": step11_out["output_int"],
	}
	step12_out = _no_op(step12_in, context, env)

	# Step ID:    step13
	step13_in = {
		"input_int": step12_out["output_int"],
	}
	step13_out = _no_op(step13_in, context, env)

	# Step ID:    step14
	step14_in = {
		"input_int": step13_out["output_int"],
	}
	step14_out = _no_op(step14_in, context, env)

	# Step ID:    step15
	step15_in = {
		"input_int": step14_out["output_int"],
	}
	step15_out = _no_op(step15_in, context, env)

	# Step ID:    step16
	step16_in = {
		"input_int": step15_out["output_int"],
	}
	step16_out = _no_op(step16_in, context, env)

	# Step ID:    step17
	step17_in = {
		"input_int": step16_out["output_int"],
	}
	step17_out = _no_op(step17_in, context, env)

	# Step ID:    step18
	step18_in = {
		"input_int": step17_out["output_int"],
	}
	step18_out = _no_op(step18_in, context, env)

	# Step ID:    step19
	step19_in = {
		"input_int": step18_out["output_int"],
	}
	step19_out = _no_op(step19_in, context, env)

	# Step ID:    step20
	step20_in = {
		"input_int": step19_out["output_int"],
	}
	step20_out = _no_op(step20_in, context, env)

	# Step ID:    step21
	step21_in = {
		"input_int": step20_out["output_int"],
	}
	step21_out = _no_op(step21_in, context, env)

	# Step ID:    step22
	step22_in = {
		"input_int": step21_out["output_int"],
	}
	step22_out = _no_op(step22_in, context, env)

	# Step ID:    step23
	step23_in = {
		"input_int": step22_out["output_int"],
	}
	step23_out = _no_op(step23_in, context, env)

	# Step ID:    step24
	step24_in = {
		"input_int": step23_out["output_int"],
	}
	step24_out = _no_op(step24_in, context, env)

	# Step ID:    step25
	step25_in = {
		"input_int": step24_out["output_int"],
	}
	step25_out = _no_op(step25_in, context, env)

	# Step ID:    step26
	step26_in = {
		"input_int": step25_out["output_int"],
	}
	step26_out = _no_op(step26_in, context, env)

	# Step ID:    step27
	step27_in = {
		"input_int": step26_out["output_int"],
	}
	step27_out = _no_op(step27_in, context, env)

	# Step ID:    step28
	step28_in = {
		"input_int": step27_out["output_int"],
	}
	step28_out = _no_op(step28_in, context, env)

	# Step ID:    step29
	step29_in = {
		"input_int": step28_out["output_int"],
	}
	step29_out = _no_op(step29_in, context, env)

	# Step ID:    step30
	step30_in = {
		"input_int": step29_out["output_int"],
	}
	step30_out = _no_op(step30_in, context, env)

	# Step ID:    step31
	step31_in = {
		"input_int": step30_out["output_int"],
	}
	step31_out = _no_op(step31_in, context, env)

	# Step ID:    step32
	step32_in = {
		"input_int": step31_out["output_int"],
	}
	step32_out = _no_op(step32_in, context, env)

	# Step ID:    step33
	step33_in = {
		"input_int": step32_out["output_int"],
	}
	step33_out = _no_op(step33_in, context, env)

	# Step ID:    step34
	step34_in = {
		"input_int": step33_out["output_int"],
	}
	step34_out = _no_op(step34_in, context, env)

	# Step ID:    step35
	step35_in = {
		"input_int": step34_out["output_int"],
	}
	step35_out = _no_op(step35_in, context, env)

	# Step ID:    step36
	step36_in = {
		"input_int": step35_out["output_int"],
	}
	step36_out = _no_op(step36_in, context, env)

	# Step ID:    step37
	step37_in = {
		"input_int": step36_out["output_int"],
	}
	step37_out = _no_op(step37_in, context, env)

	# Step ID:    step38
	step38_in = {
		"input_int": step37_out["output_int"],
	}
	step38_out = _no_op(step38_in, context, env)

	# Step ID:    step39
	step39_in = {
		"input_int": step38_out["output_int"],
	}
	step39_out = _no_op(step39_in, context, env)

	# Step ID:    step40
	step40_in = {
		"input_int": step39_out["output_int"],
	}
	step40_out = _no_op(step40_in, context, env)

	# Step ID:    step41
	step41_in = {
		"input_int": step40_out["output_int"],
	}
	step41_out = _no_op(step41_in, context, env)

	# Step ID:    step42
	step42_in = {
		"input_int": step41_out["output_int"],
	}
	step42_out = _no_op(step42_in, context, env)

	# Step ID:    step43
	step43_in = {
		"input_int": step42_out["output_int"],
	}
	step43_out = _no_op(step43_in, context, env)

	# Step ID:    step44
	step44_in = {
		"input_int": step43_out["output_int"],
	}
	step44_out = _no_op(step44_in, context, env)

	# Step ID:    step45
	step45_in = {
		"input_int": step44_out["output_int"],
	}
	step45_out = _no_op(step45_in, context, env)

	# Step ID:    step46
	step46_in = {
		"input_int": step45_out["output_int"],
	}
	step46_out = _no_op(step46_in, context, env)

	# Step ID:    step47
	step47_in = {
		"input_int": step46_out["output_int"],
	}
	step47_out = _no_op(step47_in, context, env)

	# Step ID:    step48
	step48_in = {
		"input_int": step47_out["output_int"],
	}
	step48_out = _no_op(step48_in, context, env)

	# Step ID:    step49
	step49_in = {
		"input_int": step48_out["output_int"],
	}
	step49_out = _no_op(step49_in, context, env)

	# Step ID:    step50
	step50_in = {
		"input_int": step49_out["output_int"],
	}
	step50_out = _no_op(step50_in, context, env)

	# Compute outputs
	return {
		"output_int": step50_out["output_int"],
	}


def main():
	# Process program parameters
	input_obj, env, preserve_tmpdir = process_cli_args()

	# Initialize cluster
	# NOTE: Memory argument is forced by the SLURMCluster 
	# initializer. This causes problems on systems that disable
	# setting memory requirements (DAS6 has this restriction). The
	# band-aid is to ignore the memory setting line with
	# 'job_directives_skip'.
	cluster = SLURMCluster(
		cores=1,
		memory="16GB",
		walltime="00:15:00",
		job_directives_skip=['--mem']
	)
	cluster.scale(2)
	client = Client(cluster)

	# Submit to DASK
	result = client.compute(_serial_no_op_wf(input_obj, {}, env)).result()
	print(finalize(result, env, preserve_tmpdir))

if __name__ == "__main__":
	main()
