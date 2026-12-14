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

	# Step ID:    step51
	step51_in = {
		"input_int": step50_out["output_int"],
	}
	step51_out = _no_op(step51_in, context, env)

	# Step ID:    step52
	step52_in = {
		"input_int": step51_out["output_int"],
	}
	step52_out = _no_op(step52_in, context, env)

	# Step ID:    step53
	step53_in = {
		"input_int": step52_out["output_int"],
	}
	step53_out = _no_op(step53_in, context, env)

	# Step ID:    step54
	step54_in = {
		"input_int": step53_out["output_int"],
	}
	step54_out = _no_op(step54_in, context, env)

	# Step ID:    step55
	step55_in = {
		"input_int": step54_out["output_int"],
	}
	step55_out = _no_op(step55_in, context, env)

	# Step ID:    step56
	step56_in = {
		"input_int": step55_out["output_int"],
	}
	step56_out = _no_op(step56_in, context, env)

	# Step ID:    step57
	step57_in = {
		"input_int": step56_out["output_int"],
	}
	step57_out = _no_op(step57_in, context, env)

	# Step ID:    step58
	step58_in = {
		"input_int": step57_out["output_int"],
	}
	step58_out = _no_op(step58_in, context, env)

	# Step ID:    step59
	step59_in = {
		"input_int": step58_out["output_int"],
	}
	step59_out = _no_op(step59_in, context, env)

	# Step ID:    step60
	step60_in = {
		"input_int": step59_out["output_int"],
	}
	step60_out = _no_op(step60_in, context, env)

	# Step ID:    step61
	step61_in = {
		"input_int": step60_out["output_int"],
	}
	step61_out = _no_op(step61_in, context, env)

	# Step ID:    step62
	step62_in = {
		"input_int": step61_out["output_int"],
	}
	step62_out = _no_op(step62_in, context, env)

	# Step ID:    step63
	step63_in = {
		"input_int": step62_out["output_int"],
	}
	step63_out = _no_op(step63_in, context, env)

	# Step ID:    step64
	step64_in = {
		"input_int": step63_out["output_int"],
	}
	step64_out = _no_op(step64_in, context, env)

	# Step ID:    step65
	step65_in = {
		"input_int": step64_out["output_int"],
	}
	step65_out = _no_op(step65_in, context, env)

	# Step ID:    step66
	step66_in = {
		"input_int": step65_out["output_int"],
	}
	step66_out = _no_op(step66_in, context, env)

	# Step ID:    step67
	step67_in = {
		"input_int": step66_out["output_int"],
	}
	step67_out = _no_op(step67_in, context, env)

	# Step ID:    step68
	step68_in = {
		"input_int": step67_out["output_int"],
	}
	step68_out = _no_op(step68_in, context, env)

	# Step ID:    step69
	step69_in = {
		"input_int": step68_out["output_int"],
	}
	step69_out = _no_op(step69_in, context, env)

	# Step ID:    step70
	step70_in = {
		"input_int": step69_out["output_int"],
	}
	step70_out = _no_op(step70_in, context, env)

	# Step ID:    step71
	step71_in = {
		"input_int": step70_out["output_int"],
	}
	step71_out = _no_op(step71_in, context, env)

	# Step ID:    step72
	step72_in = {
		"input_int": step71_out["output_int"],
	}
	step72_out = _no_op(step72_in, context, env)

	# Step ID:    step73
	step73_in = {
		"input_int": step72_out["output_int"],
	}
	step73_out = _no_op(step73_in, context, env)

	# Step ID:    step74
	step74_in = {
		"input_int": step73_out["output_int"],
	}
	step74_out = _no_op(step74_in, context, env)

	# Step ID:    step75
	step75_in = {
		"input_int": step74_out["output_int"],
	}
	step75_out = _no_op(step75_in, context, env)

	# Step ID:    step76
	step76_in = {
		"input_int": step75_out["output_int"],
	}
	step76_out = _no_op(step76_in, context, env)

	# Step ID:    step77
	step77_in = {
		"input_int": step76_out["output_int"],
	}
	step77_out = _no_op(step77_in, context, env)

	# Step ID:    step78
	step78_in = {
		"input_int": step77_out["output_int"],
	}
	step78_out = _no_op(step78_in, context, env)

	# Step ID:    step79
	step79_in = {
		"input_int": step78_out["output_int"],
	}
	step79_out = _no_op(step79_in, context, env)

	# Step ID:    step80
	step80_in = {
		"input_int": step79_out["output_int"],
	}
	step80_out = _no_op(step80_in, context, env)

	# Step ID:    step81
	step81_in = {
		"input_int": step80_out["output_int"],
	}
	step81_out = _no_op(step81_in, context, env)

	# Step ID:    step82
	step82_in = {
		"input_int": step81_out["output_int"],
	}
	step82_out = _no_op(step82_in, context, env)

	# Step ID:    step83
	step83_in = {
		"input_int": step82_out["output_int"],
	}
	step83_out = _no_op(step83_in, context, env)

	# Step ID:    step84
	step84_in = {
		"input_int": step83_out["output_int"],
	}
	step84_out = _no_op(step84_in, context, env)

	# Step ID:    step85
	step85_in = {
		"input_int": step84_out["output_int"],
	}
	step85_out = _no_op(step85_in, context, env)

	# Step ID:    step86
	step86_in = {
		"input_int": step85_out["output_int"],
	}
	step86_out = _no_op(step86_in, context, env)

	# Step ID:    step87
	step87_in = {
		"input_int": step86_out["output_int"],
	}
	step87_out = _no_op(step87_in, context, env)

	# Step ID:    step88
	step88_in = {
		"input_int": step87_out["output_int"],
	}
	step88_out = _no_op(step88_in, context, env)

	# Step ID:    step89
	step89_in = {
		"input_int": step88_out["output_int"],
	}
	step89_out = _no_op(step89_in, context, env)

	# Step ID:    step90
	step90_in = {
		"input_int": step89_out["output_int"],
	}
	step90_out = _no_op(step90_in, context, env)

	# Step ID:    step91
	step91_in = {
		"input_int": step90_out["output_int"],
	}
	step91_out = _no_op(step91_in, context, env)

	# Step ID:    step92
	step92_in = {
		"input_int": step91_out["output_int"],
	}
	step92_out = _no_op(step92_in, context, env)

	# Step ID:    step93
	step93_in = {
		"input_int": step92_out["output_int"],
	}
	step93_out = _no_op(step93_in, context, env)

	# Step ID:    step94
	step94_in = {
		"input_int": step93_out["output_int"],
	}
	step94_out = _no_op(step94_in, context, env)

	# Step ID:    step95
	step95_in = {
		"input_int": step94_out["output_int"],
	}
	step95_out = _no_op(step95_in, context, env)

	# Step ID:    step96
	step96_in = {
		"input_int": step95_out["output_int"],
	}
	step96_out = _no_op(step96_in, context, env)

	# Step ID:    step97
	step97_in = {
		"input_int": step96_out["output_int"],
	}
	step97_out = _no_op(step97_in, context, env)

	# Step ID:    step98
	step98_in = {
		"input_int": step97_out["output_int"],
	}
	step98_out = _no_op(step98_in, context, env)

	# Step ID:    step99
	step99_in = {
		"input_int": step98_out["output_int"],
	}
	step99_out = _no_op(step99_in, context, env)

	# Step ID:    step100
	step100_in = {
		"input_int": step99_out["output_int"],
	}
	step100_out = _no_op(step100_in, context, env)

	# Step ID:    step101
	step101_in = {
		"input_int": step100_out["output_int"],
	}
	step101_out = _no_op(step101_in, context, env)

	# Step ID:    step102
	step102_in = {
		"input_int": step101_out["output_int"],
	}
	step102_out = _no_op(step102_in, context, env)

	# Step ID:    step103
	step103_in = {
		"input_int": step102_out["output_int"],
	}
	step103_out = _no_op(step103_in, context, env)

	# Step ID:    step104
	step104_in = {
		"input_int": step103_out["output_int"],
	}
	step104_out = _no_op(step104_in, context, env)

	# Step ID:    step105
	step105_in = {
		"input_int": step104_out["output_int"],
	}
	step105_out = _no_op(step105_in, context, env)

	# Step ID:    step106
	step106_in = {
		"input_int": step105_out["output_int"],
	}
	step106_out = _no_op(step106_in, context, env)

	# Step ID:    step107
	step107_in = {
		"input_int": step106_out["output_int"],
	}
	step107_out = _no_op(step107_in, context, env)

	# Step ID:    step108
	step108_in = {
		"input_int": step107_out["output_int"],
	}
	step108_out = _no_op(step108_in, context, env)

	# Step ID:    step109
	step109_in = {
		"input_int": step108_out["output_int"],
	}
	step109_out = _no_op(step109_in, context, env)

	# Step ID:    step110
	step110_in = {
		"input_int": step109_out["output_int"],
	}
	step110_out = _no_op(step110_in, context, env)

	# Step ID:    step111
	step111_in = {
		"input_int": step110_out["output_int"],
	}
	step111_out = _no_op(step111_in, context, env)

	# Step ID:    step112
	step112_in = {
		"input_int": step111_out["output_int"],
	}
	step112_out = _no_op(step112_in, context, env)

	# Step ID:    step113
	step113_in = {
		"input_int": step112_out["output_int"],
	}
	step113_out = _no_op(step113_in, context, env)

	# Step ID:    step114
	step114_in = {
		"input_int": step113_out["output_int"],
	}
	step114_out = _no_op(step114_in, context, env)

	# Step ID:    step115
	step115_in = {
		"input_int": step114_out["output_int"],
	}
	step115_out = _no_op(step115_in, context, env)

	# Step ID:    step116
	step116_in = {
		"input_int": step115_out["output_int"],
	}
	step116_out = _no_op(step116_in, context, env)

	# Step ID:    step117
	step117_in = {
		"input_int": step116_out["output_int"],
	}
	step117_out = _no_op(step117_in, context, env)

	# Step ID:    step118
	step118_in = {
		"input_int": step117_out["output_int"],
	}
	step118_out = _no_op(step118_in, context, env)

	# Step ID:    step119
	step119_in = {
		"input_int": step118_out["output_int"],
	}
	step119_out = _no_op(step119_in, context, env)

	# Step ID:    step120
	step120_in = {
		"input_int": step119_out["output_int"],
	}
	step120_out = _no_op(step120_in, context, env)

	# Step ID:    step121
	step121_in = {
		"input_int": step120_out["output_int"],
	}
	step121_out = _no_op(step121_in, context, env)

	# Step ID:    step122
	step122_in = {
		"input_int": step121_out["output_int"],
	}
	step122_out = _no_op(step122_in, context, env)

	# Step ID:    step123
	step123_in = {
		"input_int": step122_out["output_int"],
	}
	step123_out = _no_op(step123_in, context, env)

	# Step ID:    step124
	step124_in = {
		"input_int": step123_out["output_int"],
	}
	step124_out = _no_op(step124_in, context, env)

	# Step ID:    step125
	step125_in = {
		"input_int": step124_out["output_int"],
	}
	step125_out = _no_op(step125_in, context, env)

	# Step ID:    step126
	step126_in = {
		"input_int": step125_out["output_int"],
	}
	step126_out = _no_op(step126_in, context, env)

	# Step ID:    step127
	step127_in = {
		"input_int": step126_out["output_int"],
	}
	step127_out = _no_op(step127_in, context, env)

	# Step ID:    step128
	step128_in = {
		"input_int": step127_out["output_int"],
	}
	step128_out = _no_op(step128_in, context, env)

	# Step ID:    step129
	step129_in = {
		"input_int": step128_out["output_int"],
	}
	step129_out = _no_op(step129_in, context, env)

	# Step ID:    step130
	step130_in = {
		"input_int": step129_out["output_int"],
	}
	step130_out = _no_op(step130_in, context, env)

	# Step ID:    step131
	step131_in = {
		"input_int": step130_out["output_int"],
	}
	step131_out = _no_op(step131_in, context, env)

	# Step ID:    step132
	step132_in = {
		"input_int": step131_out["output_int"],
	}
	step132_out = _no_op(step132_in, context, env)

	# Step ID:    step133
	step133_in = {
		"input_int": step132_out["output_int"],
	}
	step133_out = _no_op(step133_in, context, env)

	# Step ID:    step134
	step134_in = {
		"input_int": step133_out["output_int"],
	}
	step134_out = _no_op(step134_in, context, env)

	# Step ID:    step135
	step135_in = {
		"input_int": step134_out["output_int"],
	}
	step135_out = _no_op(step135_in, context, env)

	# Step ID:    step136
	step136_in = {
		"input_int": step135_out["output_int"],
	}
	step136_out = _no_op(step136_in, context, env)

	# Step ID:    step137
	step137_in = {
		"input_int": step136_out["output_int"],
	}
	step137_out = _no_op(step137_in, context, env)

	# Step ID:    step138
	step138_in = {
		"input_int": step137_out["output_int"],
	}
	step138_out = _no_op(step138_in, context, env)

	# Step ID:    step139
	step139_in = {
		"input_int": step138_out["output_int"],
	}
	step139_out = _no_op(step139_in, context, env)

	# Step ID:    step140
	step140_in = {
		"input_int": step139_out["output_int"],
	}
	step140_out = _no_op(step140_in, context, env)

	# Step ID:    step141
	step141_in = {
		"input_int": step140_out["output_int"],
	}
	step141_out = _no_op(step141_in, context, env)

	# Step ID:    step142
	step142_in = {
		"input_int": step141_out["output_int"],
	}
	step142_out = _no_op(step142_in, context, env)

	# Step ID:    step143
	step143_in = {
		"input_int": step142_out["output_int"],
	}
	step143_out = _no_op(step143_in, context, env)

	# Step ID:    step144
	step144_in = {
		"input_int": step143_out["output_int"],
	}
	step144_out = _no_op(step144_in, context, env)

	# Step ID:    step145
	step145_in = {
		"input_int": step144_out["output_int"],
	}
	step145_out = _no_op(step145_in, context, env)

	# Step ID:    step146
	step146_in = {
		"input_int": step145_out["output_int"],
	}
	step146_out = _no_op(step146_in, context, env)

	# Step ID:    step147
	step147_in = {
		"input_int": step146_out["output_int"],
	}
	step147_out = _no_op(step147_in, context, env)

	# Step ID:    step148
	step148_in = {
		"input_int": step147_out["output_int"],
	}
	step148_out = _no_op(step148_in, context, env)

	# Step ID:    step149
	step149_in = {
		"input_int": step148_out["output_int"],
	}
	step149_out = _no_op(step149_in, context, env)

	# Step ID:    step150
	step150_in = {
		"input_int": step149_out["output_int"],
	}
	step150_out = _no_op(step150_in, context, env)

	# Step ID:    step151
	step151_in = {
		"input_int": step150_out["output_int"],
	}
	step151_out = _no_op(step151_in, context, env)

	# Step ID:    step152
	step152_in = {
		"input_int": step151_out["output_int"],
	}
	step152_out = _no_op(step152_in, context, env)

	# Step ID:    step153
	step153_in = {
		"input_int": step152_out["output_int"],
	}
	step153_out = _no_op(step153_in, context, env)

	# Step ID:    step154
	step154_in = {
		"input_int": step153_out["output_int"],
	}
	step154_out = _no_op(step154_in, context, env)

	# Step ID:    step155
	step155_in = {
		"input_int": step154_out["output_int"],
	}
	step155_out = _no_op(step155_in, context, env)

	# Step ID:    step156
	step156_in = {
		"input_int": step155_out["output_int"],
	}
	step156_out = _no_op(step156_in, context, env)

	# Step ID:    step157
	step157_in = {
		"input_int": step156_out["output_int"],
	}
	step157_out = _no_op(step157_in, context, env)

	# Step ID:    step158
	step158_in = {
		"input_int": step157_out["output_int"],
	}
	step158_out = _no_op(step158_in, context, env)

	# Step ID:    step159
	step159_in = {
		"input_int": step158_out["output_int"],
	}
	step159_out = _no_op(step159_in, context, env)

	# Step ID:    step160
	step160_in = {
		"input_int": step159_out["output_int"],
	}
	step160_out = _no_op(step160_in, context, env)

	# Step ID:    step161
	step161_in = {
		"input_int": step160_out["output_int"],
	}
	step161_out = _no_op(step161_in, context, env)

	# Step ID:    step162
	step162_in = {
		"input_int": step161_out["output_int"],
	}
	step162_out = _no_op(step162_in, context, env)

	# Step ID:    step163
	step163_in = {
		"input_int": step162_out["output_int"],
	}
	step163_out = _no_op(step163_in, context, env)

	# Step ID:    step164
	step164_in = {
		"input_int": step163_out["output_int"],
	}
	step164_out = _no_op(step164_in, context, env)

	# Step ID:    step165
	step165_in = {
		"input_int": step164_out["output_int"],
	}
	step165_out = _no_op(step165_in, context, env)

	# Step ID:    step166
	step166_in = {
		"input_int": step165_out["output_int"],
	}
	step166_out = _no_op(step166_in, context, env)

	# Step ID:    step167
	step167_in = {
		"input_int": step166_out["output_int"],
	}
	step167_out = _no_op(step167_in, context, env)

	# Step ID:    step168
	step168_in = {
		"input_int": step167_out["output_int"],
	}
	step168_out = _no_op(step168_in, context, env)

	# Step ID:    step169
	step169_in = {
		"input_int": step168_out["output_int"],
	}
	step169_out = _no_op(step169_in, context, env)

	# Step ID:    step170
	step170_in = {
		"input_int": step169_out["output_int"],
	}
	step170_out = _no_op(step170_in, context, env)

	# Step ID:    step171
	step171_in = {
		"input_int": step170_out["output_int"],
	}
	step171_out = _no_op(step171_in, context, env)

	# Step ID:    step172
	step172_in = {
		"input_int": step171_out["output_int"],
	}
	step172_out = _no_op(step172_in, context, env)

	# Step ID:    step173
	step173_in = {
		"input_int": step172_out["output_int"],
	}
	step173_out = _no_op(step173_in, context, env)

	# Step ID:    step174
	step174_in = {
		"input_int": step173_out["output_int"],
	}
	step174_out = _no_op(step174_in, context, env)

	# Step ID:    step175
	step175_in = {
		"input_int": step174_out["output_int"],
	}
	step175_out = _no_op(step175_in, context, env)

	# Step ID:    step176
	step176_in = {
		"input_int": step175_out["output_int"],
	}
	step176_out = _no_op(step176_in, context, env)

	# Step ID:    step177
	step177_in = {
		"input_int": step176_out["output_int"],
	}
	step177_out = _no_op(step177_in, context, env)

	# Step ID:    step178
	step178_in = {
		"input_int": step177_out["output_int"],
	}
	step178_out = _no_op(step178_in, context, env)

	# Step ID:    step179
	step179_in = {
		"input_int": step178_out["output_int"],
	}
	step179_out = _no_op(step179_in, context, env)

	# Step ID:    step180
	step180_in = {
		"input_int": step179_out["output_int"],
	}
	step180_out = _no_op(step180_in, context, env)

	# Step ID:    step181
	step181_in = {
		"input_int": step180_out["output_int"],
	}
	step181_out = _no_op(step181_in, context, env)

	# Step ID:    step182
	step182_in = {
		"input_int": step181_out["output_int"],
	}
	step182_out = _no_op(step182_in, context, env)

	# Step ID:    step183
	step183_in = {
		"input_int": step182_out["output_int"],
	}
	step183_out = _no_op(step183_in, context, env)

	# Step ID:    step184
	step184_in = {
		"input_int": step183_out["output_int"],
	}
	step184_out = _no_op(step184_in, context, env)

	# Step ID:    step185
	step185_in = {
		"input_int": step184_out["output_int"],
	}
	step185_out = _no_op(step185_in, context, env)

	# Step ID:    step186
	step186_in = {
		"input_int": step185_out["output_int"],
	}
	step186_out = _no_op(step186_in, context, env)

	# Step ID:    step187
	step187_in = {
		"input_int": step186_out["output_int"],
	}
	step187_out = _no_op(step187_in, context, env)

	# Step ID:    step188
	step188_in = {
		"input_int": step187_out["output_int"],
	}
	step188_out = _no_op(step188_in, context, env)

	# Step ID:    step189
	step189_in = {
		"input_int": step188_out["output_int"],
	}
	step189_out = _no_op(step189_in, context, env)

	# Step ID:    step190
	step190_in = {
		"input_int": step189_out["output_int"],
	}
	step190_out = _no_op(step190_in, context, env)

	# Step ID:    step191
	step191_in = {
		"input_int": step190_out["output_int"],
	}
	step191_out = _no_op(step191_in, context, env)

	# Step ID:    step192
	step192_in = {
		"input_int": step191_out["output_int"],
	}
	step192_out = _no_op(step192_in, context, env)

	# Step ID:    step193
	step193_in = {
		"input_int": step192_out["output_int"],
	}
	step193_out = _no_op(step193_in, context, env)

	# Step ID:    step194
	step194_in = {
		"input_int": step193_out["output_int"],
	}
	step194_out = _no_op(step194_in, context, env)

	# Step ID:    step195
	step195_in = {
		"input_int": step194_out["output_int"],
	}
	step195_out = _no_op(step195_in, context, env)

	# Step ID:    step196
	step196_in = {
		"input_int": step195_out["output_int"],
	}
	step196_out = _no_op(step196_in, context, env)

	# Step ID:    step197
	step197_in = {
		"input_int": step196_out["output_int"],
	}
	step197_out = _no_op(step197_in, context, env)

	# Step ID:    step198
	step198_in = {
		"input_int": step197_out["output_int"],
	}
	step198_out = _no_op(step198_in, context, env)

	# Step ID:    step199
	step199_in = {
		"input_int": step198_out["output_int"],
	}
	step199_out = _no_op(step199_in, context, env)

	# Step ID:    step200
	step200_in = {
		"input_int": step199_out["output_int"],
	}
	step200_out = _no_op(step200_in, context, env)

	# Compute outputs
	return {
		"output_int": step200_out["output_int"],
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
	cluster.scale(1)
	client = Client(cluster)

	# Submit to DASK
	result = client.compute(_serial_no_op_wf(input_obj, {}, env)).result()
	print(finalize(result, env, preserve_tmpdir))

if __name__ == "__main__":
	main()
