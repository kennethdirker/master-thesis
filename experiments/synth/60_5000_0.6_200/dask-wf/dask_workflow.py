#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright (c) 2023-2024 The WfCommons Team.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

import argparse
import json
import logging
import os
import pathlib
import random
import sys
import time

from dask.distributed import Client


logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def build_dask_client():
    """
    Feel free to modify this to target your local dask configuration

    Lots of info there:
    https://docs.dask.org/en/stable/configuration.html
    https://dask.pydata.org/en/latest/scheduling.html
    """

    # from dask_jobqueue.slurm import SLURMCluster
	# cluster = SLURMCluster(
	# 	cores=1,
	# 	memory="16GB",
	# 	walltime="00:15:00",
	# 	job_directives_skip=['--mem']
	# )
	# cluster.scale(8)
	# client = Client(cluster)
    return Client()


class WorkflowTask:
    def __init__(self,
                 dag_id: str = None,
                 name: str = None,
                 command_arguments: list[str] = None,
                 inputs: list[str] = None,
                 outputs: list[str] = None,
                 simulate: bool = False,
                 randomizer: random.Random = random.Random(),
                 simulate_minimum_execution_time: float = 0.1,
                 simulate_maximum_execution_time: float = 1.1,
                 execution_time: float = None,  # This is an execution output
                 ):
        self.dag_id = dag_id
        self.name = name
        self.command_arguments = command_arguments
        self.inputs = inputs
        self.outputs = outputs
        self.simulate = simulate
        self.randomizer = randomizer
        self.simulate_minimum_execution_time = simulate_minimum_execution_time
        self.simulate_maximum_execution_time = simulate_maximum_execution_time
        self.execution_time = execution_time

    def simulate_execution(self):
        time.sleep(self.randomizer.uniform(self.simulate_minimum_execution_time,
                                           self.simulate_maximum_execution_time))


def execute_task(task: WorkflowTask, fut_inputs_list) -> WorkflowTask:
    """
    :param task: The task to be executed (it holds all relevant information)
    :param fut_inputs_list: Unused here but necessary for dask to build its own DAG
    :return:
    """
    logger.info("Executing task %s/%s: %s / in=%s / out=%s" % (task.name, task.dag_id, task.command_arguments, task.inputs, task.outputs))
    start = time.time()
    if task.simulate or task.command_arguments is None or len(task.command_arguments) == 0:
        logger.info("Simulating execution of task %s" % task.name)
        # Pretend we do something/Wait some time
        task.simulate_execution()
        for output in task.outputs:
            logger.debug("Simulating %s => %s" % (task.command_arguments, output))
            pathlib.Path(output).touch()
    else:
        command = " ".join(task.command_arguments)
        logger.info("Running command for task %s/%s: %s" % (task.name, task.dag_id, command))
        os.system(command)  # TODO Use subprocess?
    task.execution_time = time.time()-start
    logger.info("End of task %s/%s (%f)" % (task.name, task.dag_id, task.execution_time))
    return task


def run_workflow(client, simulate: bool, seed: int=42) -> list[WorkflowTask]:
    randomizer = random.Random(seed)
    TASKS = {}
    TASKS['mProject_00000001'] = WorkflowTask(dag_id = 'mProject_00000001',
                 name = 'mProject_00000001',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000001', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0001"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0001'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000002'] = WorkflowTask(dag_id = 'mProject_00000002',
                 name = 'mProject_00000002',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000002', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0002"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0002'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000003'] = WorkflowTask(dag_id = 'mProject_00000003',
                 name = 'mProject_00000003',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000003', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0003"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0003'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000004'] = WorkflowTask(dag_id = 'mProject_00000004',
                 name = 'mProject_00000004',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000004', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0004"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0004'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000005'] = WorkflowTask(dag_id = 'mProject_00000005',
                 name = 'mProject_00000005',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000005', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0005"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0005'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000006'] = WorkflowTask(dag_id = 'mProject_00000006',
                 name = 'mProject_00000006',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000006', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0006"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0006'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000007'] = WorkflowTask(dag_id = 'mProject_00000007',
                 name = 'mProject_00000007',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000007', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000008'] = WorkflowTask(dag_id = 'mDiffFit_00000008',
                 name = 'mDiffFit_00000008',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000008', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000008_outfile_0008": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002", "60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002', '60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000008_outfile_0008'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000009'] = WorkflowTask(dag_id = 'mDiffFit_00000009',
                 name = 'mDiffFit_00000009',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000009', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000009_outfile_0009": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000009_outfile_0009'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000010'] = WorkflowTask(dag_id = 'mDiffFit_00000010',
                 name = 'mDiffFit_00000010',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000010', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000010_outfile_0010": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000010_outfile_0010'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000011'] = WorkflowTask(dag_id = 'mDiffFit_00000011',
                 name = 'mDiffFit_00000011',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000011', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000011_outfile_0011": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188", "60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001", "60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188', '60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001', '60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000011_outfile_0011'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000012'] = WorkflowTask(dag_id = 'mDiffFit_00000012',
                 name = 'mDiffFit_00000012',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000012', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000012_outfile_0012": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000012_outfile_0012'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000013'] = WorkflowTask(dag_id = 'mDiffFit_00000013',
                 name = 'mDiffFit_00000013',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000013', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000013_outfile_0013": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002", "60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002', '60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000013_outfile_0013'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000014'] = WorkflowTask(dag_id = 'mDiffFit_00000014',
                 name = 'mDiffFit_00000014',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000014', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000014_outfile_0014": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005", "60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005', '60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000014_outfile_0014'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000015'] = WorkflowTask(dag_id = 'mDiffFit_00000015',
                 name = 'mDiffFit_00000015',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000015', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000015_outfile_0015": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000015_outfile_0015'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000016'] = WorkflowTask(dag_id = 'mDiffFit_00000016',
                 name = 'mDiffFit_00000016',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000016', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000016_outfile_0016": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002", "60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002', '60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000016_outfile_0016'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000017'] = WorkflowTask(dag_id = 'mDiffFit_00000017',
                 name = 'mDiffFit_00000017',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000017', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000017_outfile_0017": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000017_outfile_0017'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000018'] = WorkflowTask(dag_id = 'mDiffFit_00000018',
                 name = 'mDiffFit_00000018',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000018', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000018_outfile_0018": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005", "60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005', '60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000018_outfile_0018'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000019'] = WorkflowTask(dag_id = 'mDiffFit_00000019',
                 name = 'mDiffFit_00000019',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000019', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000019_outfile_0019": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000019_outfile_0019'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000020'] = WorkflowTask(dag_id = 'mDiffFit_00000020',
                 name = 'mDiffFit_00000020',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000020', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000020_outfile_0020": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000020_outfile_0020'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000021'] = WorkflowTask(dag_id = 'mDiffFit_00000021',
                 name = 'mDiffFit_00000021',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000021', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000021_outfile_0021": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005", "60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005', '60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000021_outfile_0021'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000022'] = WorkflowTask(dag_id = 'mDiffFit_00000022',
                 name = 'mDiffFit_00000022',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000022', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000022_outfile_0022": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000022_outfile_0022'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000023'] = WorkflowTask(dag_id = 'mConcatFit_00000023',
                 name = 'mConcatFit_00000023',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mConcatFit_00000023', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mConcatFit_00000023_outfile_0023": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mDiffFit_00000010_outfile_0010", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000017_outfile_0017", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000018_outfile_0018", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000187_outfile_0187", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000190_outfile_0190", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000013_outfile_0013", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000015_outfile_0015", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000014_outfile_0014", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000020_outfile_0020", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000008_outfile_0008", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000021_outfile_0021", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000189_outfile_0189", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000022_outfile_0022", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000019_outfile_0019", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000016_outfile_0016", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000011_outfile_0011", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000009_outfile_0009", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000012_outfile_0012"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000010_outfile_0010', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000017_outfile_0017', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000018_outfile_0018', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000187_outfile_0187', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000190_outfile_0190', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000013_outfile_0013', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000015_outfile_0015', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000014_outfile_0014', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000020_outfile_0020', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000008_outfile_0008', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000021_outfile_0021', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000189_outfile_0189', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000022_outfile_0022', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000019_outfile_0019', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000016_outfile_0016', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000011_outfile_0011', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000009_outfile_0009', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000012_outfile_0012'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000023_outfile_0023'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000024'] = WorkflowTask(dag_id = 'mBgModel_00000024',
                 name = 'mBgModel_00000024',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBgModel_00000024', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mConcatFit_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000025'] = WorkflowTask(dag_id = 'mBackground_00000025',
                 name = 'mBackground_00000025',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000025', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000001_outfile_0001', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000026'] = WorkflowTask(dag_id = 'mBackground_00000026',
                 name = 'mBackground_00000026',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000026', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000027'] = WorkflowTask(dag_id = 'mBackground_00000027',
                 name = 'mBackground_00000027',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000027', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000028'] = WorkflowTask(dag_id = 'mBackground_00000028',
                 name = 'mBackground_00000028',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000028', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024", "60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024', '60_5000_0.6_200/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000029'] = WorkflowTask(dag_id = 'mBackground_00000029',
                 name = 'mBackground_00000029',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000029', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000005_outfile_0005', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000030'] = WorkflowTask(dag_id = 'mBackground_00000030',
                 name = 'mBackground_00000030',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000030', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000031'] = WorkflowTask(dag_id = 'mBackground_00000031',
                 name = 'mBackground_00000031',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000031', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024", "60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024', '60_5000_0.6_200/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000032'] = WorkflowTask(dag_id = 'mImgtbl_00000032',
                 name = 'mImgtbl_00000032',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mImgtbl_00000032', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mImgtbl_00000032_outfile_0032": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028", "60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025", "60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030", "60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026", "60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027", "60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029", "60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031", "60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028', '60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025', '60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030', '60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026', '60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027', '60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029', '60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031', '60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000032_outfile_0032'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000033'] = WorkflowTask(dag_id = 'mAdd_00000033',
                 name = 'mAdd_00000033',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mAdd_00000033', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mImgtbl_00000032_outfile_0032", "60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028", "60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025", "60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030", "60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026", "60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027", "60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029", "60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031", "60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000032_outfile_0032', '60_5000_0.6_200/dask-wf/data/mBackground_00000028_outfile_0028', '60_5000_0.6_200/dask-wf/data/mBackground_00000025_outfile_0025', '60_5000_0.6_200/dask-wf/data/mBackground_00000030_outfile_0030', '60_5000_0.6_200/dask-wf/data/mBackground_00000026_outfile_0026', '60_5000_0.6_200/dask-wf/data/mBackground_00000027_outfile_0027', '60_5000_0.6_200/dask-wf/data/mBackground_00000029_outfile_0029', '60_5000_0.6_200/dask-wf/data/mBackground_00000031_outfile_0031', '60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000034'] = WorkflowTask(dag_id = 'mViewer_00000034',
                 name = 'mViewer_00000034',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000034', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000034_outfile_0034": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000034_outfile_0034'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000035'] = WorkflowTask(dag_id = 'mProject_00000035',
                 name = 'mProject_00000035',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000035', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0008"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0008'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000036'] = WorkflowTask(dag_id = 'mProject_00000036',
                 name = 'mProject_00000036',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000036', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0009"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0009'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000037'] = WorkflowTask(dag_id = 'mProject_00000037',
                 name = 'mProject_00000037',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000037', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0010"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0010'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000038'] = WorkflowTask(dag_id = 'mProject_00000038',
                 name = 'mProject_00000038',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000038', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0011"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0011'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000039'] = WorkflowTask(dag_id = 'mProject_00000039',
                 name = 'mProject_00000039',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000039', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0012"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0012'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000040'] = WorkflowTask(dag_id = 'mProject_00000040',
                 name = 'mProject_00000040',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000040', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0013"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0013'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000041'] = WorkflowTask(dag_id = 'mProject_00000041',
                 name = 'mProject_00000041',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000041', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0014"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0014'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000042'] = WorkflowTask(dag_id = 'mDiffFit_00000042',
                 name = 'mDiffFit_00000042',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000042', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000042_outfile_0042": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035", "60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035', '60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000042_outfile_0042'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000043'] = WorkflowTask(dag_id = 'mDiffFit_00000043',
                 name = 'mDiffFit_00000043',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000043', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000043_outfile_0043": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035", "60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035', '60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000043_outfile_0043'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000044'] = WorkflowTask(dag_id = 'mDiffFit_00000044',
                 name = 'mDiffFit_00000044',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000044', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000044_outfile_0044": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035", "60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035', '60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000044_outfile_0044'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000045'] = WorkflowTask(dag_id = 'mDiffFit_00000045',
                 name = 'mDiffFit_00000045',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000045', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000045_outfile_0045": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035", "60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035', '60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000045_outfile_0045'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000046'] = WorkflowTask(dag_id = 'mDiffFit_00000046',
                 name = 'mDiffFit_00000046',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000046', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000046_outfile_0046": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000046_outfile_0046'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000047'] = WorkflowTask(dag_id = 'mDiffFit_00000047',
                 name = 'mDiffFit_00000047',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000047', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000047_outfile_0047": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038", "60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038', '60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000047_outfile_0047'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000048'] = WorkflowTask(dag_id = 'mDiffFit_00000048',
                 name = 'mDiffFit_00000048',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000048', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000048_outfile_0048": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000048_outfile_0048'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000049'] = WorkflowTask(dag_id = 'mDiffFit_00000049',
                 name = 'mDiffFit_00000049',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000049', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000049_outfile_0049": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000049_outfile_0049'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000050'] = WorkflowTask(dag_id = 'mDiffFit_00000050',
                 name = 'mDiffFit_00000050',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000050', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000050_outfile_0050": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000050_outfile_0050'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000051'] = WorkflowTask(dag_id = 'mDiffFit_00000051',
                 name = 'mDiffFit_00000051',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000051', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000051_outfile_0051": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000051_outfile_0051'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000052'] = WorkflowTask(dag_id = 'mDiffFit_00000052',
                 name = 'mDiffFit_00000052',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000052', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000052_outfile_0052": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000052_outfile_0052'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000053'] = WorkflowTask(dag_id = 'mDiffFit_00000053',
                 name = 'mDiffFit_00000053',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000053', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000053_outfile_0053": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000053_outfile_0053'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000054'] = WorkflowTask(dag_id = 'mDiffFit_00000054',
                 name = 'mDiffFit_00000054',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000054', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000054_outfile_0054": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000054_outfile_0054'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000055'] = WorkflowTask(dag_id = 'mDiffFit_00000055',
                 name = 'mDiffFit_00000055',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000055', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000055_outfile_0055": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000055_outfile_0055'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000056'] = WorkflowTask(dag_id = 'mDiffFit_00000056',
                 name = 'mDiffFit_00000056',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000056', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000056_outfile_0056": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000056_outfile_0056'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000057'] = WorkflowTask(dag_id = 'mConcatFit_00000057',
                 name = 'mConcatFit_00000057',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mConcatFit_00000057', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mConcatFit_00000057_outfile_0057": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mDiffFit_00000055_outfile_0055", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000046_outfile_0046", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000048_outfile_0048", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000042_outfile_0042", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000053_outfile_0053", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000044_outfile_0044", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000056_outfile_0056", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000054_outfile_0054", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000049_outfile_0049", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000047_outfile_0047", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000052_outfile_0052", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000051_outfile_0051", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000050_outfile_0050", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000045_outfile_0045", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000043_outfile_0043"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000055_outfile_0055', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000046_outfile_0046', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000048_outfile_0048', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000042_outfile_0042', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000053_outfile_0053', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000044_outfile_0044', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000056_outfile_0056', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000054_outfile_0054', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000049_outfile_0049', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000047_outfile_0047', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000052_outfile_0052', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000051_outfile_0051', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000050_outfile_0050', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000045_outfile_0045', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000043_outfile_0043'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000057_outfile_0057'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000058'] = WorkflowTask(dag_id = 'mBgModel_00000058',
                 name = 'mBgModel_00000058',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBgModel_00000058', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mConcatFit_00000057_outfile_0057"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000057_outfile_0057'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000059'] = WorkflowTask(dag_id = 'mBackground_00000059',
                 name = 'mBackground_00000059',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000059', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035", "60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000035_outfile_0035', '60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000060'] = WorkflowTask(dag_id = 'mBackground_00000060',
                 name = 'mBackground_00000060',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000060', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058", "60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058', '60_5000_0.6_200/dask-wf/data/mProject_00000036_outfile_0036'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000061'] = WorkflowTask(dag_id = 'mBackground_00000061',
                 name = 'mBackground_00000061',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000061', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037", "60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000037_outfile_0037', '60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000062'] = WorkflowTask(dag_id = 'mBackground_00000062',
                 name = 'mBackground_00000062',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000062', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058", "60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058', '60_5000_0.6_200/dask-wf/data/mProject_00000038_outfile_0038'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000063'] = WorkflowTask(dag_id = 'mBackground_00000063',
                 name = 'mBackground_00000063',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000063', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000064'] = WorkflowTask(dag_id = 'mBackground_00000064',
                 name = 'mBackground_00000064',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000064', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058", "60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058', '60_5000_0.6_200/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000065'] = WorkflowTask(dag_id = 'mBackground_00000065',
                 name = 'mBackground_00000065',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000065', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_200/dask-wf/data/mBgModel_00000058_outfile_0058'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000066'] = WorkflowTask(dag_id = 'mImgtbl_00000066',
                 name = 'mImgtbl_00000066',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mImgtbl_00000066', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mImgtbl_00000066_outfile_0066": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059", "60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061", "60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063", "60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060", "60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064", "60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065", "60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059', '60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061', '60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063', '60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060', '60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064', '60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065', '60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000066_outfile_0066'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000067'] = WorkflowTask(dag_id = 'mAdd_00000067',
                 name = 'mAdd_00000067',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mAdd_00000067', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059", "60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061", "60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063", "60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060", "60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064", "60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065", "60_5000_0.6_200/dask-wf/data/mImgtbl_00000066_outfile_0066", "60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000059_outfile_0059', '60_5000_0.6_200/dask-wf/data/mBackground_00000061_outfile_0061', '60_5000_0.6_200/dask-wf/data/mBackground_00000063_outfile_0063', '60_5000_0.6_200/dask-wf/data/mBackground_00000060_outfile_0060', '60_5000_0.6_200/dask-wf/data/mBackground_00000064_outfile_0064', '60_5000_0.6_200/dask-wf/data/mBackground_00000065_outfile_0065', '60_5000_0.6_200/dask-wf/data/mImgtbl_00000066_outfile_0066', '60_5000_0.6_200/dask-wf/data/mBackground_00000062_outfile_0062'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000068'] = WorkflowTask(dag_id = 'mViewer_00000068',
                 name = 'mViewer_00000068',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000068', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000068_outfile_0068": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000068_outfile_0068'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000069'] = WorkflowTask(dag_id = 'mProject_00000069',
                 name = 'mProject_00000069',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000069', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0015"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0015'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000070'] = WorkflowTask(dag_id = 'mProject_00000070',
                 name = 'mProject_00000070',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000070', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0016"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0016'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000071'] = WorkflowTask(dag_id = 'mProject_00000071',
                 name = 'mProject_00000071',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000071', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0017"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0017'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000072'] = WorkflowTask(dag_id = 'mProject_00000072',
                 name = 'mProject_00000072',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000072', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0018"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0018'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000073'] = WorkflowTask(dag_id = 'mProject_00000073',
                 name = 'mProject_00000073',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000073', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0019"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0019'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000074'] = WorkflowTask(dag_id = 'mProject_00000074',
                 name = 'mProject_00000074',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000074', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0020"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0020'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000075'] = WorkflowTask(dag_id = 'mProject_00000075',
                 name = 'mProject_00000075',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000075', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0021"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0021'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000076'] = WorkflowTask(dag_id = 'mDiffFit_00000076',
                 name = 'mDiffFit_00000076',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000076', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000076_outfile_0076": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070", "60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194", "60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070', '60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194', '60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000076_outfile_0076'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000077'] = WorkflowTask(dag_id = 'mDiffFit_00000077',
                 name = 'mDiffFit_00000077',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000077', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000077_outfile_0077": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000077_outfile_0077'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000078'] = WorkflowTask(dag_id = 'mDiffFit_00000078',
                 name = 'mDiffFit_00000078',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000078', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000078_outfile_0078": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000078_outfile_0078'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000079'] = WorkflowTask(dag_id = 'mDiffFit_00000079',
                 name = 'mDiffFit_00000079',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000079', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000079_outfile_0079": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000079_outfile_0079'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000080'] = WorkflowTask(dag_id = 'mDiffFit_00000080',
                 name = 'mDiffFit_00000080',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000080', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000080_outfile_0080": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000080_outfile_0080'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000081'] = WorkflowTask(dag_id = 'mDiffFit_00000081',
                 name = 'mDiffFit_00000081',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000081', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000081_outfile_0081": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072", "60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072', '60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000081_outfile_0081'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000082'] = WorkflowTask(dag_id = 'mDiffFit_00000082',
                 name = 'mDiffFit_00000082',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000082', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000082_outfile_0082": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000082_outfile_0082'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000083'] = WorkflowTask(dag_id = 'mDiffFit_00000083',
                 name = 'mDiffFit_00000083',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000083', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000083_outfile_0083": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074", "60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074', '60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000083_outfile_0083'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000084'] = WorkflowTask(dag_id = 'mDiffFit_00000084',
                 name = 'mDiffFit_00000084',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000084', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000084_outfile_0084": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000084_outfile_0084'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000085'] = WorkflowTask(dag_id = 'mDiffFit_00000085',
                 name = 'mDiffFit_00000085',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000085', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000085_outfile_0085": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000085_outfile_0085'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000086'] = WorkflowTask(dag_id = 'mDiffFit_00000086',
                 name = 'mDiffFit_00000086',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000086', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000086_outfile_0086": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074", "60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074', '60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000086_outfile_0086'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000087'] = WorkflowTask(dag_id = 'mDiffFit_00000087',
                 name = 'mDiffFit_00000087',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000087', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000087_outfile_0087": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000087_outfile_0087'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000088'] = WorkflowTask(dag_id = 'mDiffFit_00000088',
                 name = 'mDiffFit_00000088',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000088', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000088_outfile_0088": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000088_outfile_0088'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000089'] = WorkflowTask(dag_id = 'mDiffFit_00000089',
                 name = 'mDiffFit_00000089',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000089', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000089_outfile_0089": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000089_outfile_0089'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000090'] = WorkflowTask(dag_id = 'mDiffFit_00000090',
                 name = 'mDiffFit_00000090',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000090', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000090_outfile_0090": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074", "60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074', '60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000090_outfile_0090'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000091'] = WorkflowTask(dag_id = 'mConcatFit_00000091',
                 name = 'mConcatFit_00000091',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mConcatFit_00000091', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mConcatFit_00000091_outfile_0091": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mDiffFit_00000078_outfile_0078", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000081_outfile_0081", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000079_outfile_0079", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000182_outfile_0182", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000087_outfile_0087", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000084_outfile_0084", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000082_outfile_0082", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000090_outfile_0090", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000089_outfile_0089", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000184_outfile_0184", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000186_outfile_0186", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000181_outfile_0181", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000080_outfile_0080", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000077_outfile_0077", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000172_outfile_0172", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000076_outfile_0076", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000176_outfile_0176", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000085_outfile_0085", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000193_outfile_0193", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000178_outfile_0178", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000086_outfile_0086", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000195_outfile_0195", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000083_outfile_0083", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000185_outfile_0185", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000088_outfile_0088", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000177_outfile_0177"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000078_outfile_0078', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000081_outfile_0081', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000079_outfile_0079', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000182_outfile_0182', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000087_outfile_0087', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000084_outfile_0084', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000082_outfile_0082', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000090_outfile_0090', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000089_outfile_0089', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000184_outfile_0184', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000186_outfile_0186', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000181_outfile_0181', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000080_outfile_0080', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000077_outfile_0077', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000172_outfile_0172', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000076_outfile_0076', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000176_outfile_0176', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000085_outfile_0085', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000193_outfile_0193', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000178_outfile_0178', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000086_outfile_0086', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000195_outfile_0195', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000083_outfile_0083', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000185_outfile_0185', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000088_outfile_0088', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000177_outfile_0177'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000091_outfile_0091'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000092'] = WorkflowTask(dag_id = 'mBgModel_00000092',
                 name = 'mBgModel_00000092',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBgModel_00000092', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mConcatFit_00000091_outfile_0091"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000091_outfile_0091'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000093'] = WorkflowTask(dag_id = 'mBackground_00000093',
                 name = 'mBackground_00000093',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000093', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000069_outfile_0069'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000094'] = WorkflowTask(dag_id = 'mBackground_00000094',
                 name = 'mBackground_00000094',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000094', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070", "60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000070_outfile_0070', '60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000095'] = WorkflowTask(dag_id = 'mBackground_00000095',
                 name = 'mBackground_00000095',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000095', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000071_outfile_0071'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000096'] = WorkflowTask(dag_id = 'mBackground_00000096',
                 name = 'mBackground_00000096',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000096', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000072_outfile_0072'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000097'] = WorkflowTask(dag_id = 'mBackground_00000097',
                 name = 'mBackground_00000097',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000097', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000098'] = WorkflowTask(dag_id = 'mBackground_00000098',
                 name = 'mBackground_00000098',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000098', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074", "60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000074_outfile_0074', '60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000099'] = WorkflowTask(dag_id = 'mBackground_00000099',
                 name = 'mBackground_00000099',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000099', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000100'] = WorkflowTask(dag_id = 'mImgtbl_00000100',
                 name = 'mImgtbl_00000100',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mImgtbl_00000100', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mImgtbl_00000100_outfile_0100": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173", "60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095", "60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099", "60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192", "60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097", "60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098", "60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174", "60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096", "60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183", "60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093", "60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173', '60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095', '60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099', '60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192', '60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097', '60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098', '60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174', '60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096', '60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183', '60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093', '60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000100_outfile_0100'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000101'] = WorkflowTask(dag_id = 'mAdd_00000101',
                 name = 'mAdd_00000101',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mAdd_00000101', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173", "60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095", "60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099", "60_5000_0.6_200/dask-wf/data/mImgtbl_00000100_outfile_0100", "60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192", "60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097", "60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098", "60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174", "60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096", "60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183", "60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093", "60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173', '60_5000_0.6_200/dask-wf/data/mBackground_00000095_outfile_0095', '60_5000_0.6_200/dask-wf/data/mBackground_00000099_outfile_0099', '60_5000_0.6_200/dask-wf/data/mImgtbl_00000100_outfile_0100', '60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192', '60_5000_0.6_200/dask-wf/data/mBackground_00000097_outfile_0097', '60_5000_0.6_200/dask-wf/data/mBackground_00000098_outfile_0098', '60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174', '60_5000_0.6_200/dask-wf/data/mBackground_00000096_outfile_0096', '60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183', '60_5000_0.6_200/dask-wf/data/mBackground_00000093_outfile_0093', '60_5000_0.6_200/dask-wf/data/mBackground_00000094_outfile_0094'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000102'] = WorkflowTask(dag_id = 'mViewer_00000102',
                 name = 'mViewer_00000102',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000102', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000102_outfile_0102": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000102_outfile_0102'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000103'] = WorkflowTask(dag_id = 'mViewer_00000103',
                 name = 'mViewer_00000103',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000103', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000103_outfile_0103": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158", "60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101", "60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124", "60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067", "60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158', '60_5000_0.6_200/dask-wf/data/mAdd_00000101_outfile_0101', '60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124', '60_5000_0.6_200/dask-wf/data/mAdd_00000067_outfile_0067', '60_5000_0.6_200/dask-wf/data/mAdd_00000033_outfile_0033'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000103_outfile_0103'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000104'] = WorkflowTask(dag_id = 'mDiffFit_00000104',
                 name = 'mDiffFit_00000104',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000104', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000104_outfile_0104": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000104_outfile_0104'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000105'] = WorkflowTask(dag_id = 'mProject_00000105',
                 name = 'mProject_00000105',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000105', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0022"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0022'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000106'] = WorkflowTask(dag_id = 'mDiffFit_00000106',
                 name = 'mDiffFit_00000106',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000106', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000106_outfile_0106": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121", "60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121', '60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000106_outfile_0106'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000107'] = WorkflowTask(dag_id = 'mViewer_00000107',
                 name = 'mViewer_00000107',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000107', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000107_outfile_0107": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000107_outfile_0107'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000108'] = WorkflowTask(dag_id = 'mBackground_00000108',
                 name = 'mBackground_00000108',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000108', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000109'] = WorkflowTask(dag_id = 'mDiffFit_00000109',
                 name = 'mDiffFit_00000109',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000109', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000109_outfile_0109": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114", "60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114', '60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000109_outfile_0109'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000110'] = WorkflowTask(dag_id = 'mProject_00000110',
                 name = 'mProject_00000110',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000110', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0023"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0023'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000111'] = WorkflowTask(dag_id = 'mDiffFit_00000111',
                 name = 'mDiffFit_00000111',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000111', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000111_outfile_0111": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000111_outfile_0111'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000112'] = WorkflowTask(dag_id = 'mDiffFit_00000112',
                 name = 'mDiffFit_00000112',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000112', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000112_outfile_0112": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000112_outfile_0112'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000113'] = WorkflowTask(dag_id = 'mConcatFit_00000113',
                 name = 'mConcatFit_00000113',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mConcatFit_00000113', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mConcatFit_00000113_outfile_0113": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mDiffFit_00000109_outfile_0109", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000126_outfile_0126", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000106_outfile_0106", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000116_outfile_0116", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000125_outfile_0125", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000111_outfile_0111", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000118_outfile_0118", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000122_outfile_0122", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000104_outfile_0104", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000132_outfile_0132", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000131_outfile_0131", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000134_outfile_0134", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000129_outfile_0129", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000112_outfile_0112", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000117_outfile_0117"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000109_outfile_0109', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000126_outfile_0126', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000106_outfile_0106', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000116_outfile_0116', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000125_outfile_0125', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000111_outfile_0111', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000118_outfile_0118', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000122_outfile_0122', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000104_outfile_0104', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000132_outfile_0132', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000131_outfile_0131', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000134_outfile_0134', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000129_outfile_0129', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000112_outfile_0112', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000117_outfile_0117'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000113_outfile_0113'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000114'] = WorkflowTask(dag_id = 'mProject_00000114',
                 name = 'mProject_00000114',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000114', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000115'] = WorkflowTask(dag_id = 'mBackground_00000115',
                 name = 'mBackground_00000115',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000115', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000116'] = WorkflowTask(dag_id = 'mDiffFit_00000116',
                 name = 'mDiffFit_00000116',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000116', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000116_outfile_0116": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110", "60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110', '60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000116_outfile_0116'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000117'] = WorkflowTask(dag_id = 'mDiffFit_00000117',
                 name = 'mDiffFit_00000117',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000117', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000117_outfile_0117": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133", "60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133', '60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000117_outfile_0117'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000118'] = WorkflowTask(dag_id = 'mDiffFit_00000118',
                 name = 'mDiffFit_00000118',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000118', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000118_outfile_0118": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110", "60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110', '60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000118_outfile_0118'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000119'] = WorkflowTask(dag_id = 'mImgtbl_00000119',
                 name = 'mImgtbl_00000119',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mImgtbl_00000119', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mImgtbl_00000119_outfile_0119": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108", "60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123", "60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137", "60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127", "60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135", "60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120", "60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108', '60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123', '60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137', '60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127', '60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135', '60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120', '60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000119_outfile_0119'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000120'] = WorkflowTask(dag_id = 'mBackground_00000120',
                 name = 'mBackground_00000120',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000120', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000121'] = WorkflowTask(dag_id = 'mProject_00000121',
                 name = 'mProject_00000121',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000121', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0025"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0025'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000122'] = WorkflowTask(dag_id = 'mDiffFit_00000122',
                 name = 'mDiffFit_00000122',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000122', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000122_outfile_0122": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121", "60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121', '60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000122_outfile_0122'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000123'] = WorkflowTask(dag_id = 'mBackground_00000123',
                 name = 'mBackground_00000123',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000123', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000124'] = WorkflowTask(dag_id = 'mAdd_00000124',
                 name = 'mAdd_00000124',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mAdd_00000124', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108", "60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123", "60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137", "60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127", "60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135", "60_5000_0.6_200/dask-wf/data/mImgtbl_00000119_outfile_0119", "60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120", "60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000108_outfile_0108', '60_5000_0.6_200/dask-wf/data/mBackground_00000123_outfile_0123', '60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137', '60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127', '60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135', '60_5000_0.6_200/dask-wf/data/mImgtbl_00000119_outfile_0119', '60_5000_0.6_200/dask-wf/data/mBackground_00000120_outfile_0120', '60_5000_0.6_200/dask-wf/data/mBackground_00000115_outfile_0115'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000124_outfile_0124'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000125'] = WorkflowTask(dag_id = 'mDiffFit_00000125',
                 name = 'mDiffFit_00000125',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000125', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000125_outfile_0125": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130", "60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130', '60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000125_outfile_0125'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000126'] = WorkflowTask(dag_id = 'mDiffFit_00000126',
                 name = 'mDiffFit_00000126',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000126', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000126_outfile_0126": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130", "60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130', '60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000126_outfile_0126'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000127'] = WorkflowTask(dag_id = 'mBackground_00000127',
                 name = 'mBackground_00000127',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000127', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000127_outfile_0127'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000128'] = WorkflowTask(dag_id = 'mBgModel_00000128',
                 name = 'mBgModel_00000128',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBgModel_00000128', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mConcatFit_00000113_outfile_0113"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000113_outfile_0113'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000129'] = WorkflowTask(dag_id = 'mDiffFit_00000129',
                 name = 'mDiffFit_00000129',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000129', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000129_outfile_0129": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000121_outfile_0121'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000129_outfile_0129'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000130'] = WorkflowTask(dag_id = 'mProject_00000130',
                 name = 'mProject_00000130',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000130', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0026"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0026'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000131'] = WorkflowTask(dag_id = 'mDiffFit_00000131',
                 name = 'mDiffFit_00000131',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000131', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000131_outfile_0131": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130", "60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000130_outfile_0130', '60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000131_outfile_0131'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000132'] = WorkflowTask(dag_id = 'mDiffFit_00000132',
                 name = 'mDiffFit_00000132',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000132', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000132_outfile_0132": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000114_outfile_0114'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000132_outfile_0132'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000133'] = WorkflowTask(dag_id = 'mProject_00000133',
                 name = 'mProject_00000133',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000133', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0027"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0027'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000133_outfile_0133'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000134'] = WorkflowTask(dag_id = 'mDiffFit_00000134',
                 name = 'mDiffFit_00000134',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000134', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000134_outfile_0134": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mProject_00000110_outfile_0110'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000134_outfile_0134'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000135'] = WorkflowTask(dag_id = 'mBackground_00000135',
                 name = 'mBackground_00000135',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000135', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000135_outfile_0135'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000136'] = WorkflowTask(dag_id = 'mProject_00000136',
                 name = 'mProject_00000136',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000136', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0028"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0028'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000136_outfile_0136'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000137'] = WorkflowTask(dag_id = 'mBackground_00000137',
                 name = 'mBackground_00000137',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000137', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105", "60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000105_outfile_0105', '60_5000_0.6_200/dask-wf/data/mBgModel_00000128_outfile_0128'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000137_outfile_0137'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000138'] = WorkflowTask(dag_id = 'mDiffFit_00000138',
                 name = 'mDiffFit_00000138',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000138', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000138_outfile_0138": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000138_outfile_0138'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000139'] = WorkflowTask(dag_id = 'mProject_00000139',
                 name = 'mProject_00000139',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000139', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0029"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0029'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000140'] = WorkflowTask(dag_id = 'mDiffFit_00000140',
                 name = 'mDiffFit_00000140',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000140', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000140_outfile_0140": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155", "60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155', '60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000140_outfile_0140'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000141'] = WorkflowTask(dag_id = 'mViewer_00000141',
                 name = 'mViewer_00000141',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mViewer_00000141', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mViewer_00000141_outfile_0141": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mViewer_00000141_outfile_0141'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000142'] = WorkflowTask(dag_id = 'mBackground_00000142',
                 name = 'mBackground_00000142',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000142', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000143'] = WorkflowTask(dag_id = 'mDiffFit_00000143',
                 name = 'mDiffFit_00000143',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000143', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000143_outfile_0143": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148", "60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148', '60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000143_outfile_0143'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000144'] = WorkflowTask(dag_id = 'mProject_00000144',
                 name = 'mProject_00000144',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000144', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0030"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0030'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000145'] = WorkflowTask(dag_id = 'mDiffFit_00000145',
                 name = 'mDiffFit_00000145',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000145', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000145_outfile_0145": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000145_outfile_0145'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000146'] = WorkflowTask(dag_id = 'mDiffFit_00000146',
                 name = 'mDiffFit_00000146',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000146', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000146_outfile_0146": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139", "60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139', '60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000146_outfile_0146'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000147'] = WorkflowTask(dag_id = 'mConcatFit_00000147',
                 name = 'mConcatFit_00000147',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mConcatFit_00000147', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mConcatFit_00000147_outfile_0147": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mDiffFit_00000146_outfile_0146", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000159_outfile_0159", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000168_outfile_0168", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000151_outfile_0151", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000145_outfile_0145", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000150_outfile_0150", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000152_outfile_0152", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000160_outfile_0160", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000165_outfile_0165", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000163_outfile_0163", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000156_outfile_0156", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000138_outfile_0138", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000140_outfile_0140", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000143_outfile_0143", "60_5000_0.6_200/dask-wf/data/mDiffFit_00000166_outfile_0166"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000146_outfile_0146', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000159_outfile_0159', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000168_outfile_0168', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000151_outfile_0151', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000145_outfile_0145', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000150_outfile_0150', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000152_outfile_0152', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000160_outfile_0160', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000165_outfile_0165', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000163_outfile_0163', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000156_outfile_0156', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000138_outfile_0138', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000140_outfile_0140', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000143_outfile_0143', '60_5000_0.6_200/dask-wf/data/mDiffFit_00000166_outfile_0166'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000147_outfile_0147'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000148'] = WorkflowTask(dag_id = 'mProject_00000148',
                 name = 'mProject_00000148',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000148', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0031"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0031'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000149'] = WorkflowTask(dag_id = 'mBackground_00000149',
                 name = 'mBackground_00000149',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000149', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000150'] = WorkflowTask(dag_id = 'mDiffFit_00000150',
                 name = 'mDiffFit_00000150',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000150', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000150_outfile_0150": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144", "60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144', '60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000150_outfile_0150'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000151'] = WorkflowTask(dag_id = 'mDiffFit_00000151',
                 name = 'mDiffFit_00000151',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000151', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000151_outfile_0151": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167", "60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167', '60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000151_outfile_0151'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000152'] = WorkflowTask(dag_id = 'mDiffFit_00000152',
                 name = 'mDiffFit_00000152',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000152', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000152_outfile_0152": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148", "60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148', '60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000152_outfile_0152'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000153'] = WorkflowTask(dag_id = 'mImgtbl_00000153',
                 name = 'mImgtbl_00000153',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mImgtbl_00000153', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mImgtbl_00000153_outfile_0153": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161", "60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157", "60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169", "60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142", "60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154", "60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171", "60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161', '60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157', '60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169', '60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142', '60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154', '60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171', '60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mImgtbl_00000153_outfile_0153'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000154'] = WorkflowTask(dag_id = 'mBackground_00000154',
                 name = 'mBackground_00000154',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000154', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000155'] = WorkflowTask(dag_id = 'mProject_00000155',
                 name = 'mProject_00000155',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000155', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0032"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0032'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000156'] = WorkflowTask(dag_id = 'mDiffFit_00000156',
                 name = 'mDiffFit_00000156',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000156', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000156_outfile_0156": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155", "60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155', '60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000156_outfile_0156'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000157'] = WorkflowTask(dag_id = 'mBackground_00000157',
                 name = 'mBackground_00000157',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000157', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000158'] = WorkflowTask(dag_id = 'mAdd_00000158',
                 name = 'mAdd_00000158',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mAdd_00000158', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161", "60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157", "60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169", "60_5000_0.6_200/dask-wf/data/mImgtbl_00000153_outfile_0153", "60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142", "60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154", "60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171", "60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161', '60_5000_0.6_200/dask-wf/data/mBackground_00000157_outfile_0157', '60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169', '60_5000_0.6_200/dask-wf/data/mImgtbl_00000153_outfile_0153', '60_5000_0.6_200/dask-wf/data/mBackground_00000142_outfile_0142', '60_5000_0.6_200/dask-wf/data/mBackground_00000154_outfile_0154', '60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171', '60_5000_0.6_200/dask-wf/data/mBackground_00000149_outfile_0149'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mAdd_00000158_outfile_0158'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000159'] = WorkflowTask(dag_id = 'mDiffFit_00000159',
                 name = 'mDiffFit_00000159',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000159', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000159_outfile_0159": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155", "60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155', '60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000159_outfile_0159'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000160'] = WorkflowTask(dag_id = 'mDiffFit_00000160',
                 name = 'mDiffFit_00000160',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000160', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000160_outfile_0160": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170", "60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170', '60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000160_outfile_0160'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000161'] = WorkflowTask(dag_id = 'mBackground_00000161',
                 name = 'mBackground_00000161',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000161', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000161_outfile_0161'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000162'] = WorkflowTask(dag_id = 'mBgModel_00000162',
                 name = 'mBgModel_00000162',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBgModel_00000162', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mConcatFit_00000147_outfile_0147"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mConcatFit_00000147_outfile_0147'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000163'] = WorkflowTask(dag_id = 'mDiffFit_00000163',
                 name = 'mDiffFit_00000163',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000163', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000163_outfile_0163": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000155_outfile_0155', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000163_outfile_0163'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000164'] = WorkflowTask(dag_id = 'mProject_00000164',
                 name = 'mProject_00000164',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000164', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0033"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0033'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000165'] = WorkflowTask(dag_id = 'mDiffFit_00000165',
                 name = 'mDiffFit_00000165',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000165', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000165_outfile_0165": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167", "60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167', '60_5000_0.6_200/dask-wf/data/mProject_00000164_outfile_0164'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000165_outfile_0165'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000166'] = WorkflowTask(dag_id = 'mDiffFit_00000166',
                 name = 'mDiffFit_00000166',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000166', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000166_outfile_0166": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000148_outfile_0148', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000166_outfile_0166'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000167'] = WorkflowTask(dag_id = 'mProject_00000167',
                 name = 'mProject_00000167',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000167', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0034"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0034'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000167_outfile_0167'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000168'] = WorkflowTask(dag_id = 'mDiffFit_00000168',
                 name = 'mDiffFit_00000168',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000168', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000168_outfile_0168": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000144_outfile_0144', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000168_outfile_0168'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000169'] = WorkflowTask(dag_id = 'mBackground_00000169',
                 name = 'mBackground_00000169',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000169', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000169_outfile_0169'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000170'] = WorkflowTask(dag_id = 'mProject_00000170',
                 name = 'mProject_00000170',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000170', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0035"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0035'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000170_outfile_0170'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000171'] = WorkflowTask(dag_id = 'mBackground_00000171',
                 name = 'mBackground_00000171',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000171', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162", "60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000162_outfile_0162', '60_5000_0.6_200/dask-wf/data/mProject_00000139_outfile_0139'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000171_outfile_0171'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000172'] = WorkflowTask(dag_id = 'mDiffFit_00000172',
                 name = 'mDiffFit_00000172',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000172', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000172_outfile_0172": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000172_outfile_0172'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000173'] = WorkflowTask(dag_id = 'mBackground_00000173',
                 name = 'mBackground_00000173',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000173', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179", "60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179', '60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000173_outfile_0173'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000174'] = WorkflowTask(dag_id = 'mBackground_00000174',
                 name = 'mBackground_00000174',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000174', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000174_outfile_0174'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000175'] = WorkflowTask(dag_id = 'mProject_00000175',
                 name = 'mProject_00000175',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000175', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0036"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0036'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000176'] = WorkflowTask(dag_id = 'mDiffFit_00000176',
                 name = 'mDiffFit_00000176',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000176', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000176_outfile_0176": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000176_outfile_0176'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000177'] = WorkflowTask(dag_id = 'mDiffFit_00000177',
                 name = 'mDiffFit_00000177',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000177', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000177_outfile_0177": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000177_outfile_0177'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000178'] = WorkflowTask(dag_id = 'mDiffFit_00000178',
                 name = 'mDiffFit_00000178',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000178', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000178_outfile_0178": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179", "60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179', '60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000178_outfile_0178'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000179'] = WorkflowTask(dag_id = 'mProject_00000179',
                 name = 'mProject_00000179',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000179', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0037"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0037'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000180'] = WorkflowTask(dag_id = 'mProject_00000180',
                 name = 'mProject_00000180',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000180', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0038"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0038'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000181'] = WorkflowTask(dag_id = 'mDiffFit_00000181',
                 name = 'mDiffFit_00000181',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000181', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000181_outfile_0181": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179", "60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179', '60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000181_outfile_0181'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000182'] = WorkflowTask(dag_id = 'mDiffFit_00000182',
                 name = 'mDiffFit_00000182',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000182', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000182_outfile_0182": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000182_outfile_0182'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000183'] = WorkflowTask(dag_id = 'mBackground_00000183',
                 name = 'mBackground_00000183',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000183', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000183_outfile_0183'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000184'] = WorkflowTask(dag_id = 'mDiffFit_00000184',
                 name = 'mDiffFit_00000184',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000184', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000184_outfile_0184": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000184_outfile_0184'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000185'] = WorkflowTask(dag_id = 'mDiffFit_00000185',
                 name = 'mDiffFit_00000185',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000185', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000185_outfile_0185": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180", "60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000180_outfile_0180', '60_5000_0.6_200/dask-wf/data/mProject_00000175_outfile_0175'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000185_outfile_0185'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000186'] = WorkflowTask(dag_id = 'mDiffFit_00000186',
                 name = 'mDiffFit_00000186',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000186', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000186_outfile_0186": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000179_outfile_0179', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000186_outfile_0186'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000187'] = WorkflowTask(dag_id = 'mDiffFit_00000187',
                 name = 'mDiffFit_00000187',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000187', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000187_outfile_0187": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006", "60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000006_outfile_0006', '60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000187_outfile_0187'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000188'] = WorkflowTask(dag_id = 'mProject_00000188',
                 name = 'mProject_00000188',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000188', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0039"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0039'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000189'] = WorkflowTask(dag_id = 'mDiffFit_00000189',
                 name = 'mDiffFit_00000189',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000189', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000189_outfile_0189": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188", "60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188', '60_5000_0.6_200/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000189_outfile_0189'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000190'] = WorkflowTask(dag_id = 'mDiffFit_00000190',
                 name = 'mDiffFit_00000190',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000190', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000190_outfile_0190": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188", "60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188', '60_5000_0.6_200/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000190_outfile_0190'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000191'] = WorkflowTask(dag_id = 'mBackground_00000191',
                 name = 'mBackground_00000191',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000191', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188", "60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000188_outfile_0188', '60_5000_0.6_200/dask-wf/data/mBgModel_00000024_outfile_0024'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000191_outfile_0191'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000192'] = WorkflowTask(dag_id = 'mBackground_00000192',
                 name = 'mBackground_00000192',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mBackground_00000192', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092", "60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mBgModel_00000092_outfile_0092', '60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mBackground_00000192_outfile_0192'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000193'] = WorkflowTask(dag_id = 'mDiffFit_00000193',
                 name = 'mDiffFit_00000193',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000193', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000193_outfile_0193": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194", "60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194', '60_5000_0.6_200/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000193_outfile_0193'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000194'] = WorkflowTask(dag_id = 'mProject_00000194',
                 name = 'mProject_00000194',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mProject_00000194', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/workflow_infile_0040"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/workflow_infile_0040'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000195'] = WorkflowTask(dag_id = 'mDiffFit_00000195',
                 name = 'mDiffFit_00000195',
                 command_arguments = ['60_5000_0.6_200/dask-wf/bin/wfbench', '--name mDiffFit_00000195', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_200/dask-wf/data/mDiffFit_00000195_outfile_0195": 21276596}\'', '--input-files \'["60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075", "60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194"]\''],
                 inputs = ['60_5000_0.6_200/dask-wf/data/mProject_00000075_outfile_0075', '60_5000_0.6_200/dask-wf/data/mProject_00000194_outfile_0194'],
                 outputs = ['60_5000_0.6_200/dask-wf/data/mDiffFit_00000195_outfile_0195'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    fut_dv_0 = client.submit(execute_task, TASKS['mProject_00000001'], [])
    fut_dv_1 = client.submit(execute_task, TASKS['mProject_00000002'], [])
    fut_dv_2 = client.submit(execute_task, TASKS['mDiffFit_00000008'], [fut_dv_0,fut_dv_1])
    fut_dv_3 = client.submit(execute_task, TASKS['mProject_00000003'], [])
    fut_dv_4 = client.submit(execute_task, TASKS['mDiffFit_00000009'], [fut_dv_0,fut_dv_3])
    fut_dv_5 = client.submit(execute_task, TASKS['mDiffFit_00000012'], [fut_dv_1,fut_dv_3])
    fut_dv_6 = client.submit(execute_task, TASKS['mProject_00000004'], [])
    fut_dv_7 = client.submit(execute_task, TASKS['mDiffFit_00000013'], [fut_dv_1,fut_dv_6])
    fut_dv_8 = client.submit(execute_task, TASKS['mDiffFit_00000017'], [fut_dv_3,fut_dv_6])
    fut_dv_9 = client.submit(execute_task, TASKS['mProject_00000005'], [])
    fut_dv_10 = client.submit(execute_task, TASKS['mDiffFit_00000014'], [fut_dv_1,fut_dv_9])
    fut_dv_11 = client.submit(execute_task, TASKS['mDiffFit_00000018'], [fut_dv_3,fut_dv_9])
    fut_dv_12 = client.submit(execute_task, TASKS['mDiffFit_00000021'], [fut_dv_6,fut_dv_9])
    fut_dv_13 = client.submit(execute_task, TASKS['mProject_00000006'], [])
    fut_dv_14 = client.submit(execute_task, TASKS['mDiffFit_00000010'], [fut_dv_0,fut_dv_13])
    fut_dv_15 = client.submit(execute_task, TASKS['mDiffFit_00000015'], [fut_dv_1,fut_dv_13])
    fut_dv_16 = client.submit(execute_task, TASKS['mDiffFit_00000019'], [fut_dv_3,fut_dv_13])
    fut_dv_17 = client.submit(execute_task, TASKS['mProject_00000007'], [])
    fut_dv_18 = client.submit(execute_task, TASKS['mDiffFit_00000016'], [fut_dv_1,fut_dv_17])
    fut_dv_19 = client.submit(execute_task, TASKS['mDiffFit_00000020'], [fut_dv_3,fut_dv_17])
    fut_dv_20 = client.submit(execute_task, TASKS['mDiffFit_00000022'], [fut_dv_13,fut_dv_17])
    fut_dv_21 = client.submit(execute_task, TASKS['mProject_00000035'], [])
    fut_dv_22 = client.submit(execute_task, TASKS['mProject_00000036'], [])
    fut_dv_23 = client.submit(execute_task, TASKS['mProject_00000037'], [])
    fut_dv_24 = client.submit(execute_task, TASKS['mDiffFit_00000042'], [fut_dv_21,fut_dv_23])
    fut_dv_25 = client.submit(execute_task, TASKS['mDiffFit_00000046'], [fut_dv_22,fut_dv_23])
    fut_dv_26 = client.submit(execute_task, TASKS['mProject_00000038'], [])
    fut_dv_27 = client.submit(execute_task, TASKS['mDiffFit_00000047'], [fut_dv_22,fut_dv_26])
    fut_dv_28 = client.submit(execute_task, TASKS['mDiffFit_00000049'], [fut_dv_23,fut_dv_26])
    fut_dv_29 = client.submit(execute_task, TASKS['mProject_00000039'], [])
    fut_dv_30 = client.submit(execute_task, TASKS['mDiffFit_00000043'], [fut_dv_21,fut_dv_29])
    fut_dv_31 = client.submit(execute_task, TASKS['mDiffFit_00000050'], [fut_dv_23,fut_dv_29])
    fut_dv_32 = client.submit(execute_task, TASKS['mProject_00000040'], [])
    fut_dv_33 = client.submit(execute_task, TASKS['mDiffFit_00000044'], [fut_dv_21,fut_dv_32])
    fut_dv_34 = client.submit(execute_task, TASKS['mDiffFit_00000051'], [fut_dv_23,fut_dv_32])
    fut_dv_35 = client.submit(execute_task, TASKS['mDiffFit_00000054'], [fut_dv_29,fut_dv_32])
    fut_dv_36 = client.submit(execute_task, TASKS['mProject_00000041'], [])
    fut_dv_37 = client.submit(execute_task, TASKS['mDiffFit_00000045'], [fut_dv_21,fut_dv_36])
    fut_dv_38 = client.submit(execute_task, TASKS['mDiffFit_00000048'], [fut_dv_22,fut_dv_36])
    fut_dv_39 = client.submit(execute_task, TASKS['mDiffFit_00000052'], [fut_dv_23,fut_dv_36])
    fut_dv_40 = client.submit(execute_task, TASKS['mDiffFit_00000053'], [fut_dv_26,fut_dv_36])
    fut_dv_41 = client.submit(execute_task, TASKS['mDiffFit_00000055'], [fut_dv_29,fut_dv_36])
    fut_dv_42 = client.submit(execute_task, TASKS['mDiffFit_00000056'], [fut_dv_32,fut_dv_36])
    fut_dv_43 = client.submit(execute_task, TASKS['mConcatFit_00000057'], [fut_dv_24,fut_dv_30,fut_dv_33,fut_dv_37,fut_dv_25,fut_dv_27,fut_dv_38,fut_dv_28,fut_dv_31,fut_dv_34,fut_dv_39,fut_dv_40,fut_dv_35,fut_dv_41,fut_dv_42])
    fut_dv_44 = client.submit(execute_task, TASKS['mBgModel_00000058'], [fut_dv_43])
    fut_dv_45 = client.submit(execute_task, TASKS['mBackground_00000059'], [fut_dv_21,fut_dv_44])
    fut_dv_46 = client.submit(execute_task, TASKS['mBackground_00000060'], [fut_dv_22,fut_dv_44])
    fut_dv_47 = client.submit(execute_task, TASKS['mBackground_00000061'], [fut_dv_23,fut_dv_44])
    fut_dv_48 = client.submit(execute_task, TASKS['mBackground_00000062'], [fut_dv_26,fut_dv_44])
    fut_dv_49 = client.submit(execute_task, TASKS['mBackground_00000063'], [fut_dv_29,fut_dv_44])
    fut_dv_50 = client.submit(execute_task, TASKS['mBackground_00000064'], [fut_dv_32,fut_dv_44])
    fut_dv_51 = client.submit(execute_task, TASKS['mBackground_00000065'], [fut_dv_36,fut_dv_44])
    fut_dv_52 = client.submit(execute_task, TASKS['mImgtbl_00000066'], [fut_dv_45,fut_dv_46,fut_dv_47,fut_dv_48,fut_dv_49,fut_dv_50,fut_dv_51])
    fut_dv_53 = client.submit(execute_task, TASKS['mAdd_00000067'], [fut_dv_45,fut_dv_46,fut_dv_47,fut_dv_48,fut_dv_49,fut_dv_50,fut_dv_51,fut_dv_52])
    fut_dv_54 = client.submit(execute_task, TASKS['mViewer_00000068'], [fut_dv_53])
    fut_dv_55 = client.submit(execute_task, TASKS['mProject_00000069'], [])
    fut_dv_56 = client.submit(execute_task, TASKS['mProject_00000070'], [])
    fut_dv_57 = client.submit(execute_task, TASKS['mProject_00000071'], [])
    fut_dv_58 = client.submit(execute_task, TASKS['mProject_00000072'], [])
    fut_dv_59 = client.submit(execute_task, TASKS['mDiffFit_00000081'], [fut_dv_57,fut_dv_58])
    fut_dv_60 = client.submit(execute_task, TASKS['mProject_00000073'], [])
    fut_dv_61 = client.submit(execute_task, TASKS['mDiffFit_00000077'], [fut_dv_55,fut_dv_60])
    fut_dv_62 = client.submit(execute_task, TASKS['mDiffFit_00000079'], [fut_dv_56,fut_dv_60])
    fut_dv_63 = client.submit(execute_task, TASKS['mDiffFit_00000082'], [fut_dv_57,fut_dv_60])
    fut_dv_64 = client.submit(execute_task, TASKS['mDiffFit_00000085'], [fut_dv_58,fut_dv_60])
    fut_dv_65 = client.submit(execute_task, TASKS['mProject_00000074'], [])
    fut_dv_66 = client.submit(execute_task, TASKS['mDiffFit_00000083'], [fut_dv_57,fut_dv_65])
    fut_dv_67 = client.submit(execute_task, TASKS['mDiffFit_00000086'], [fut_dv_58,fut_dv_65])
    fut_dv_68 = client.submit(execute_task, TASKS['mDiffFit_00000088'], [fut_dv_60,fut_dv_65])
    fut_dv_69 = client.submit(execute_task, TASKS['mProject_00000075'], [])
    fut_dv_70 = client.submit(execute_task, TASKS['mDiffFit_00000078'], [fut_dv_55,fut_dv_69])
    fut_dv_71 = client.submit(execute_task, TASKS['mDiffFit_00000080'], [fut_dv_56,fut_dv_69])
    fut_dv_72 = client.submit(execute_task, TASKS['mDiffFit_00000084'], [fut_dv_57,fut_dv_69])
    fut_dv_73 = client.submit(execute_task, TASKS['mDiffFit_00000087'], [fut_dv_58,fut_dv_69])
    fut_dv_74 = client.submit(execute_task, TASKS['mDiffFit_00000089'], [fut_dv_60,fut_dv_69])
    fut_dv_75 = client.submit(execute_task, TASKS['mDiffFit_00000090'], [fut_dv_65,fut_dv_69])
    fut_dv_76 = client.submit(execute_task, TASKS['mProject_00000105'], [])
    fut_dv_77 = client.submit(execute_task, TASKS['mProject_00000110'], [])
    fut_dv_78 = client.submit(execute_task, TASKS['mDiffFit_00000134'], [fut_dv_76,fut_dv_77])
    fut_dv_79 = client.submit(execute_task, TASKS['mProject_00000114'], [])
    fut_dv_80 = client.submit(execute_task, TASKS['mDiffFit_00000132'], [fut_dv_76,fut_dv_79])
    fut_dv_81 = client.submit(execute_task, TASKS['mDiffFit_00000118'], [fut_dv_77,fut_dv_79])
    fut_dv_82 = client.submit(execute_task, TASKS['mProject_00000121'], [])
    fut_dv_83 = client.submit(execute_task, TASKS['mDiffFit_00000129'], [fut_dv_76,fut_dv_82])
    fut_dv_84 = client.submit(execute_task, TASKS['mProject_00000130'], [])
    fut_dv_85 = client.submit(execute_task, TASKS['mDiffFit_00000112'], [fut_dv_76,fut_dv_84])
    fut_dv_86 = client.submit(execute_task, TASKS['mDiffFit_00000125'], [fut_dv_82,fut_dv_84])
    fut_dv_87 = client.submit(execute_task, TASKS['mProject_00000133'], [])
    fut_dv_88 = client.submit(execute_task, TASKS['mDiffFit_00000104'], [fut_dv_76,fut_dv_87])
    fut_dv_89 = client.submit(execute_task, TASKS['mDiffFit_00000109'], [fut_dv_79,fut_dv_87])
    fut_dv_90 = client.submit(execute_task, TASKS['mDiffFit_00000116'], [fut_dv_77,fut_dv_87])
    fut_dv_91 = client.submit(execute_task, TASKS['mDiffFit_00000122'], [fut_dv_82,fut_dv_87])
    fut_dv_92 = client.submit(execute_task, TASKS['mDiffFit_00000131'], [fut_dv_84,fut_dv_87])
    fut_dv_93 = client.submit(execute_task, TASKS['mProject_00000136'], [])
    fut_dv_94 = client.submit(execute_task, TASKS['mDiffFit_00000106'], [fut_dv_82,fut_dv_93])
    fut_dv_95 = client.submit(execute_task, TASKS['mDiffFit_00000111'], [fut_dv_76,fut_dv_93])
    fut_dv_96 = client.submit(execute_task, TASKS['mDiffFit_00000117'], [fut_dv_87,fut_dv_93])
    fut_dv_97 = client.submit(execute_task, TASKS['mDiffFit_00000126'], [fut_dv_84,fut_dv_93])
    fut_dv_98 = client.submit(execute_task, TASKS['mConcatFit_00000113'], [fut_dv_88,fut_dv_94,fut_dv_89,fut_dv_95,fut_dv_85,fut_dv_90,fut_dv_96,fut_dv_81,fut_dv_91,fut_dv_86,fut_dv_97,fut_dv_83,fut_dv_92,fut_dv_80,fut_dv_78])
    fut_dv_99 = client.submit(execute_task, TASKS['mBgModel_00000128'], [fut_dv_98])
    fut_dv_100 = client.submit(execute_task, TASKS['mBackground_00000108'], [fut_dv_79,fut_dv_99])
    fut_dv_101 = client.submit(execute_task, TASKS['mBackground_00000115'], [fut_dv_82,fut_dv_99])
    fut_dv_102 = client.submit(execute_task, TASKS['mBackground_00000120'], [fut_dv_99,fut_dv_84])
    fut_dv_103 = client.submit(execute_task, TASKS['mBackground_00000123'], [fut_dv_99,fut_dv_87])
    fut_dv_104 = client.submit(execute_task, TASKS['mBackground_00000127'], [fut_dv_77,fut_dv_99])
    fut_dv_105 = client.submit(execute_task, TASKS['mBackground_00000135'], [fut_dv_99,fut_dv_93])
    fut_dv_106 = client.submit(execute_task, TASKS['mBackground_00000137'], [fut_dv_76,fut_dv_99])
    fut_dv_107 = client.submit(execute_task, TASKS['mImgtbl_00000119'], [fut_dv_100,fut_dv_101,fut_dv_102,fut_dv_103,fut_dv_104,fut_dv_105,fut_dv_106])
    fut_dv_108 = client.submit(execute_task, TASKS['mAdd_00000124'], [fut_dv_100,fut_dv_101,fut_dv_107,fut_dv_102,fut_dv_103,fut_dv_104,fut_dv_105,fut_dv_106])
    fut_dv_109 = client.submit(execute_task, TASKS['mViewer_00000107'], [fut_dv_108])
    fut_dv_110 = client.submit(execute_task, TASKS['mProject_00000139'], [])
    fut_dv_111 = client.submit(execute_task, TASKS['mProject_00000144'], [])
    fut_dv_112 = client.submit(execute_task, TASKS['mDiffFit_00000168'], [fut_dv_110,fut_dv_111])
    fut_dv_113 = client.submit(execute_task, TASKS['mProject_00000148'], [])
    fut_dv_114 = client.submit(execute_task, TASKS['mDiffFit_00000166'], [fut_dv_110,fut_dv_113])
    fut_dv_115 = client.submit(execute_task, TASKS['mDiffFit_00000152'], [fut_dv_111,fut_dv_113])
    fut_dv_116 = client.submit(execute_task, TASKS['mProject_00000155'], [])
    fut_dv_117 = client.submit(execute_task, TASKS['mDiffFit_00000163'], [fut_dv_110,fut_dv_116])
    fut_dv_118 = client.submit(execute_task, TASKS['mProject_00000164'], [])
    fut_dv_119 = client.submit(execute_task, TASKS['mDiffFit_00000146'], [fut_dv_110,fut_dv_118])
    fut_dv_120 = client.submit(execute_task, TASKS['mDiffFit_00000159'], [fut_dv_116,fut_dv_118])
    fut_dv_121 = client.submit(execute_task, TASKS['mProject_00000167'], [])
    fut_dv_122 = client.submit(execute_task, TASKS['mDiffFit_00000138'], [fut_dv_110,fut_dv_121])
    fut_dv_123 = client.submit(execute_task, TASKS['mDiffFit_00000143'], [fut_dv_113,fut_dv_121])
    fut_dv_124 = client.submit(execute_task, TASKS['mDiffFit_00000150'], [fut_dv_111,fut_dv_121])
    fut_dv_125 = client.submit(execute_task, TASKS['mDiffFit_00000156'], [fut_dv_116,fut_dv_121])
    fut_dv_126 = client.submit(execute_task, TASKS['mDiffFit_00000165'], [fut_dv_118,fut_dv_121])
    fut_dv_127 = client.submit(execute_task, TASKS['mProject_00000170'], [])
    fut_dv_128 = client.submit(execute_task, TASKS['mDiffFit_00000140'], [fut_dv_116,fut_dv_127])
    fut_dv_129 = client.submit(execute_task, TASKS['mDiffFit_00000145'], [fut_dv_110,fut_dv_127])
    fut_dv_130 = client.submit(execute_task, TASKS['mDiffFit_00000151'], [fut_dv_121,fut_dv_127])
    fut_dv_131 = client.submit(execute_task, TASKS['mDiffFit_00000160'], [fut_dv_118,fut_dv_127])
    fut_dv_132 = client.submit(execute_task, TASKS['mConcatFit_00000147'], [fut_dv_122,fut_dv_128,fut_dv_123,fut_dv_129,fut_dv_119,fut_dv_124,fut_dv_130,fut_dv_115,fut_dv_125,fut_dv_120,fut_dv_131,fut_dv_117,fut_dv_126,fut_dv_114,fut_dv_112])
    fut_dv_133 = client.submit(execute_task, TASKS['mBgModel_00000162'], [fut_dv_132])
    fut_dv_134 = client.submit(execute_task, TASKS['mBackground_00000142'], [fut_dv_113,fut_dv_133])
    fut_dv_135 = client.submit(execute_task, TASKS['mBackground_00000149'], [fut_dv_116,fut_dv_133])
    fut_dv_136 = client.submit(execute_task, TASKS['mBackground_00000154'], [fut_dv_133,fut_dv_118])
    fut_dv_137 = client.submit(execute_task, TASKS['mBackground_00000157'], [fut_dv_133,fut_dv_121])
    fut_dv_138 = client.submit(execute_task, TASKS['mBackground_00000161'], [fut_dv_111,fut_dv_133])
    fut_dv_139 = client.submit(execute_task, TASKS['mBackground_00000169'], [fut_dv_133,fut_dv_127])
    fut_dv_140 = client.submit(execute_task, TASKS['mBackground_00000171'], [fut_dv_110,fut_dv_133])
    fut_dv_141 = client.submit(execute_task, TASKS['mImgtbl_00000153'], [fut_dv_134,fut_dv_135,fut_dv_136,fut_dv_137,fut_dv_138,fut_dv_139,fut_dv_140])
    fut_dv_142 = client.submit(execute_task, TASKS['mAdd_00000158'], [fut_dv_134,fut_dv_135,fut_dv_141,fut_dv_136,fut_dv_137,fut_dv_138,fut_dv_139,fut_dv_140])
    fut_dv_143 = client.submit(execute_task, TASKS['mViewer_00000141'], [fut_dv_142])
    fut_dv_144 = client.submit(execute_task, TASKS['mProject_00000175'], [])
    fut_dv_145 = client.submit(execute_task, TASKS['mDiffFit_00000182'], [fut_dv_60,fut_dv_144])
    fut_dv_146 = client.submit(execute_task, TASKS['mDiffFit_00000184'], [fut_dv_69,fut_dv_144])
    fut_dv_147 = client.submit(execute_task, TASKS['mProject_00000179'], [])
    fut_dv_148 = client.submit(execute_task, TASKS['mDiffFit_00000177'], [fut_dv_69,fut_dv_147])
    fut_dv_149 = client.submit(execute_task, TASKS['mDiffFit_00000178'], [fut_dv_144,fut_dv_147])
    fut_dv_150 = client.submit(execute_task, TASKS['mDiffFit_00000186'], [fut_dv_60,fut_dv_147])
    fut_dv_151 = client.submit(execute_task, TASKS['mProject_00000180'], [])
    fut_dv_152 = client.submit(execute_task, TASKS['mDiffFit_00000172'], [fut_dv_69,fut_dv_151])
    fut_dv_153 = client.submit(execute_task, TASKS['mDiffFit_00000176'], [fut_dv_60,fut_dv_151])
    fut_dv_154 = client.submit(execute_task, TASKS['mDiffFit_00000185'], [fut_dv_144,fut_dv_151])
    fut_dv_155 = client.submit(execute_task, TASKS['mDiffFit_00000181'], [fut_dv_147,fut_dv_151])
    fut_dv_156 = client.submit(execute_task, TASKS['mProject_00000188'], [])
    fut_dv_157 = client.submit(execute_task, TASKS['mDiffFit_00000187'], [fut_dv_13,fut_dv_156])
    fut_dv_158 = client.submit(execute_task, TASKS['mDiffFit_00000190'], [fut_dv_1,fut_dv_156])
    fut_dv_159 = client.submit(execute_task, TASKS['mDiffFit_00000189'], [fut_dv_3,fut_dv_156])
    fut_dv_160 = client.submit(execute_task, TASKS['mDiffFit_00000011'], [fut_dv_0,fut_dv_17,fut_dv_156])
    fut_dv_161 = client.submit(execute_task, TASKS['mConcatFit_00000023'], [fut_dv_2,fut_dv_4,fut_dv_14,fut_dv_160,fut_dv_5,fut_dv_7,fut_dv_10,fut_dv_15,fut_dv_18,fut_dv_8,fut_dv_11,fut_dv_16,fut_dv_19,fut_dv_12,fut_dv_20,fut_dv_157,fut_dv_159,fut_dv_158])
    fut_dv_162 = client.submit(execute_task, TASKS['mBgModel_00000024'], [fut_dv_161])
    fut_dv_163 = client.submit(execute_task, TASKS['mBackground_00000025'], [fut_dv_0,fut_dv_162])
    fut_dv_164 = client.submit(execute_task, TASKS['mBackground_00000026'], [fut_dv_1,fut_dv_162])
    fut_dv_165 = client.submit(execute_task, TASKS['mBackground_00000027'], [fut_dv_3,fut_dv_162])
    fut_dv_166 = client.submit(execute_task, TASKS['mBackground_00000028'], [fut_dv_6,fut_dv_162])
    fut_dv_167 = client.submit(execute_task, TASKS['mBackground_00000029'], [fut_dv_9,fut_dv_162])
    fut_dv_168 = client.submit(execute_task, TASKS['mBackground_00000030'], [fut_dv_13,fut_dv_162])
    fut_dv_169 = client.submit(execute_task, TASKS['mBackground_00000031'], [fut_dv_17,fut_dv_162])
    fut_dv_170 = client.submit(execute_task, TASKS['mBackground_00000191'], [fut_dv_162,fut_dv_156])
    fut_dv_171 = client.submit(execute_task, TASKS['mImgtbl_00000032'], [fut_dv_163,fut_dv_164,fut_dv_165,fut_dv_166,fut_dv_167,fut_dv_168,fut_dv_169,fut_dv_170])
    fut_dv_172 = client.submit(execute_task, TASKS['mAdd_00000033'], [fut_dv_163,fut_dv_164,fut_dv_165,fut_dv_166,fut_dv_167,fut_dv_168,fut_dv_169,fut_dv_171,fut_dv_170])
    fut_dv_173 = client.submit(execute_task, TASKS['mViewer_00000034'], [fut_dv_172])
    fut_dv_174 = client.submit(execute_task, TASKS['mProject_00000194'], [])
    fut_dv_175 = client.submit(execute_task, TASKS['mDiffFit_00000193'], [fut_dv_60,fut_dv_174])
    fut_dv_176 = client.submit(execute_task, TASKS['mDiffFit_00000076'], [fut_dv_55,fut_dv_56,fut_dv_174])
    fut_dv_177 = client.submit(execute_task, TASKS['mDiffFit_00000195'], [fut_dv_69,fut_dv_174])
    fut_dv_178 = client.submit(execute_task, TASKS['mConcatFit_00000091'], [fut_dv_176,fut_dv_61,fut_dv_70,fut_dv_62,fut_dv_71,fut_dv_59,fut_dv_63,fut_dv_66,fut_dv_72,fut_dv_64,fut_dv_67,fut_dv_73,fut_dv_68,fut_dv_74,fut_dv_75,fut_dv_152,fut_dv_153,fut_dv_148,fut_dv_149,fut_dv_155,fut_dv_145,fut_dv_146,fut_dv_154,fut_dv_150,fut_dv_175,fut_dv_177])
    fut_dv_179 = client.submit(execute_task, TASKS['mBgModel_00000092'], [fut_dv_178])
    fut_dv_180 = client.submit(execute_task, TASKS['mBackground_00000093'], [fut_dv_55,fut_dv_179])
    fut_dv_181 = client.submit(execute_task, TASKS['mBackground_00000094'], [fut_dv_56,fut_dv_179])
    fut_dv_182 = client.submit(execute_task, TASKS['mBackground_00000095'], [fut_dv_57,fut_dv_179])
    fut_dv_183 = client.submit(execute_task, TASKS['mBackground_00000096'], [fut_dv_58,fut_dv_179])
    fut_dv_184 = client.submit(execute_task, TASKS['mBackground_00000097'], [fut_dv_60,fut_dv_179])
    fut_dv_185 = client.submit(execute_task, TASKS['mBackground_00000098'], [fut_dv_65,fut_dv_179])
    fut_dv_186 = client.submit(execute_task, TASKS['mBackground_00000099'], [fut_dv_69,fut_dv_179])
    fut_dv_187 = client.submit(execute_task, TASKS['mBackground_00000173'], [fut_dv_179,fut_dv_147])
    fut_dv_188 = client.submit(execute_task, TASKS['mBackground_00000174'], [fut_dv_179,fut_dv_144])
    fut_dv_189 = client.submit(execute_task, TASKS['mBackground_00000183'], [fut_dv_179,fut_dv_151])
    fut_dv_190 = client.submit(execute_task, TASKS['mBackground_00000192'], [fut_dv_179,fut_dv_174])
    fut_dv_191 = client.submit(execute_task, TASKS['mImgtbl_00000100'], [fut_dv_180,fut_dv_181,fut_dv_182,fut_dv_183,fut_dv_184,fut_dv_185,fut_dv_186,fut_dv_187,fut_dv_188,fut_dv_189,fut_dv_190])
    fut_dv_192 = client.submit(execute_task, TASKS['mAdd_00000101'], [fut_dv_180,fut_dv_181,fut_dv_182,fut_dv_183,fut_dv_184,fut_dv_185,fut_dv_186,fut_dv_191,fut_dv_187,fut_dv_188,fut_dv_189,fut_dv_190])
    fut_dv_193 = client.submit(execute_task, TASKS['mViewer_00000102'], [fut_dv_192])
    fut_dv_194 = client.submit(execute_task, TASKS['mViewer_00000103'], [fut_dv_172,fut_dv_53,fut_dv_192,fut_dv_108,fut_dv_142])
    TASKS['mViewer_00000103'] = fut_dv_194.result()
    TASKS['mViewer_00000102'] = fut_dv_193.result()
    TASKS['mAdd_00000101'] = fut_dv_192.result()
    TASKS['mImgtbl_00000100'] = fut_dv_191.result()
    TASKS['mBackground_00000192'] = fut_dv_190.result()
    TASKS['mBackground_00000183'] = fut_dv_189.result()
    TASKS['mBackground_00000174'] = fut_dv_188.result()
    TASKS['mBackground_00000173'] = fut_dv_187.result()
    TASKS['mBackground_00000099'] = fut_dv_186.result()
    TASKS['mBackground_00000098'] = fut_dv_185.result()
    TASKS['mBackground_00000097'] = fut_dv_184.result()
    TASKS['mBackground_00000096'] = fut_dv_183.result()
    TASKS['mBackground_00000095'] = fut_dv_182.result()
    TASKS['mBackground_00000094'] = fut_dv_181.result()
    TASKS['mBackground_00000093'] = fut_dv_180.result()
    TASKS['mBgModel_00000092'] = fut_dv_179.result()
    TASKS['mConcatFit_00000091'] = fut_dv_178.result()
    TASKS['mDiffFit_00000195'] = fut_dv_177.result()
    TASKS['mDiffFit_00000076'] = fut_dv_176.result()
    TASKS['mDiffFit_00000193'] = fut_dv_175.result()
    TASKS['mProject_00000194'] = fut_dv_174.result()
    TASKS['mViewer_00000034'] = fut_dv_173.result()
    TASKS['mAdd_00000033'] = fut_dv_172.result()
    TASKS['mImgtbl_00000032'] = fut_dv_171.result()
    TASKS['mBackground_00000191'] = fut_dv_170.result()
    TASKS['mBackground_00000031'] = fut_dv_169.result()
    TASKS['mBackground_00000030'] = fut_dv_168.result()
    TASKS['mBackground_00000029'] = fut_dv_167.result()
    TASKS['mBackground_00000028'] = fut_dv_166.result()
    TASKS['mBackground_00000027'] = fut_dv_165.result()
    TASKS['mBackground_00000026'] = fut_dv_164.result()
    TASKS['mBackground_00000025'] = fut_dv_163.result()
    TASKS['mBgModel_00000024'] = fut_dv_162.result()
    TASKS['mConcatFit_00000023'] = fut_dv_161.result()
    TASKS['mDiffFit_00000011'] = fut_dv_160.result()
    TASKS['mDiffFit_00000189'] = fut_dv_159.result()
    TASKS['mDiffFit_00000190'] = fut_dv_158.result()
    TASKS['mDiffFit_00000187'] = fut_dv_157.result()
    TASKS['mProject_00000188'] = fut_dv_156.result()
    TASKS['mDiffFit_00000181'] = fut_dv_155.result()
    TASKS['mDiffFit_00000185'] = fut_dv_154.result()
    TASKS['mDiffFit_00000176'] = fut_dv_153.result()
    TASKS['mDiffFit_00000172'] = fut_dv_152.result()
    TASKS['mProject_00000180'] = fut_dv_151.result()
    TASKS['mDiffFit_00000186'] = fut_dv_150.result()
    TASKS['mDiffFit_00000178'] = fut_dv_149.result()
    TASKS['mDiffFit_00000177'] = fut_dv_148.result()
    TASKS['mProject_00000179'] = fut_dv_147.result()
    TASKS['mDiffFit_00000184'] = fut_dv_146.result()
    TASKS['mDiffFit_00000182'] = fut_dv_145.result()
    TASKS['mProject_00000175'] = fut_dv_144.result()
    TASKS['mViewer_00000141'] = fut_dv_143.result()
    TASKS['mAdd_00000158'] = fut_dv_142.result()
    TASKS['mImgtbl_00000153'] = fut_dv_141.result()
    TASKS['mBackground_00000171'] = fut_dv_140.result()
    TASKS['mBackground_00000169'] = fut_dv_139.result()
    TASKS['mBackground_00000161'] = fut_dv_138.result()
    TASKS['mBackground_00000157'] = fut_dv_137.result()
    TASKS['mBackground_00000154'] = fut_dv_136.result()
    TASKS['mBackground_00000149'] = fut_dv_135.result()
    TASKS['mBackground_00000142'] = fut_dv_134.result()
    TASKS['mBgModel_00000162'] = fut_dv_133.result()
    TASKS['mConcatFit_00000147'] = fut_dv_132.result()
    TASKS['mDiffFit_00000160'] = fut_dv_131.result()
    TASKS['mDiffFit_00000151'] = fut_dv_130.result()
    TASKS['mDiffFit_00000145'] = fut_dv_129.result()
    TASKS['mDiffFit_00000140'] = fut_dv_128.result()
    TASKS['mProject_00000170'] = fut_dv_127.result()
    TASKS['mDiffFit_00000165'] = fut_dv_126.result()
    TASKS['mDiffFit_00000156'] = fut_dv_125.result()
    TASKS['mDiffFit_00000150'] = fut_dv_124.result()
    TASKS['mDiffFit_00000143'] = fut_dv_123.result()
    TASKS['mDiffFit_00000138'] = fut_dv_122.result()
    TASKS['mProject_00000167'] = fut_dv_121.result()
    TASKS['mDiffFit_00000159'] = fut_dv_120.result()
    TASKS['mDiffFit_00000146'] = fut_dv_119.result()
    TASKS['mProject_00000164'] = fut_dv_118.result()
    TASKS['mDiffFit_00000163'] = fut_dv_117.result()
    TASKS['mProject_00000155'] = fut_dv_116.result()
    TASKS['mDiffFit_00000152'] = fut_dv_115.result()
    TASKS['mDiffFit_00000166'] = fut_dv_114.result()
    TASKS['mProject_00000148'] = fut_dv_113.result()
    TASKS['mDiffFit_00000168'] = fut_dv_112.result()
    TASKS['mProject_00000144'] = fut_dv_111.result()
    TASKS['mProject_00000139'] = fut_dv_110.result()
    TASKS['mViewer_00000107'] = fut_dv_109.result()
    TASKS['mAdd_00000124'] = fut_dv_108.result()
    TASKS['mImgtbl_00000119'] = fut_dv_107.result()
    TASKS['mBackground_00000137'] = fut_dv_106.result()
    TASKS['mBackground_00000135'] = fut_dv_105.result()
    TASKS['mBackground_00000127'] = fut_dv_104.result()
    TASKS['mBackground_00000123'] = fut_dv_103.result()
    TASKS['mBackground_00000120'] = fut_dv_102.result()
    TASKS['mBackground_00000115'] = fut_dv_101.result()
    TASKS['mBackground_00000108'] = fut_dv_100.result()
    TASKS['mBgModel_00000128'] = fut_dv_99.result()
    TASKS['mConcatFit_00000113'] = fut_dv_98.result()
    TASKS['mDiffFit_00000126'] = fut_dv_97.result()
    TASKS['mDiffFit_00000117'] = fut_dv_96.result()
    TASKS['mDiffFit_00000111'] = fut_dv_95.result()
    TASKS['mDiffFit_00000106'] = fut_dv_94.result()
    TASKS['mProject_00000136'] = fut_dv_93.result()
    TASKS['mDiffFit_00000131'] = fut_dv_92.result()
    TASKS['mDiffFit_00000122'] = fut_dv_91.result()
    TASKS['mDiffFit_00000116'] = fut_dv_90.result()
    TASKS['mDiffFit_00000109'] = fut_dv_89.result()
    TASKS['mDiffFit_00000104'] = fut_dv_88.result()
    TASKS['mProject_00000133'] = fut_dv_87.result()
    TASKS['mDiffFit_00000125'] = fut_dv_86.result()
    TASKS['mDiffFit_00000112'] = fut_dv_85.result()
    TASKS['mProject_00000130'] = fut_dv_84.result()
    TASKS['mDiffFit_00000129'] = fut_dv_83.result()
    TASKS['mProject_00000121'] = fut_dv_82.result()
    TASKS['mDiffFit_00000118'] = fut_dv_81.result()
    TASKS['mDiffFit_00000132'] = fut_dv_80.result()
    TASKS['mProject_00000114'] = fut_dv_79.result()
    TASKS['mDiffFit_00000134'] = fut_dv_78.result()
    TASKS['mProject_00000110'] = fut_dv_77.result()
    TASKS['mProject_00000105'] = fut_dv_76.result()
    TASKS['mDiffFit_00000090'] = fut_dv_75.result()
    TASKS['mDiffFit_00000089'] = fut_dv_74.result()
    TASKS['mDiffFit_00000087'] = fut_dv_73.result()
    TASKS['mDiffFit_00000084'] = fut_dv_72.result()
    TASKS['mDiffFit_00000080'] = fut_dv_71.result()
    TASKS['mDiffFit_00000078'] = fut_dv_70.result()
    TASKS['mProject_00000075'] = fut_dv_69.result()
    TASKS['mDiffFit_00000088'] = fut_dv_68.result()
    TASKS['mDiffFit_00000086'] = fut_dv_67.result()
    TASKS['mDiffFit_00000083'] = fut_dv_66.result()
    TASKS['mProject_00000074'] = fut_dv_65.result()
    TASKS['mDiffFit_00000085'] = fut_dv_64.result()
    TASKS['mDiffFit_00000082'] = fut_dv_63.result()
    TASKS['mDiffFit_00000079'] = fut_dv_62.result()
    TASKS['mDiffFit_00000077'] = fut_dv_61.result()
    TASKS['mProject_00000073'] = fut_dv_60.result()
    TASKS['mDiffFit_00000081'] = fut_dv_59.result()
    TASKS['mProject_00000072'] = fut_dv_58.result()
    TASKS['mProject_00000071'] = fut_dv_57.result()
    TASKS['mProject_00000070'] = fut_dv_56.result()
    TASKS['mProject_00000069'] = fut_dv_55.result()
    TASKS['mViewer_00000068'] = fut_dv_54.result()
    TASKS['mAdd_00000067'] = fut_dv_53.result()
    TASKS['mImgtbl_00000066'] = fut_dv_52.result()
    TASKS['mBackground_00000065'] = fut_dv_51.result()
    TASKS['mBackground_00000064'] = fut_dv_50.result()
    TASKS['mBackground_00000063'] = fut_dv_49.result()
    TASKS['mBackground_00000062'] = fut_dv_48.result()
    TASKS['mBackground_00000061'] = fut_dv_47.result()
    TASKS['mBackground_00000060'] = fut_dv_46.result()
    TASKS['mBackground_00000059'] = fut_dv_45.result()
    TASKS['mBgModel_00000058'] = fut_dv_44.result()
    TASKS['mConcatFit_00000057'] = fut_dv_43.result()
    TASKS['mDiffFit_00000056'] = fut_dv_42.result()
    TASKS['mDiffFit_00000055'] = fut_dv_41.result()
    TASKS['mDiffFit_00000053'] = fut_dv_40.result()
    TASKS['mDiffFit_00000052'] = fut_dv_39.result()
    TASKS['mDiffFit_00000048'] = fut_dv_38.result()
    TASKS['mDiffFit_00000045'] = fut_dv_37.result()
    TASKS['mProject_00000041'] = fut_dv_36.result()
    TASKS['mDiffFit_00000054'] = fut_dv_35.result()
    TASKS['mDiffFit_00000051'] = fut_dv_34.result()
    TASKS['mDiffFit_00000044'] = fut_dv_33.result()
    TASKS['mProject_00000040'] = fut_dv_32.result()
    TASKS['mDiffFit_00000050'] = fut_dv_31.result()
    TASKS['mDiffFit_00000043'] = fut_dv_30.result()
    TASKS['mProject_00000039'] = fut_dv_29.result()
    TASKS['mDiffFit_00000049'] = fut_dv_28.result()
    TASKS['mDiffFit_00000047'] = fut_dv_27.result()
    TASKS['mProject_00000038'] = fut_dv_26.result()
    TASKS['mDiffFit_00000046'] = fut_dv_25.result()
    TASKS['mDiffFit_00000042'] = fut_dv_24.result()
    TASKS['mProject_00000037'] = fut_dv_23.result()
    TASKS['mProject_00000036'] = fut_dv_22.result()
    TASKS['mProject_00000035'] = fut_dv_21.result()
    TASKS['mDiffFit_00000022'] = fut_dv_20.result()
    TASKS['mDiffFit_00000020'] = fut_dv_19.result()
    TASKS['mDiffFit_00000016'] = fut_dv_18.result()
    TASKS['mProject_00000007'] = fut_dv_17.result()
    TASKS['mDiffFit_00000019'] = fut_dv_16.result()
    TASKS['mDiffFit_00000015'] = fut_dv_15.result()
    TASKS['mDiffFit_00000010'] = fut_dv_14.result()
    TASKS['mProject_00000006'] = fut_dv_13.result()
    TASKS['mDiffFit_00000021'] = fut_dv_12.result()
    TASKS['mDiffFit_00000018'] = fut_dv_11.result()
    TASKS['mDiffFit_00000014'] = fut_dv_10.result()
    TASKS['mProject_00000005'] = fut_dv_9.result()
    TASKS['mDiffFit_00000017'] = fut_dv_8.result()
    TASKS['mDiffFit_00000013'] = fut_dv_7.result()
    TASKS['mProject_00000004'] = fut_dv_6.result()
    TASKS['mDiffFit_00000012'] = fut_dv_5.result()
    TASKS['mDiffFit_00000009'] = fut_dv_4.result()
    TASKS['mProject_00000003'] = fut_dv_3.result()
    TASKS['mDiffFit_00000008'] = fut_dv_2.result()
    TASKS['mProject_00000002'] = fut_dv_1.result()
    TASKS['mProject_00000001'] = fut_dv_0.result()
    return TASKS


def process_arguments():
    parser = argparse.ArgumentParser(prog=sys.argv[0],
                                     description='Runs a (translated) workflow using Dask')
    parser.add_argument("-sim", "--simulate",
                        help="Simulate all tasks (default: run the tasks for real)", action="store_true")
    parser.add_argument("-s", "--seed", help="Randomizer seed (used only when simulating tasks)", default=42)
    return parser.parse_args()


def to_json(obj):
    return json.dumps(obj, indent=2, default=lambda o: o.__dict__)


if __name__ == '__main__':
    # FLOWCEPT_INIT
    args = process_arguments()
    with build_dask_client() as client:
        tasks = run_workflow(client, args.simulate, seed=int(args.seed))
    with open("run.json", "w") as fp:
        fp.write(to_json(tasks))
    # FLOWCEPT_END
