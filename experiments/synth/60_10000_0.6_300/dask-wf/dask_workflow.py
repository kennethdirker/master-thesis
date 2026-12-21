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
    cpu_count = 2  
    threads_per_cpu = 2
    return Client(n_workers=cpu_count, threads_per_worker=threads_per_cpu)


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
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000001', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0001"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0001'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000002'] = WorkflowTask(dag_id = 'mProject_00000002',
                 name = 'mProject_00000002',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000002', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000003'] = WorkflowTask(dag_id = 'mProject_00000003',
                 name = 'mProject_00000003',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000003', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0003"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0003'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000004'] = WorkflowTask(dag_id = 'mProject_00000004',
                 name = 'mProject_00000004',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000004', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000005'] = WorkflowTask(dag_id = 'mProject_00000005',
                 name = 'mProject_00000005',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000005', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000006'] = WorkflowTask(dag_id = 'mProject_00000006',
                 name = 'mProject_00000006',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000006', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000007'] = WorkflowTask(dag_id = 'mProject_00000007',
                 name = 'mProject_00000007',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000007', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0007"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0007'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000008'] = WorkflowTask(dag_id = 'mProject_00000008',
                 name = 'mProject_00000008',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000008', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0008"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0008'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000009'] = WorkflowTask(dag_id = 'mProject_00000009',
                 name = 'mProject_00000009',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000009', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000010'] = WorkflowTask(dag_id = 'mDiffFit_00000010',
                 name = 'mDiffFit_00000010',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000010', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000010_outfile_0010": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000010_outfile_0010'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000011'] = WorkflowTask(dag_id = 'mDiffFit_00000011',
                 name = 'mDiffFit_00000011',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000011', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000011_outfile_0011": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000011_outfile_0011'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000012'] = WorkflowTask(dag_id = 'mDiffFit_00000012',
                 name = 'mDiffFit_00000012',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000012', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000012_outfile_0012": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000012_outfile_0012'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000013'] = WorkflowTask(dag_id = 'mDiffFit_00000013',
                 name = 'mDiffFit_00000013',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000013', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000013_outfile_0013": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000013_outfile_0013'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000014'] = WorkflowTask(dag_id = 'mDiffFit_00000014',
                 name = 'mDiffFit_00000014',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000014', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000014_outfile_0014": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000014_outfile_0014'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000015'] = WorkflowTask(dag_id = 'mDiffFit_00000015',
                 name = 'mDiffFit_00000015',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000015', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000015_outfile_0015": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000015_outfile_0015'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000016'] = WorkflowTask(dag_id = 'mDiffFit_00000016',
                 name = 'mDiffFit_00000016',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000016', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000016_outfile_0016": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000016_outfile_0016'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000017'] = WorkflowTask(dag_id = 'mDiffFit_00000017',
                 name = 'mDiffFit_00000017',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000017', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000017_outfile_0017": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000017_outfile_0017'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000018'] = WorkflowTask(dag_id = 'mDiffFit_00000018',
                 name = 'mDiffFit_00000018',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000018', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000018_outfile_0018": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000018_outfile_0018'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000019'] = WorkflowTask(dag_id = 'mDiffFit_00000019',
                 name = 'mDiffFit_00000019',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000019', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000019_outfile_0019": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000019_outfile_0019'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000020'] = WorkflowTask(dag_id = 'mDiffFit_00000020',
                 name = 'mDiffFit_00000020',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000020', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000020_outfile_0020": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000020_outfile_0020'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000021'] = WorkflowTask(dag_id = 'mDiffFit_00000021',
                 name = 'mDiffFit_00000021',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000021', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000021_outfile_0021": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000021_outfile_0021'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000022'] = WorkflowTask(dag_id = 'mDiffFit_00000022',
                 name = 'mDiffFit_00000022',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000022', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000022_outfile_0022": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255", "60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255', '60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000022_outfile_0022'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000023'] = WorkflowTask(dag_id = 'mDiffFit_00000023',
                 name = 'mDiffFit_00000023',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000023', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000023_outfile_0023": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000023_outfile_0023'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000024'] = WorkflowTask(dag_id = 'mDiffFit_00000024',
                 name = 'mDiffFit_00000024',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000024', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000024_outfile_0024": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000024_outfile_0024'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000025'] = WorkflowTask(dag_id = 'mDiffFit_00000025',
                 name = 'mDiffFit_00000025',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000025', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000025_outfile_0025": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000025_outfile_0025'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000026'] = WorkflowTask(dag_id = 'mDiffFit_00000026',
                 name = 'mDiffFit_00000026',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000026', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000026_outfile_0026": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000026_outfile_0026'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000027'] = WorkflowTask(dag_id = 'mDiffFit_00000027',
                 name = 'mDiffFit_00000027',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000027', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000027_outfile_0027": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000027_outfile_0027'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000028'] = WorkflowTask(dag_id = 'mDiffFit_00000028',
                 name = 'mDiffFit_00000028',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000028', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000028_outfile_0028": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000028_outfile_0028'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000029'] = WorkflowTask(dag_id = 'mDiffFit_00000029',
                 name = 'mDiffFit_00000029',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000029', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000029_outfile_0029": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000029_outfile_0029'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000030'] = WorkflowTask(dag_id = 'mDiffFit_00000030',
                 name = 'mDiffFit_00000030',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000030', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000030_outfile_0030": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000030_outfile_0030'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000031'] = WorkflowTask(dag_id = 'mDiffFit_00000031',
                 name = 'mDiffFit_00000031',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000031', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000031_outfile_0031": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000031_outfile_0031'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000032'] = WorkflowTask(dag_id = 'mDiffFit_00000032',
                 name = 'mDiffFit_00000032',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000032', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000032_outfile_0032": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000032_outfile_0032'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000033'] = WorkflowTask(dag_id = 'mDiffFit_00000033',
                 name = 'mDiffFit_00000033',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000033', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000033_outfile_0033": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000033_outfile_0033'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000034'] = WorkflowTask(dag_id = 'mDiffFit_00000034',
                 name = 'mDiffFit_00000034',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000034', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000034_outfile_0034": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000034_outfile_0034'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000035'] = WorkflowTask(dag_id = 'mDiffFit_00000035',
                 name = 'mDiffFit_00000035',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000035', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000035_outfile_0035": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000035_outfile_0035'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000036'] = WorkflowTask(dag_id = 'mDiffFit_00000036',
                 name = 'mDiffFit_00000036',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000036', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000036_outfile_0036": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000036_outfile_0036'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000037'] = WorkflowTask(dag_id = 'mDiffFit_00000037',
                 name = 'mDiffFit_00000037',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000037', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000037_outfile_0037": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000037_outfile_0037'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000038'] = WorkflowTask(dag_id = 'mDiffFit_00000038',
                 name = 'mDiffFit_00000038',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000038', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000038_outfile_0038": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000038_outfile_0038'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000039'] = WorkflowTask(dag_id = 'mDiffFit_00000039',
                 name = 'mDiffFit_00000039',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000039', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000039_outfile_0039": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000039_outfile_0039'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000040'] = WorkflowTask(dag_id = 'mDiffFit_00000040',
                 name = 'mDiffFit_00000040',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000040', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000040_outfile_0040": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000040_outfile_0040'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000041'] = WorkflowTask(dag_id = 'mDiffFit_00000041',
                 name = 'mDiffFit_00000041',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000041', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000041_outfile_0041": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000041_outfile_0041'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000042'] = WorkflowTask(dag_id = 'mDiffFit_00000042',
                 name = 'mDiffFit_00000042',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000042', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000042_outfile_0042": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000042_outfile_0042'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000043'] = WorkflowTask(dag_id = 'mDiffFit_00000043',
                 name = 'mDiffFit_00000043',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000043', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000043_outfile_0043": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000043_outfile_0043'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000044'] = WorkflowTask(dag_id = 'mDiffFit_00000044',
                 name = 'mDiffFit_00000044',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000044', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000044_outfile_0044": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000044_outfile_0044'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000045'] = WorkflowTask(dag_id = 'mDiffFit_00000045',
                 name = 'mDiffFit_00000045',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000045', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000045_outfile_0045": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000045_outfile_0045'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000046'] = WorkflowTask(dag_id = 'mConcatFit_00000046',
                 name = 'mConcatFit_00000046',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mConcatFit_00000046', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mConcatFit_00000046_outfile_0046": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mDiffFit_00000254_outfile_0254", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000251_outfile_0251", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000014_outfile_0014", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000278_outfile_0278", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000032_outfile_0032", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000028_outfile_0028", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000029_outfile_0029", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000017_outfile_0017", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000041_outfile_0041", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000260_outfile_0260", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000039_outfile_0039", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000031_outfile_0031", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000258_outfile_0258", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000022_outfile_0022", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000015_outfile_0015", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000262_outfile_0262", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000274_outfile_0274", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000027_outfile_0027", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000045_outfile_0045", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000277_outfile_0277", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000018_outfile_0018", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000011_outfile_0011", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000019_outfile_0019", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000020_outfile_0020", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000021_outfile_0021", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000249_outfile_0249", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000279_outfile_0279", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000030_outfile_0030", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000256_outfile_0256", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000280_outfile_0280", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000276_outfile_0276", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000025_outfile_0025", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000026_outfile_0026", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000044_outfile_0044", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000042_outfile_0042", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000040_outfile_0040", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000247_outfile_0247", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000023_outfile_0023", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000248_outfile_0248", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000038_outfile_0038", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000037_outfile_0037", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000033_outfile_0033", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000252_outfile_0252", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000259_outfile_0259", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000024_outfile_0024", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000263_outfile_0263", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000250_outfile_0250", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000016_outfile_0016", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000261_outfile_0261", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000010_outfile_0010", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000034_outfile_0034", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000035_outfile_0035", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000043_outfile_0043", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000281_outfile_0281", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000036_outfile_0036", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000013_outfile_0013", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000012_outfile_0012"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000254_outfile_0254', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000251_outfile_0251', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000014_outfile_0014', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000278_outfile_0278', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000032_outfile_0032', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000028_outfile_0028', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000029_outfile_0029', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000017_outfile_0017', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000041_outfile_0041', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000260_outfile_0260', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000039_outfile_0039', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000031_outfile_0031', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000258_outfile_0258', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000022_outfile_0022', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000015_outfile_0015', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000262_outfile_0262', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000274_outfile_0274', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000027_outfile_0027', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000045_outfile_0045', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000277_outfile_0277', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000018_outfile_0018', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000011_outfile_0011', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000019_outfile_0019', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000020_outfile_0020', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000021_outfile_0021', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000249_outfile_0249', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000279_outfile_0279', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000030_outfile_0030', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000256_outfile_0256', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000280_outfile_0280', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000276_outfile_0276', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000025_outfile_0025', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000026_outfile_0026', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000044_outfile_0044', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000042_outfile_0042', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000040_outfile_0040', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000247_outfile_0247', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000023_outfile_0023', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000248_outfile_0248', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000038_outfile_0038', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000037_outfile_0037', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000033_outfile_0033', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000252_outfile_0252', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000259_outfile_0259', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000024_outfile_0024', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000263_outfile_0263', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000250_outfile_0250', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000016_outfile_0016', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000261_outfile_0261', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000010_outfile_0010', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000034_outfile_0034', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000035_outfile_0035', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000043_outfile_0043', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000281_outfile_0281', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000036_outfile_0036', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000013_outfile_0013', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000012_outfile_0012'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000046_outfile_0046'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000047'] = WorkflowTask(dag_id = 'mBgModel_00000047',
                 name = 'mBgModel_00000047',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBgModel_00000047', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mConcatFit_00000046_outfile_0046"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000046_outfile_0046'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000048'] = WorkflowTask(dag_id = 'mBackground_00000048',
                 name = 'mBackground_00000048',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000048', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000049'] = WorkflowTask(dag_id = 'mBackground_00000049',
                 name = 'mBackground_00000049',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000049', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000050'] = WorkflowTask(dag_id = 'mBackground_00000050',
                 name = 'mBackground_00000050',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000050', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000051'] = WorkflowTask(dag_id = 'mBackground_00000051',
                 name = 'mBackground_00000051',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000051', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000052'] = WorkflowTask(dag_id = 'mBackground_00000052',
                 name = 'mBackground_00000052',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000052', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000053'] = WorkflowTask(dag_id = 'mBackground_00000053',
                 name = 'mBackground_00000053',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000053', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000054'] = WorkflowTask(dag_id = 'mBackground_00000054',
                 name = 'mBackground_00000054',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000054', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000055'] = WorkflowTask(dag_id = 'mBackground_00000055',
                 name = 'mBackground_00000055',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000055', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000056'] = WorkflowTask(dag_id = 'mBackground_00000056',
                 name = 'mBackground_00000056',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000056', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000057'] = WorkflowTask(dag_id = 'mImgtbl_00000057',
                 name = 'mImgtbl_00000057',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mImgtbl_00000057', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mImgtbl_00000057_outfile_0057": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050", "60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053", "60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051", "60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253", "60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056", "60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052", "60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049", "60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275", "60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257", "60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055", "60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054", "60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050', '60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053', '60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051', '60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253', '60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056', '60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052', '60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049', '60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275', '60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257', '60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055', '60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054', '60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mImgtbl_00000057_outfile_0057'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000058'] = WorkflowTask(dag_id = 'mAdd_00000058',
                 name = 'mAdd_00000058',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mAdd_00000058', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050", "60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053", "60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051", "60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253", "60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056", "60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052", "60_10000_0.6_300/dask-wf/data/mImgtbl_00000057_outfile_0057", "60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049", "60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275", "60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257", "60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055", "60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054", "60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000050_outfile_0050', '60_10000_0.6_300/dask-wf/data/mBackground_00000053_outfile_0053', '60_10000_0.6_300/dask-wf/data/mBackground_00000051_outfile_0051', '60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253', '60_10000_0.6_300/dask-wf/data/mBackground_00000056_outfile_0056', '60_10000_0.6_300/dask-wf/data/mBackground_00000052_outfile_0052', '60_10000_0.6_300/dask-wf/data/mImgtbl_00000057_outfile_0057', '60_10000_0.6_300/dask-wf/data/mBackground_00000049_outfile_0049', '60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275', '60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257', '60_10000_0.6_300/dask-wf/data/mBackground_00000055_outfile_0055', '60_10000_0.6_300/dask-wf/data/mBackground_00000054_outfile_0054', '60_10000_0.6_300/dask-wf/data/mBackground_00000048_outfile_0048'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000059'] = WorkflowTask(dag_id = 'mViewer_00000059',
                 name = 'mViewer_00000059',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mViewer_00000059', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mViewer_00000059_outfile_0059": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mViewer_00000059_outfile_0059'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000060'] = WorkflowTask(dag_id = 'mProject_00000060',
                 name = 'mProject_00000060',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000060', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0010"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0010'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000061'] = WorkflowTask(dag_id = 'mProject_00000061',
                 name = 'mProject_00000061',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000061', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0011"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0011'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000062'] = WorkflowTask(dag_id = 'mProject_00000062',
                 name = 'mProject_00000062',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000062', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0012"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0012'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000063'] = WorkflowTask(dag_id = 'mProject_00000063',
                 name = 'mProject_00000063',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000063', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0013"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0013'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000064'] = WorkflowTask(dag_id = 'mProject_00000064',
                 name = 'mProject_00000064',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000064', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0014"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0014'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000065'] = WorkflowTask(dag_id = 'mProject_00000065',
                 name = 'mProject_00000065',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000065', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0015"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0015'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000066'] = WorkflowTask(dag_id = 'mProject_00000066',
                 name = 'mProject_00000066',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000066', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0016"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0016'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000067'] = WorkflowTask(dag_id = 'mProject_00000067',
                 name = 'mProject_00000067',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000067', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0017"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0017'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000068'] = WorkflowTask(dag_id = 'mProject_00000068',
                 name = 'mProject_00000068',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000068', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0018"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0018'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000069'] = WorkflowTask(dag_id = 'mDiffFit_00000069',
                 name = 'mDiffFit_00000069',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000069', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000069_outfile_0069": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000069_outfile_0069'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000070'] = WorkflowTask(dag_id = 'mDiffFit_00000070',
                 name = 'mDiffFit_00000070',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000070', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000070_outfile_0070": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000070_outfile_0070'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000071'] = WorkflowTask(dag_id = 'mDiffFit_00000071',
                 name = 'mDiffFit_00000071',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000071', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000071_outfile_0071": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000071_outfile_0071'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000072'] = WorkflowTask(dag_id = 'mDiffFit_00000072',
                 name = 'mDiffFit_00000072',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000072', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000072_outfile_0072": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000072_outfile_0072'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000073'] = WorkflowTask(dag_id = 'mDiffFit_00000073',
                 name = 'mDiffFit_00000073',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000073', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000073_outfile_0073": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000073_outfile_0073'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000074'] = WorkflowTask(dag_id = 'mDiffFit_00000074',
                 name = 'mDiffFit_00000074',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000074', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000074_outfile_0074": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000074_outfile_0074'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000075'] = WorkflowTask(dag_id = 'mDiffFit_00000075',
                 name = 'mDiffFit_00000075',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000075', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000075_outfile_0075": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000075_outfile_0075'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000076'] = WorkflowTask(dag_id = 'mDiffFit_00000076',
                 name = 'mDiffFit_00000076',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000076', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000076_outfile_0076": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000076_outfile_0076'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000077'] = WorkflowTask(dag_id = 'mDiffFit_00000077',
                 name = 'mDiffFit_00000077',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000077', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000077_outfile_0077": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000077_outfile_0077'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000078'] = WorkflowTask(dag_id = 'mDiffFit_00000078',
                 name = 'mDiffFit_00000078',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000078', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000078_outfile_0078": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000078_outfile_0078'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000079'] = WorkflowTask(dag_id = 'mDiffFit_00000079',
                 name = 'mDiffFit_00000079',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000079', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000079_outfile_0079": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000079_outfile_0079'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000080'] = WorkflowTask(dag_id = 'mDiffFit_00000080',
                 name = 'mDiffFit_00000080',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000080', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000080_outfile_0080": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000080_outfile_0080'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000081'] = WorkflowTask(dag_id = 'mDiffFit_00000081',
                 name = 'mDiffFit_00000081',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000081', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000081_outfile_0081": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000081_outfile_0081'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000082'] = WorkflowTask(dag_id = 'mDiffFit_00000082',
                 name = 'mDiffFit_00000082',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000082', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000082_outfile_0082": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000082_outfile_0082'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000083'] = WorkflowTask(dag_id = 'mDiffFit_00000083',
                 name = 'mDiffFit_00000083',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000083', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000083_outfile_0083": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000083_outfile_0083'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000084'] = WorkflowTask(dag_id = 'mDiffFit_00000084',
                 name = 'mDiffFit_00000084',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000084', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000084_outfile_0084": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000084_outfile_0084'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000085'] = WorkflowTask(dag_id = 'mDiffFit_00000085',
                 name = 'mDiffFit_00000085',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000085', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000085_outfile_0085": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000085_outfile_0085'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000086'] = WorkflowTask(dag_id = 'mDiffFit_00000086',
                 name = 'mDiffFit_00000086',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000086', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000086_outfile_0086": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000086_outfile_0086'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000087'] = WorkflowTask(dag_id = 'mDiffFit_00000087',
                 name = 'mDiffFit_00000087',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000087', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000087_outfile_0087": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000087_outfile_0087'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000088'] = WorkflowTask(dag_id = 'mDiffFit_00000088',
                 name = 'mDiffFit_00000088',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000088', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000088_outfile_0088": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000088_outfile_0088'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000089'] = WorkflowTask(dag_id = 'mDiffFit_00000089',
                 name = 'mDiffFit_00000089',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000089', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000089_outfile_0089": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000089_outfile_0089'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000090'] = WorkflowTask(dag_id = 'mDiffFit_00000090',
                 name = 'mDiffFit_00000090',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000090', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000090_outfile_0090": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000090_outfile_0090'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000091'] = WorkflowTask(dag_id = 'mDiffFit_00000091',
                 name = 'mDiffFit_00000091',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000091', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000091_outfile_0091": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000091_outfile_0091'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000092'] = WorkflowTask(dag_id = 'mDiffFit_00000092',
                 name = 'mDiffFit_00000092',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000092', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000092_outfile_0092": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000092_outfile_0092'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000093'] = WorkflowTask(dag_id = 'mDiffFit_00000093',
                 name = 'mDiffFit_00000093',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000093', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000093_outfile_0093": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000093_outfile_0093'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000094'] = WorkflowTask(dag_id = 'mDiffFit_00000094',
                 name = 'mDiffFit_00000094',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000094', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000094_outfile_0094": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000094_outfile_0094'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000095'] = WorkflowTask(dag_id = 'mDiffFit_00000095',
                 name = 'mDiffFit_00000095',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000095', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000095_outfile_0095": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000095_outfile_0095'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000096'] = WorkflowTask(dag_id = 'mDiffFit_00000096',
                 name = 'mDiffFit_00000096',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000096', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000096_outfile_0096": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000096_outfile_0096'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000097'] = WorkflowTask(dag_id = 'mDiffFit_00000097',
                 name = 'mDiffFit_00000097',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000097', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000097_outfile_0097": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000097_outfile_0097'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000098'] = WorkflowTask(dag_id = 'mDiffFit_00000098',
                 name = 'mDiffFit_00000098',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000098', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000098_outfile_0098": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000098_outfile_0098'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000099'] = WorkflowTask(dag_id = 'mDiffFit_00000099',
                 name = 'mDiffFit_00000099',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000099', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000099_outfile_0099": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000099_outfile_0099'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000100'] = WorkflowTask(dag_id = 'mDiffFit_00000100',
                 name = 'mDiffFit_00000100',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000100', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000100_outfile_0100": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000100_outfile_0100'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000101'] = WorkflowTask(dag_id = 'mDiffFit_00000101',
                 name = 'mDiffFit_00000101',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000101', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000101_outfile_0101": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000101_outfile_0101'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000102'] = WorkflowTask(dag_id = 'mDiffFit_00000102',
                 name = 'mDiffFit_00000102',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000102', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000102_outfile_0102": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000102_outfile_0102'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000103'] = WorkflowTask(dag_id = 'mDiffFit_00000103',
                 name = 'mDiffFit_00000103',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000103', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000103_outfile_0103": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000103_outfile_0103'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000104'] = WorkflowTask(dag_id = 'mDiffFit_00000104',
                 name = 'mDiffFit_00000104',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000104', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000104_outfile_0104": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000104_outfile_0104'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000105'] = WorkflowTask(dag_id = 'mConcatFit_00000105',
                 name = 'mConcatFit_00000105',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mConcatFit_00000105', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mConcatFit_00000105_outfile_0105": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mDiffFit_00000070_outfile_0070", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000239_outfile_0239", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000098_outfile_0098", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000092_outfile_0092", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000084_outfile_0084", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000069_outfile_0069", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000090_outfile_0090", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000103_outfile_0103", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000272_outfile_0272", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000269_outfile_0269", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000075_outfile_0075", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000078_outfile_0078", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000100_outfile_0100", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000076_outfile_0076", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000081_outfile_0081", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000270_outfile_0270", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000077_outfile_0077", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000071_outfile_0071", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000104_outfile_0104", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000088_outfile_0088", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000271_outfile_0271", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000094_outfile_0094", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000093_outfile_0093", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000096_outfile_0096", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000102_outfile_0102", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000082_outfile_0082", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000074_outfile_0074", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000101_outfile_0101", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000244_outfile_0244", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000095_outfile_0095", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000265_outfile_0265", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000245_outfile_0245", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000083_outfile_0083", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000273_outfile_0273", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000238_outfile_0238", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000089_outfile_0089", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000086_outfile_0086", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000266_outfile_0266", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000091_outfile_0091", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000099_outfile_0099", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000085_outfile_0085", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000246_outfile_0246", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000087_outfile_0087", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000072_outfile_0072", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000242_outfile_0242", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000243_outfile_0243", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000079_outfile_0079", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000097_outfile_0097", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000080_outfile_0080", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000073_outfile_0073"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000070_outfile_0070', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000239_outfile_0239', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000098_outfile_0098', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000092_outfile_0092', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000084_outfile_0084', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000069_outfile_0069', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000090_outfile_0090', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000103_outfile_0103', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000272_outfile_0272', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000269_outfile_0269', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000075_outfile_0075', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000078_outfile_0078', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000100_outfile_0100', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000076_outfile_0076', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000081_outfile_0081', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000270_outfile_0270', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000077_outfile_0077', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000071_outfile_0071', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000104_outfile_0104', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000088_outfile_0088', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000271_outfile_0271', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000094_outfile_0094', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000093_outfile_0093', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000096_outfile_0096', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000102_outfile_0102', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000082_outfile_0082', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000074_outfile_0074', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000101_outfile_0101', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000244_outfile_0244', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000095_outfile_0095', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000265_outfile_0265', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000245_outfile_0245', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000083_outfile_0083', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000273_outfile_0273', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000238_outfile_0238', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000089_outfile_0089', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000086_outfile_0086', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000266_outfile_0266', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000091_outfile_0091', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000099_outfile_0099', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000085_outfile_0085', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000246_outfile_0246', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000087_outfile_0087', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000072_outfile_0072', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000242_outfile_0242', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000243_outfile_0243', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000079_outfile_0079', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000097_outfile_0097', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000080_outfile_0080', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000073_outfile_0073'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000105_outfile_0105'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000106'] = WorkflowTask(dag_id = 'mBgModel_00000106',
                 name = 'mBgModel_00000106',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBgModel_00000106', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mConcatFit_00000105_outfile_0105"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000105_outfile_0105'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000107'] = WorkflowTask(dag_id = 'mBackground_00000107',
                 name = 'mBackground_00000107',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000107', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000108'] = WorkflowTask(dag_id = 'mBackground_00000108',
                 name = 'mBackground_00000108',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000108', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000109'] = WorkflowTask(dag_id = 'mBackground_00000109',
                 name = 'mBackground_00000109',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000109', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000110'] = WorkflowTask(dag_id = 'mBackground_00000110',
                 name = 'mBackground_00000110',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000110', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000111'] = WorkflowTask(dag_id = 'mBackground_00000111',
                 name = 'mBackground_00000111',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000111', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000112'] = WorkflowTask(dag_id = 'mBackground_00000112',
                 name = 'mBackground_00000112',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000112', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000113'] = WorkflowTask(dag_id = 'mBackground_00000113',
                 name = 'mBackground_00000113',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000113', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000114'] = WorkflowTask(dag_id = 'mBackground_00000114',
                 name = 'mBackground_00000114',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000114', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000115'] = WorkflowTask(dag_id = 'mBackground_00000115',
                 name = 'mBackground_00000115',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000115', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000068_outfile_0068'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000116'] = WorkflowTask(dag_id = 'mImgtbl_00000116',
                 name = 'mImgtbl_00000116',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mImgtbl_00000116', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mImgtbl_00000116_outfile_0116": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108", "60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110", "60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107", "60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241", "60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115", "60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111", "60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268", "60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113", "60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114", "60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112", "60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108', '60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110', '60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107', '60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241', '60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115', '60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111', '60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268', '60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113', '60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114', '60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112', '60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mImgtbl_00000116_outfile_0116'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000117'] = WorkflowTask(dag_id = 'mAdd_00000117',
                 name = 'mAdd_00000117',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mAdd_00000117', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108", "60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110", "60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107", "60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241", "60_10000_0.6_300/dask-wf/data/mImgtbl_00000116_outfile_0116", "60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115", "60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111", "60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268", "60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113", "60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114", "60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112", "60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000108_outfile_0108', '60_10000_0.6_300/dask-wf/data/mBackground_00000110_outfile_0110', '60_10000_0.6_300/dask-wf/data/mBackground_00000107_outfile_0107', '60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241', '60_10000_0.6_300/dask-wf/data/mImgtbl_00000116_outfile_0116', '60_10000_0.6_300/dask-wf/data/mBackground_00000115_outfile_0115', '60_10000_0.6_300/dask-wf/data/mBackground_00000111_outfile_0111', '60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268', '60_10000_0.6_300/dask-wf/data/mBackground_00000113_outfile_0113', '60_10000_0.6_300/dask-wf/data/mBackground_00000114_outfile_0114', '60_10000_0.6_300/dask-wf/data/mBackground_00000112_outfile_0112', '60_10000_0.6_300/dask-wf/data/mBackground_00000109_outfile_0109'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000118'] = WorkflowTask(dag_id = 'mViewer_00000118',
                 name = 'mViewer_00000118',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mViewer_00000118', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mViewer_00000118_outfile_0118": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mViewer_00000118_outfile_0118'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000119'] = WorkflowTask(dag_id = 'mProject_00000119',
                 name = 'mProject_00000119',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000119', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0019"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0019'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000120'] = WorkflowTask(dag_id = 'mProject_00000120',
                 name = 'mProject_00000120',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000120', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0020"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0020'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000121'] = WorkflowTask(dag_id = 'mProject_00000121',
                 name = 'mProject_00000121',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000121', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0021"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0021'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000122'] = WorkflowTask(dag_id = 'mProject_00000122',
                 name = 'mProject_00000122',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000122', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0022"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0022'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000123'] = WorkflowTask(dag_id = 'mProject_00000123',
                 name = 'mProject_00000123',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000123', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0023"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0023'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000124'] = WorkflowTask(dag_id = 'mProject_00000124',
                 name = 'mProject_00000124',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000124', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0024"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0024'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000125'] = WorkflowTask(dag_id = 'mProject_00000125',
                 name = 'mProject_00000125',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000125', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0025"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0025'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000126'] = WorkflowTask(dag_id = 'mProject_00000126',
                 name = 'mProject_00000126',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000126', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0026"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0026'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000127'] = WorkflowTask(dag_id = 'mProject_00000127',
                 name = 'mProject_00000127',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000127', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0027"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0027'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000128'] = WorkflowTask(dag_id = 'mDiffFit_00000128',
                 name = 'mDiffFit_00000128',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000128', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000128_outfile_0128": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000128_outfile_0128'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000129'] = WorkflowTask(dag_id = 'mDiffFit_00000129',
                 name = 'mDiffFit_00000129',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000129', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000129_outfile_0129": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000129_outfile_0129'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000130'] = WorkflowTask(dag_id = 'mDiffFit_00000130',
                 name = 'mDiffFit_00000130',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000130', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000130_outfile_0130": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000130_outfile_0130'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000131'] = WorkflowTask(dag_id = 'mDiffFit_00000131',
                 name = 'mDiffFit_00000131',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000131', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000131_outfile_0131": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000131_outfile_0131'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000132'] = WorkflowTask(dag_id = 'mDiffFit_00000132',
                 name = 'mDiffFit_00000132',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000132', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000132_outfile_0132": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000132_outfile_0132'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000133'] = WorkflowTask(dag_id = 'mDiffFit_00000133',
                 name = 'mDiffFit_00000133',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000133', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000133_outfile_0133": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000133_outfile_0133'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000134'] = WorkflowTask(dag_id = 'mDiffFit_00000134',
                 name = 'mDiffFit_00000134',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000134', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000134_outfile_0134": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126", "60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126', '60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000134_outfile_0134'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000135'] = WorkflowTask(dag_id = 'mDiffFit_00000135',
                 name = 'mDiffFit_00000135',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000135', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000135_outfile_0135": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000135_outfile_0135'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000136'] = WorkflowTask(dag_id = 'mDiffFit_00000136',
                 name = 'mDiffFit_00000136',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000136', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000136_outfile_0136": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000136_outfile_0136'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000137'] = WorkflowTask(dag_id = 'mDiffFit_00000137',
                 name = 'mDiffFit_00000137',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000137', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000137_outfile_0137": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000137_outfile_0137'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000138'] = WorkflowTask(dag_id = 'mDiffFit_00000138',
                 name = 'mDiffFit_00000138',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000138', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000138_outfile_0138": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000138_outfile_0138'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000139'] = WorkflowTask(dag_id = 'mDiffFit_00000139',
                 name = 'mDiffFit_00000139',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000139', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000139_outfile_0139": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000139_outfile_0139'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000140'] = WorkflowTask(dag_id = 'mDiffFit_00000140',
                 name = 'mDiffFit_00000140',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000140', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000140_outfile_0140": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000140_outfile_0140'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000141'] = WorkflowTask(dag_id = 'mDiffFit_00000141',
                 name = 'mDiffFit_00000141',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000141', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000141_outfile_0141": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000141_outfile_0141'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000142'] = WorkflowTask(dag_id = 'mDiffFit_00000142',
                 name = 'mDiffFit_00000142',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000142', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000142_outfile_0142": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000142_outfile_0142'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000143'] = WorkflowTask(dag_id = 'mDiffFit_00000143',
                 name = 'mDiffFit_00000143',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000143', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000143_outfile_0143": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000143_outfile_0143'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000144'] = WorkflowTask(dag_id = 'mDiffFit_00000144',
                 name = 'mDiffFit_00000144',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000144', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000144_outfile_0144": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000144_outfile_0144'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000145'] = WorkflowTask(dag_id = 'mDiffFit_00000145',
                 name = 'mDiffFit_00000145',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000145', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000145_outfile_0145": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000145_outfile_0145'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000146'] = WorkflowTask(dag_id = 'mDiffFit_00000146',
                 name = 'mDiffFit_00000146',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000146', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000146_outfile_0146": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000146_outfile_0146'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000147'] = WorkflowTask(dag_id = 'mDiffFit_00000147',
                 name = 'mDiffFit_00000147',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000147', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000147_outfile_0147": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000147_outfile_0147'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000148'] = WorkflowTask(dag_id = 'mDiffFit_00000148',
                 name = 'mDiffFit_00000148',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000148', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000148_outfile_0148": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000148_outfile_0148'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000149'] = WorkflowTask(dag_id = 'mDiffFit_00000149',
                 name = 'mDiffFit_00000149',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000149', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000149_outfile_0149": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000149_outfile_0149'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000150'] = WorkflowTask(dag_id = 'mDiffFit_00000150',
                 name = 'mDiffFit_00000150',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000150', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000150_outfile_0150": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000150_outfile_0150'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000151'] = WorkflowTask(dag_id = 'mDiffFit_00000151',
                 name = 'mDiffFit_00000151',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000151', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000151_outfile_0151": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000151_outfile_0151'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000152'] = WorkflowTask(dag_id = 'mDiffFit_00000152',
                 name = 'mDiffFit_00000152',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000152', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000152_outfile_0152": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291", "60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291', '60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000152_outfile_0152'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000153'] = WorkflowTask(dag_id = 'mDiffFit_00000153',
                 name = 'mDiffFit_00000153',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000153', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000153_outfile_0153": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000153_outfile_0153'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000154'] = WorkflowTask(dag_id = 'mDiffFit_00000154',
                 name = 'mDiffFit_00000154',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000154', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000154_outfile_0154": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000154_outfile_0154'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000155'] = WorkflowTask(dag_id = 'mDiffFit_00000155',
                 name = 'mDiffFit_00000155',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000155', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000155_outfile_0155": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000155_outfile_0155'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000156'] = WorkflowTask(dag_id = 'mDiffFit_00000156',
                 name = 'mDiffFit_00000156',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000156', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000156_outfile_0156": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000156_outfile_0156'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000157'] = WorkflowTask(dag_id = 'mDiffFit_00000157',
                 name = 'mDiffFit_00000157',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000157', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000157_outfile_0157": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000157_outfile_0157'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000158'] = WorkflowTask(dag_id = 'mDiffFit_00000158',
                 name = 'mDiffFit_00000158',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000158', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000158_outfile_0158": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000158_outfile_0158'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000159'] = WorkflowTask(dag_id = 'mDiffFit_00000159',
                 name = 'mDiffFit_00000159',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000159', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000159_outfile_0159": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000159_outfile_0159'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000160'] = WorkflowTask(dag_id = 'mDiffFit_00000160',
                 name = 'mDiffFit_00000160',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000160', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000160_outfile_0160": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000160_outfile_0160'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000161'] = WorkflowTask(dag_id = 'mDiffFit_00000161',
                 name = 'mDiffFit_00000161',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000161', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000161_outfile_0161": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126", "60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126', '60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000161_outfile_0161'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000162'] = WorkflowTask(dag_id = 'mDiffFit_00000162',
                 name = 'mDiffFit_00000162',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000162', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000162_outfile_0162": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000162_outfile_0162'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000163'] = WorkflowTask(dag_id = 'mDiffFit_00000163',
                 name = 'mDiffFit_00000163',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000163', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000163_outfile_0163": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000163_outfile_0163'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000164'] = WorkflowTask(dag_id = 'mConcatFit_00000164',
                 name = 'mConcatFit_00000164',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mConcatFit_00000164', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mConcatFit_00000164_outfile_0164": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mDiffFit_00000161_outfile_0161", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000290_outfile_0290", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000133_outfile_0133", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000159_outfile_0159", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000134_outfile_0134", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000143_outfile_0143", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000157_outfile_0157", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000135_outfile_0135", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000288_outfile_0288", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000162_outfile_0162", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000132_outfile_0132", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000153_outfile_0153", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000149_outfile_0149", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000150_outfile_0150", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000163_outfile_0163", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000138_outfile_0138", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000154_outfile_0154", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000152_outfile_0152", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000136_outfile_0136", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000285_outfile_0285", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000158_outfile_0158", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000140_outfile_0140", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000144_outfile_0144", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000130_outfile_0130", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000139_outfile_0139", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000146_outfile_0146", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000142_outfile_0142", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000156_outfile_0156", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000160_outfile_0160", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000287_outfile_0287", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000289_outfile_0289", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000151_outfile_0151", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000286_outfile_0286", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000137_outfile_0137", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000128_outfile_0128", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000141_outfile_0141", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000147_outfile_0147", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000155_outfile_0155", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000145_outfile_0145", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000131_outfile_0131", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000283_outfile_0283", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000148_outfile_0148", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000129_outfile_0129"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000161_outfile_0161', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000290_outfile_0290', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000133_outfile_0133', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000159_outfile_0159', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000134_outfile_0134', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000143_outfile_0143', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000157_outfile_0157', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000135_outfile_0135', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000288_outfile_0288', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000162_outfile_0162', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000132_outfile_0132', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000153_outfile_0153', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000149_outfile_0149', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000150_outfile_0150', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000163_outfile_0163', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000138_outfile_0138', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000154_outfile_0154', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000152_outfile_0152', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000136_outfile_0136', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000285_outfile_0285', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000158_outfile_0158', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000140_outfile_0140', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000144_outfile_0144', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000130_outfile_0130', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000139_outfile_0139', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000146_outfile_0146', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000142_outfile_0142', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000156_outfile_0156', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000160_outfile_0160', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000287_outfile_0287', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000289_outfile_0289', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000151_outfile_0151', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000286_outfile_0286', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000137_outfile_0137', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000128_outfile_0128', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000141_outfile_0141', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000147_outfile_0147', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000155_outfile_0155', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000145_outfile_0145', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000131_outfile_0131', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000283_outfile_0283', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000148_outfile_0148', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000129_outfile_0129'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000164_outfile_0164'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000165'] = WorkflowTask(dag_id = 'mBgModel_00000165',
                 name = 'mBgModel_00000165',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBgModel_00000165', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mConcatFit_00000164_outfile_0164"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000164_outfile_0164'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000166'] = WorkflowTask(dag_id = 'mBackground_00000166',
                 name = 'mBackground_00000166',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000166', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000167'] = WorkflowTask(dag_id = 'mBackground_00000167',
                 name = 'mBackground_00000167',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000167', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000168'] = WorkflowTask(dag_id = 'mBackground_00000168',
                 name = 'mBackground_00000168',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000168', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000169'] = WorkflowTask(dag_id = 'mBackground_00000169',
                 name = 'mBackground_00000169',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000169', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000122_outfile_0122', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000170'] = WorkflowTask(dag_id = 'mBackground_00000170',
                 name = 'mBackground_00000170',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000170', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000171'] = WorkflowTask(dag_id = 'mBackground_00000171',
                 name = 'mBackground_00000171',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000171', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000172'] = WorkflowTask(dag_id = 'mBackground_00000172',
                 name = 'mBackground_00000172',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000172', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000173'] = WorkflowTask(dag_id = 'mBackground_00000173',
                 name = 'mBackground_00000173',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000173', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000126_outfile_0126', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000174'] = WorkflowTask(dag_id = 'mBackground_00000174',
                 name = 'mBackground_00000174',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000174', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000175'] = WorkflowTask(dag_id = 'mImgtbl_00000175',
                 name = 'mImgtbl_00000175',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mImgtbl_00000175', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mImgtbl_00000175_outfile_0175": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167", "60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166", "60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168", "60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284", "60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170", "60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171", "60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173", "60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172", "60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169", "60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167', '60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166', '60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168', '60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284', '60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170', '60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171', '60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173', '60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172', '60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169', '60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mImgtbl_00000175_outfile_0175'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000176'] = WorkflowTask(dag_id = 'mAdd_00000176',
                 name = 'mAdd_00000176',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mAdd_00000176', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167", "60_10000_0.6_300/dask-wf/data/mImgtbl_00000175_outfile_0175", "60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166", "60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168", "60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284", "60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170", "60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171", "60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173", "60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172", "60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169", "60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000167_outfile_0167', '60_10000_0.6_300/dask-wf/data/mImgtbl_00000175_outfile_0175', '60_10000_0.6_300/dask-wf/data/mBackground_00000166_outfile_0166', '60_10000_0.6_300/dask-wf/data/mBackground_00000168_outfile_0168', '60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284', '60_10000_0.6_300/dask-wf/data/mBackground_00000170_outfile_0170', '60_10000_0.6_300/dask-wf/data/mBackground_00000171_outfile_0171', '60_10000_0.6_300/dask-wf/data/mBackground_00000173_outfile_0173', '60_10000_0.6_300/dask-wf/data/mBackground_00000172_outfile_0172', '60_10000_0.6_300/dask-wf/data/mBackground_00000169_outfile_0169', '60_10000_0.6_300/dask-wf/data/mBackground_00000174_outfile_0174'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000177'] = WorkflowTask(dag_id = 'mViewer_00000177',
                 name = 'mViewer_00000177',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mViewer_00000177', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mViewer_00000177_outfile_0177": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mViewer_00000177_outfile_0177'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000178'] = WorkflowTask(dag_id = 'mViewer_00000178',
                 name = 'mViewer_00000178',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mViewer_00000178', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mViewer_00000178_outfile_0178": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176", "60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058", "60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237", "60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000176_outfile_0176', '60_10000_0.6_300/dask-wf/data/mAdd_00000058_outfile_0058', '60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237', '60_10000_0.6_300/dask-wf/data/mAdd_00000117_outfile_0117'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mViewer_00000178_outfile_0178'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000179'] = WorkflowTask(dag_id = 'mDiffFit_00000179',
                 name = 'mDiffFit_00000179',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000179', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000179_outfile_0179": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000179_outfile_0179'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000180'] = WorkflowTask(dag_id = 'mBackground_00000180',
                 name = 'mBackground_00000180',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000180', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000181'] = WorkflowTask(dag_id = 'mDiffFit_00000181',
                 name = 'mDiffFit_00000181',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000181', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000181_outfile_0181": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000181_outfile_0181'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000182'] = WorkflowTask(dag_id = 'mDiffFit_00000182',
                 name = 'mDiffFit_00000182',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000182', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000182_outfile_0182": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000182_outfile_0182'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000183'] = WorkflowTask(dag_id = 'mDiffFit_00000183',
                 name = 'mDiffFit_00000183',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000183', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000183_outfile_0183": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000183_outfile_0183'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000184'] = WorkflowTask(dag_id = 'mBackground_00000184',
                 name = 'mBackground_00000184',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000184', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000185'] = WorkflowTask(dag_id = 'mDiffFit_00000185',
                 name = 'mDiffFit_00000185',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000185', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000185_outfile_0185": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000185_outfile_0185'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000186'] = WorkflowTask(dag_id = 'mDiffFit_00000186',
                 name = 'mDiffFit_00000186',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000186', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000186_outfile_0186": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000186_outfile_0186'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000187'] = WorkflowTask(dag_id = 'mProject_00000187',
                 name = 'mProject_00000187',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000187', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0028"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0028'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000188'] = WorkflowTask(dag_id = 'mDiffFit_00000188',
                 name = 'mDiffFit_00000188',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000188', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000188_outfile_0188": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000188_outfile_0188'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000189'] = WorkflowTask(dag_id = 'mDiffFit_00000189',
                 name = 'mDiffFit_00000189',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000189', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000189_outfile_0189": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212", "60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212', '60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000189_outfile_0189'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000190'] = WorkflowTask(dag_id = 'mBackground_00000190',
                 name = 'mBackground_00000190',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000190', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000191'] = WorkflowTask(dag_id = 'mDiffFit_00000191',
                 name = 'mDiffFit_00000191',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000191', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000191_outfile_0191": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000191_outfile_0191'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000192'] = WorkflowTask(dag_id = 'mDiffFit_00000192',
                 name = 'mDiffFit_00000192',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000192', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000192_outfile_0192": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000192_outfile_0192'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000193'] = WorkflowTask(dag_id = 'mDiffFit_00000193',
                 name = 'mDiffFit_00000193',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000193', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000193_outfile_0193": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000193_outfile_0193'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000194'] = WorkflowTask(dag_id = 'mViewer_00000194',
                 name = 'mViewer_00000194',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mViewer_00000194', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mViewer_00000194_outfile_0194": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mViewer_00000194_outfile_0194'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000195'] = WorkflowTask(dag_id = 'mDiffFit_00000195',
                 name = 'mDiffFit_00000195',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000195', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000195_outfile_0195": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000195_outfile_0195'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000196'] = WorkflowTask(dag_id = 'mDiffFit_00000196',
                 name = 'mDiffFit_00000196',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000196', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000196_outfile_0196": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000196_outfile_0196'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000197'] = WorkflowTask(dag_id = 'mDiffFit_00000197',
                 name = 'mDiffFit_00000197',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000197', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000197_outfile_0197": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000197_outfile_0197'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000198'] = WorkflowTask(dag_id = 'mDiffFit_00000198',
                 name = 'mDiffFit_00000198',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000198', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000198_outfile_0198": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000198_outfile_0198'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000199'] = WorkflowTask(dag_id = 'mDiffFit_00000199',
                 name = 'mDiffFit_00000199',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000199', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000199_outfile_0199": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000199_outfile_0199'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000200'] = WorkflowTask(dag_id = 'mProject_00000200',
                 name = 'mProject_00000200',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000200', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0029"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0029'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000201'] = WorkflowTask(dag_id = 'mBackground_00000201',
                 name = 'mBackground_00000201',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000201', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000202'] = WorkflowTask(dag_id = 'mDiffFit_00000202',
                 name = 'mDiffFit_00000202',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000202', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000202_outfile_0202": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000202_outfile_0202'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000203'] = WorkflowTask(dag_id = 'mDiffFit_00000203',
                 name = 'mDiffFit_00000203',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000203', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000203_outfile_0203": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000203_outfile_0203'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000204'] = WorkflowTask(dag_id = 'mImgtbl_00000204',
                 name = 'mImgtbl_00000204',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mImgtbl_00000204', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mImgtbl_00000204_outfile_0204": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180", "60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190", "60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221", "60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205", "60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229", "60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234", "60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184", "60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201", "60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180', '60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190', '60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221', '60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205', '60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229', '60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234', '60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184', '60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201', '60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mImgtbl_00000204_outfile_0204'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000205'] = WorkflowTask(dag_id = 'mBackground_00000205',
                 name = 'mBackground_00000205',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000205', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000206'] = WorkflowTask(dag_id = 'mBgModel_00000206',
                 name = 'mBgModel_00000206',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBgModel_00000206', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mConcatFit_00000214_outfile_0214"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000214_outfile_0214'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000207'] = WorkflowTask(dag_id = 'mDiffFit_00000207',
                 name = 'mDiffFit_00000207',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000207', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000207_outfile_0207": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226", "60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226', '60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000207_outfile_0207'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000208'] = WorkflowTask(dag_id = 'mDiffFit_00000208',
                 name = 'mDiffFit_00000208',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000208', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000208_outfile_0208": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000208_outfile_0208'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000209'] = WorkflowTask(dag_id = 'mBackground_00000209',
                 name = 'mBackground_00000209',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000209', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000210'] = WorkflowTask(dag_id = 'mDiffFit_00000210',
                 name = 'mDiffFit_00000210',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000210', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000210_outfile_0210": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000210_outfile_0210'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000211'] = WorkflowTask(dag_id = 'mDiffFit_00000211',
                 name = 'mDiffFit_00000211',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000211', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000211_outfile_0211": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000211_outfile_0211'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000212'] = WorkflowTask(dag_id = 'mProject_00000212',
                 name = 'mProject_00000212',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000212', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0030"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0030'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000213'] = WorkflowTask(dag_id = 'mProject_00000213',
                 name = 'mProject_00000213',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000213', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0031"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0031'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000214'] = WorkflowTask(dag_id = 'mConcatFit_00000214',
                 name = 'mConcatFit_00000214',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mConcatFit_00000214', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mConcatFit_00000214_outfile_0214": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mDiffFit_00000236_outfile_0236", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000189_outfile_0189", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000216_outfile_0216", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000222_outfile_0222", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000196_outfile_0196", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000202_outfile_0202", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000193_outfile_0193", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000208_outfile_0208", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000197_outfile_0197", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000227_outfile_0227", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000219_outfile_0219", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000230_outfile_0230", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000182_outfile_0182", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000211_outfile_0211", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000217_outfile_0217", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000198_outfile_0198", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000183_outfile_0183", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000192_outfile_0192", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000220_outfile_0220", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000181_outfile_0181", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000191_outfile_0191", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000215_outfile_0215", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000186_outfile_0186", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000210_outfile_0210", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000195_outfile_0195", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000235_outfile_0235", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000203_outfile_0203", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000188_outfile_0188", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000185_outfile_0185", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000218_outfile_0218", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000228_outfile_0228", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000232_outfile_0232", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000233_outfile_0233", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000207_outfile_0207", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000199_outfile_0199", "60_10000_0.6_300/dask-wf/data/mDiffFit_00000179_outfile_0179"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000236_outfile_0236', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000189_outfile_0189', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000216_outfile_0216', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000222_outfile_0222', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000196_outfile_0196', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000202_outfile_0202', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000193_outfile_0193', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000208_outfile_0208', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000197_outfile_0197', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000227_outfile_0227', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000219_outfile_0219', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000230_outfile_0230', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000182_outfile_0182', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000211_outfile_0211', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000217_outfile_0217', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000198_outfile_0198', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000183_outfile_0183', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000192_outfile_0192', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000220_outfile_0220', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000181_outfile_0181', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000191_outfile_0191', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000215_outfile_0215', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000186_outfile_0186', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000210_outfile_0210', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000195_outfile_0195', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000235_outfile_0235', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000203_outfile_0203', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000188_outfile_0188', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000185_outfile_0185', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000218_outfile_0218', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000228_outfile_0228', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000232_outfile_0232', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000233_outfile_0233', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000207_outfile_0207', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000199_outfile_0199', '60_10000_0.6_300/dask-wf/data/mDiffFit_00000179_outfile_0179'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mConcatFit_00000214_outfile_0214'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000215'] = WorkflowTask(dag_id = 'mDiffFit_00000215',
                 name = 'mDiffFit_00000215',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000215', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000215_outfile_0215": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000215_outfile_0215'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000216'] = WorkflowTask(dag_id = 'mDiffFit_00000216',
                 name = 'mDiffFit_00000216',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000216', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000216_outfile_0216": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000216_outfile_0216'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000217'] = WorkflowTask(dag_id = 'mDiffFit_00000217',
                 name = 'mDiffFit_00000217',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000217', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000217_outfile_0217": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000217_outfile_0217'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000218'] = WorkflowTask(dag_id = 'mDiffFit_00000218',
                 name = 'mDiffFit_00000218',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000218', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000218_outfile_0218": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000218_outfile_0218'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000219'] = WorkflowTask(dag_id = 'mDiffFit_00000219',
                 name = 'mDiffFit_00000219',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000219', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000219_outfile_0219": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000219_outfile_0219'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000220'] = WorkflowTask(dag_id = 'mDiffFit_00000220',
                 name = 'mDiffFit_00000220',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000220', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000220_outfile_0220": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000220_outfile_0220'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000221'] = WorkflowTask(dag_id = 'mBackground_00000221',
                 name = 'mBackground_00000221',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000221', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000222'] = WorkflowTask(dag_id = 'mDiffFit_00000222',
                 name = 'mDiffFit_00000222',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000222', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000222_outfile_0222": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000222_outfile_0222'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000223'] = WorkflowTask(dag_id = 'mProject_00000223',
                 name = 'mProject_00000223',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000223', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0032"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0032'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000224'] = WorkflowTask(dag_id = 'mProject_00000224',
                 name = 'mProject_00000224',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000224', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0033"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0033'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000225'] = WorkflowTask(dag_id = 'mProject_00000225',
                 name = 'mProject_00000225',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000225', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0034"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0034'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000226'] = WorkflowTask(dag_id = 'mProject_00000226',
                 name = 'mProject_00000226',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000226', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0035"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0035'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000227'] = WorkflowTask(dag_id = 'mDiffFit_00000227',
                 name = 'mDiffFit_00000227',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000227', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000227_outfile_0227": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000227_outfile_0227'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000228'] = WorkflowTask(dag_id = 'mDiffFit_00000228',
                 name = 'mDiffFit_00000228',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000228', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000228_outfile_0228": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000228_outfile_0228'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000229'] = WorkflowTask(dag_id = 'mBackground_00000229',
                 name = 'mBackground_00000229',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000229', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000230'] = WorkflowTask(dag_id = 'mDiffFit_00000230',
                 name = 'mDiffFit_00000230',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000230', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000230_outfile_0230": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225", "60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000225_outfile_0225', '60_10000_0.6_300/dask-wf/data/mProject_00000226_outfile_0226'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000230_outfile_0230'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000231'] = WorkflowTask(dag_id = 'mProject_00000231',
                 name = 'mProject_00000231',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000231', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0036"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0036'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000231_outfile_0231'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000232'] = WorkflowTask(dag_id = 'mDiffFit_00000232',
                 name = 'mDiffFit_00000232',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000232', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000232_outfile_0232": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213", "60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000213_outfile_0213', '60_10000_0.6_300/dask-wf/data/mProject_00000223_outfile_0223'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000232_outfile_0232'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000233'] = WorkflowTask(dag_id = 'mDiffFit_00000233',
                 name = 'mDiffFit_00000233',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000233', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000233_outfile_0233": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000212_outfile_0212'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000233_outfile_0233'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000234'] = WorkflowTask(dag_id = 'mBackground_00000234',
                 name = 'mBackground_00000234',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000234', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mBgModel_00000206_outfile_0206'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000235'] = WorkflowTask(dag_id = 'mDiffFit_00000235',
                 name = 'mDiffFit_00000235',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000235', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000235_outfile_0235": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200", "60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000200_outfile_0200', '60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000235_outfile_0235'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000236'] = WorkflowTask(dag_id = 'mDiffFit_00000236',
                 name = 'mDiffFit_00000236',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000236', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000236_outfile_0236": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224", "60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000224_outfile_0224', '60_10000_0.6_300/dask-wf/data/mProject_00000187_outfile_0187'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000236_outfile_0236'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000237'] = WorkflowTask(dag_id = 'mAdd_00000237',
                 name = 'mAdd_00000237',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mAdd_00000237', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mImgtbl_00000204_outfile_0204", "60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180", "60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190", "60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221", "60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205", "60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229", "60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234", "60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184", "60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201", "60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mImgtbl_00000204_outfile_0204', '60_10000_0.6_300/dask-wf/data/mBackground_00000180_outfile_0180', '60_10000_0.6_300/dask-wf/data/mBackground_00000190_outfile_0190', '60_10000_0.6_300/dask-wf/data/mBackground_00000221_outfile_0221', '60_10000_0.6_300/dask-wf/data/mBackground_00000205_outfile_0205', '60_10000_0.6_300/dask-wf/data/mBackground_00000229_outfile_0229', '60_10000_0.6_300/dask-wf/data/mBackground_00000234_outfile_0234', '60_10000_0.6_300/dask-wf/data/mBackground_00000184_outfile_0184', '60_10000_0.6_300/dask-wf/data/mBackground_00000201_outfile_0201', '60_10000_0.6_300/dask-wf/data/mBackground_00000209_outfile_0209'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mAdd_00000237_outfile_0237'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000238'] = WorkflowTask(dag_id = 'mDiffFit_00000238',
                 name = 'mDiffFit_00000238',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000238', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000238_outfile_0238": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000238_outfile_0238'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000239'] = WorkflowTask(dag_id = 'mDiffFit_00000239',
                 name = 'mDiffFit_00000239',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000239', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000239_outfile_0239": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000239_outfile_0239'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000240'] = WorkflowTask(dag_id = 'mProject_00000240',
                 name = 'mProject_00000240',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000240', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0037"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0037'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000241'] = WorkflowTask(dag_id = 'mBackground_00000241',
                 name = 'mBackground_00000241',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000241', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000241_outfile_0241'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000242'] = WorkflowTask(dag_id = 'mDiffFit_00000242',
                 name = 'mDiffFit_00000242',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000242', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000242_outfile_0242": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000242_outfile_0242'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000243'] = WorkflowTask(dag_id = 'mDiffFit_00000243',
                 name = 'mDiffFit_00000243',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000243', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000243_outfile_0243": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066", "60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000066_outfile_0066', '60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000243_outfile_0243'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000244'] = WorkflowTask(dag_id = 'mDiffFit_00000244',
                 name = 'mDiffFit_00000244',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000244', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000244_outfile_0244": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000244_outfile_0244'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000245'] = WorkflowTask(dag_id = 'mDiffFit_00000245',
                 name = 'mDiffFit_00000245',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000245', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000245_outfile_0245": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000245_outfile_0245'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000246'] = WorkflowTask(dag_id = 'mDiffFit_00000246',
                 name = 'mDiffFit_00000246',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000246', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000246_outfile_0246": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000246_outfile_0246'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000247'] = WorkflowTask(dag_id = 'mDiffFit_00000247',
                 name = 'mDiffFit_00000247',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000247', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000247_outfile_0247": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000247_outfile_0247'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000248'] = WorkflowTask(dag_id = 'mDiffFit_00000248',
                 name = 'mDiffFit_00000248',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000248', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000248_outfile_0248": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000248_outfile_0248'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000249'] = WorkflowTask(dag_id = 'mDiffFit_00000249',
                 name = 'mDiffFit_00000249',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000249', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000249_outfile_0249": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000249_outfile_0249'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000250'] = WorkflowTask(dag_id = 'mDiffFit_00000250',
                 name = 'mDiffFit_00000250',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000250', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000250_outfile_0250": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000250_outfile_0250'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000251'] = WorkflowTask(dag_id = 'mDiffFit_00000251',
                 name = 'mDiffFit_00000251',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000251', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000251_outfile_0251": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000251_outfile_0251'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000252'] = WorkflowTask(dag_id = 'mDiffFit_00000252',
                 name = 'mDiffFit_00000252',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000252', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000252_outfile_0252": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000003_outfile_0003', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000252_outfile_0252'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000253'] = WorkflowTask(dag_id = 'mBackground_00000253',
                 name = 'mBackground_00000253',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000253', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000253_outfile_0253'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000254'] = WorkflowTask(dag_id = 'mDiffFit_00000254',
                 name = 'mDiffFit_00000254',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000254', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000254_outfile_0254": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000254_outfile_0254'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000255'] = WorkflowTask(dag_id = 'mProject_00000255',
                 name = 'mProject_00000255',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000255', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0038"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0038'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000256'] = WorkflowTask(dag_id = 'mDiffFit_00000256',
                 name = 'mDiffFit_00000256',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000256', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000256_outfile_0256": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000256_outfile_0256'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000257'] = WorkflowTask(dag_id = 'mBackground_00000257',
                 name = 'mBackground_00000257',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000257', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000257_outfile_0257'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000258'] = WorkflowTask(dag_id = 'mDiffFit_00000258',
                 name = 'mDiffFit_00000258',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000258', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000258_outfile_0258": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000258_outfile_0258'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000259'] = WorkflowTask(dag_id = 'mDiffFit_00000259',
                 name = 'mDiffFit_00000259',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000259', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000259_outfile_0259": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000259_outfile_0259'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000260'] = WorkflowTask(dag_id = 'mDiffFit_00000260',
                 name = 'mDiffFit_00000260',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000260', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000260_outfile_0260": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000260_outfile_0260'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000261'] = WorkflowTask(dag_id = 'mDiffFit_00000261',
                 name = 'mDiffFit_00000261',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000261', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000261_outfile_0261": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000261_outfile_0261'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000262'] = WorkflowTask(dag_id = 'mDiffFit_00000262',
                 name = 'mDiffFit_00000262',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000262', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000262_outfile_0262": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000262_outfile_0262'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000263'] = WorkflowTask(dag_id = 'mDiffFit_00000263',
                 name = 'mDiffFit_00000263',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000263', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000263_outfile_0263": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006", "60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006', '60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000263_outfile_0263'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000264'] = WorkflowTask(dag_id = 'mProject_00000264',
                 name = 'mProject_00000264',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000264', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0039"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0039'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000264_outfile_0264'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000265'] = WorkflowTask(dag_id = 'mDiffFit_00000265',
                 name = 'mDiffFit_00000265',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000265', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000265_outfile_0265": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000062_outfile_0062', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000265_outfile_0265'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000266'] = WorkflowTask(dag_id = 'mDiffFit_00000266',
                 name = 'mDiffFit_00000266',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000266', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000266_outfile_0266": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267", "60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267', '60_10000_0.6_300/dask-wf/data/mProject_00000065_outfile_0065'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000266_outfile_0266'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000267'] = WorkflowTask(dag_id = 'mProject_00000267',
                 name = 'mProject_00000267',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000267', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0040"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0040'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000268'] = WorkflowTask(dag_id = 'mBackground_00000268',
                 name = 'mBackground_00000268',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000268', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000106_outfile_0106', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000268_outfile_0268'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000269'] = WorkflowTask(dag_id = 'mDiffFit_00000269',
                 name = 'mDiffFit_00000269',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000269', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000269_outfile_0269": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000061_outfile_0061', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000269_outfile_0269'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000270'] = WorkflowTask(dag_id = 'mDiffFit_00000270',
                 name = 'mDiffFit_00000270',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000270', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000270_outfile_0270": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267", "60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267', '60_10000_0.6_300/dask-wf/data/mProject_00000064_outfile_0064'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000270_outfile_0270'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000271'] = WorkflowTask(dag_id = 'mDiffFit_00000271',
                 name = 'mDiffFit_00000271',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000271', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000271_outfile_0271": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267", "60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267', '60_10000_0.6_300/dask-wf/data/mProject_00000060_outfile_0060'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000271_outfile_0271'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000272'] = WorkflowTask(dag_id = 'mDiffFit_00000272',
                 name = 'mDiffFit_00000272',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000272', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000272_outfile_0272": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000067_outfile_0067', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000272_outfile_0272'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000273'] = WorkflowTask(dag_id = 'mDiffFit_00000273',
                 name = 'mDiffFit_00000273',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000273', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000273_outfile_0273": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240", "60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063", "60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000240_outfile_0240', '60_10000_0.6_300/dask-wf/data/mProject_00000063_outfile_0063', '60_10000_0.6_300/dask-wf/data/mProject_00000267_outfile_0267'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000273_outfile_0273'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000274'] = WorkflowTask(dag_id = 'mDiffFit_00000274',
                 name = 'mDiffFit_00000274',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000274', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000274_outfile_0274": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007", "60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000007_outfile_0007', '60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000255_outfile_0255'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000274_outfile_0274'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000275'] = WorkflowTask(dag_id = 'mBackground_00000275',
                 name = 'mBackground_00000275',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000275', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047", "60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mBgModel_00000047_outfile_0047', '60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000275_outfile_0275'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000276'] = WorkflowTask(dag_id = 'mDiffFit_00000276',
                 name = 'mDiffFit_00000276',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000276', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000276_outfile_0276": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000009_outfile_0009'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000276_outfile_0276'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000277'] = WorkflowTask(dag_id = 'mDiffFit_00000277',
                 name = 'mDiffFit_00000277',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000277', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000277_outfile_0277": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000277_outfile_0277'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000278'] = WorkflowTask(dag_id = 'mDiffFit_00000278',
                 name = 'mDiffFit_00000278',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000278', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000278_outfile_0278": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001", "60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000001_outfile_0001', '60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000278_outfile_0278'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000279'] = WorkflowTask(dag_id = 'mDiffFit_00000279',
                 name = 'mDiffFit_00000279',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000279', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000279_outfile_0279": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008", "60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000008_outfile_0008', '60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000279_outfile_0279'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000280'] = WorkflowTask(dag_id = 'mDiffFit_00000280',
                 name = 'mDiffFit_00000280',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000280', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000280_outfile_0280": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000005_outfile_0005'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000280_outfile_0280'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000281'] = WorkflowTask(dag_id = 'mDiffFit_00000281',
                 name = 'mDiffFit_00000281',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000281', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000281_outfile_0281": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282", "60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282', '60_10000_0.6_300/dask-wf/data/mProject_00000006_outfile_0006'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000281_outfile_0281'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000282'] = WorkflowTask(dag_id = 'mProject_00000282',
                 name = 'mProject_00000282',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000282', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0041"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0041'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000282_outfile_0282'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000283'] = WorkflowTask(dag_id = 'mDiffFit_00000283',
                 name = 'mDiffFit_00000283',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000283', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000283_outfile_0283": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000125_outfile_0125', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000283_outfile_0283'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000284'] = WorkflowTask(dag_id = 'mBackground_00000284',
                 name = 'mBackground_00000284',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mBackground_00000284', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291", "60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291', '60_10000_0.6_300/dask-wf/data/mBgModel_00000165_outfile_0165'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mBackground_00000284_outfile_0284'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000285'] = WorkflowTask(dag_id = 'mDiffFit_00000285',
                 name = 'mDiffFit_00000285',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000285', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000285_outfile_0285": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291", "60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291', '60_10000_0.6_300/dask-wf/data/mProject_00000127_outfile_0127'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000285_outfile_0285'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000286'] = WorkflowTask(dag_id = 'mDiffFit_00000286',
                 name = 'mDiffFit_00000286',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000286', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000286_outfile_0286": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000121_outfile_0121', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000286_outfile_0286'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000287'] = WorkflowTask(dag_id = 'mDiffFit_00000287',
                 name = 'mDiffFit_00000287',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000287', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000287_outfile_0287": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291", "60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291', '60_10000_0.6_300/dask-wf/data/mProject_00000123_outfile_0123'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000287_outfile_0287'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000288'] = WorkflowTask(dag_id = 'mDiffFit_00000288',
                 name = 'mDiffFit_00000288',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000288', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000288_outfile_0288": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000120_outfile_0120', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000288_outfile_0288'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000289'] = WorkflowTask(dag_id = 'mDiffFit_00000289',
                 name = 'mDiffFit_00000289',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000289', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000289_outfile_0289": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000124_outfile_0124', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000289_outfile_0289'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000290'] = WorkflowTask(dag_id = 'mDiffFit_00000290',
                 name = 'mDiffFit_00000290',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mDiffFit_00000290', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mDiffFit_00000290_outfile_0290": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119", "60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000119_outfile_0119', '60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mDiffFit_00000290_outfile_0290'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000291'] = WorkflowTask(dag_id = 'mProject_00000291',
                 name = 'mProject_00000291',
                 command_arguments = ['60_10000_0.6_300/dask-wf/bin/wfbench', '--name mProject_00000291', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291": 30030030}\'', '--input-files \'["60_10000_0.6_300/dask-wf/data/workflow_infile_0042"]\''],
                 inputs = ['60_10000_0.6_300/dask-wf/data/workflow_infile_0042'],
                 outputs = ['60_10000_0.6_300/dask-wf/data/mProject_00000291_outfile_0291'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    fut_dv_0 = client.submit(execute_task, TASKS['mProject_00000001'], [])
    fut_dv_1 = client.submit(execute_task, TASKS['mProject_00000002'], [])
    fut_dv_2 = client.submit(execute_task, TASKS['mDiffFit_00000010'], [fut_dv_0,fut_dv_1])
    fut_dv_3 = client.submit(execute_task, TASKS['mProject_00000003'], [])
    fut_dv_4 = client.submit(execute_task, TASKS['mDiffFit_00000011'], [fut_dv_0,fut_dv_3])
    fut_dv_5 = client.submit(execute_task, TASKS['mProject_00000004'], [])
    fut_dv_6 = client.submit(execute_task, TASKS['mDiffFit_00000012'], [fut_dv_0,fut_dv_5])
    fut_dv_7 = client.submit(execute_task, TASKS['mDiffFit_00000019'], [fut_dv_1,fut_dv_5])
    fut_dv_8 = client.submit(execute_task, TASKS['mDiffFit_00000025'], [fut_dv_3,fut_dv_5])
    fut_dv_9 = client.submit(execute_task, TASKS['mProject_00000005'], [])
    fut_dv_10 = client.submit(execute_task, TASKS['mDiffFit_00000013'], [fut_dv_0,fut_dv_9])
    fut_dv_11 = client.submit(execute_task, TASKS['mDiffFit_00000020'], [fut_dv_1,fut_dv_9])
    fut_dv_12 = client.submit(execute_task, TASKS['mDiffFit_00000026'], [fut_dv_3,fut_dv_9])
    fut_dv_13 = client.submit(execute_task, TASKS['mDiffFit_00000031'], [fut_dv_5,fut_dv_9])
    fut_dv_14 = client.submit(execute_task, TASKS['mProject_00000006'], [])
    fut_dv_15 = client.submit(execute_task, TASKS['mDiffFit_00000014'], [fut_dv_0,fut_dv_14])
    fut_dv_16 = client.submit(execute_task, TASKS['mDiffFit_00000021'], [fut_dv_1,fut_dv_14])
    fut_dv_17 = client.submit(execute_task, TASKS['mDiffFit_00000027'], [fut_dv_3,fut_dv_14])
    fut_dv_18 = client.submit(execute_task, TASKS['mDiffFit_00000032'], [fut_dv_5,fut_dv_14])
    fut_dv_19 = client.submit(execute_task, TASKS['mDiffFit_00000036'], [fut_dv_9,fut_dv_14])
    fut_dv_20 = client.submit(execute_task, TASKS['mProject_00000007'], [])
    fut_dv_21 = client.submit(execute_task, TASKS['mDiffFit_00000015'], [fut_dv_0,fut_dv_20])
    fut_dv_22 = client.submit(execute_task, TASKS['mDiffFit_00000028'], [fut_dv_3,fut_dv_20])
    fut_dv_23 = client.submit(execute_task, TASKS['mDiffFit_00000033'], [fut_dv_5,fut_dv_20])
    fut_dv_24 = client.submit(execute_task, TASKS['mDiffFit_00000037'], [fut_dv_9,fut_dv_20])
    fut_dv_25 = client.submit(execute_task, TASKS['mDiffFit_00000040'], [fut_dv_14,fut_dv_20])
    fut_dv_26 = client.submit(execute_task, TASKS['mProject_00000008'], [])
    fut_dv_27 = client.submit(execute_task, TASKS['mDiffFit_00000016'], [fut_dv_0,fut_dv_26])
    fut_dv_28 = client.submit(execute_task, TASKS['mDiffFit_00000023'], [fut_dv_1,fut_dv_26])
    fut_dv_29 = client.submit(execute_task, TASKS['mDiffFit_00000029'], [fut_dv_3,fut_dv_26])
    fut_dv_30 = client.submit(execute_task, TASKS['mDiffFit_00000034'], [fut_dv_5,fut_dv_26])
    fut_dv_31 = client.submit(execute_task, TASKS['mDiffFit_00000038'], [fut_dv_9,fut_dv_26])
    fut_dv_32 = client.submit(execute_task, TASKS['mDiffFit_00000041'], [fut_dv_14,fut_dv_26])
    fut_dv_33 = client.submit(execute_task, TASKS['mDiffFit_00000043'], [fut_dv_20,fut_dv_26])
    fut_dv_34 = client.submit(execute_task, TASKS['mProject_00000009'], [])
    fut_dv_35 = client.submit(execute_task, TASKS['mDiffFit_00000017'], [fut_dv_0,fut_dv_34])
    fut_dv_36 = client.submit(execute_task, TASKS['mDiffFit_00000024'], [fut_dv_1,fut_dv_34])
    fut_dv_37 = client.submit(execute_task, TASKS['mDiffFit_00000030'], [fut_dv_3,fut_dv_34])
    fut_dv_38 = client.submit(execute_task, TASKS['mDiffFit_00000035'], [fut_dv_5,fut_dv_34])
    fut_dv_39 = client.submit(execute_task, TASKS['mDiffFit_00000039'], [fut_dv_9,fut_dv_34])
    fut_dv_40 = client.submit(execute_task, TASKS['mDiffFit_00000042'], [fut_dv_14,fut_dv_34])
    fut_dv_41 = client.submit(execute_task, TASKS['mDiffFit_00000044'], [fut_dv_20,fut_dv_34])
    fut_dv_42 = client.submit(execute_task, TASKS['mDiffFit_00000045'], [fut_dv_26,fut_dv_34])
    fut_dv_43 = client.submit(execute_task, TASKS['mProject_00000060'], [])
    fut_dv_44 = client.submit(execute_task, TASKS['mProject_00000061'], [])
    fut_dv_45 = client.submit(execute_task, TASKS['mDiffFit_00000069'], [fut_dv_43,fut_dv_44])
    fut_dv_46 = client.submit(execute_task, TASKS['mProject_00000062'], [])
    fut_dv_47 = client.submit(execute_task, TASKS['mDiffFit_00000070'], [fut_dv_43,fut_dv_46])
    fut_dv_48 = client.submit(execute_task, TASKS['mDiffFit_00000077'], [fut_dv_44,fut_dv_46])
    fut_dv_49 = client.submit(execute_task, TASKS['mProject_00000063'], [])
    fut_dv_50 = client.submit(execute_task, TASKS['mDiffFit_00000071'], [fut_dv_43,fut_dv_49])
    fut_dv_51 = client.submit(execute_task, TASKS['mDiffFit_00000078'], [fut_dv_44,fut_dv_49])
    fut_dv_52 = client.submit(execute_task, TASKS['mDiffFit_00000084'], [fut_dv_46,fut_dv_49])
    fut_dv_53 = client.submit(execute_task, TASKS['mProject_00000064'], [])
    fut_dv_54 = client.submit(execute_task, TASKS['mDiffFit_00000072'], [fut_dv_43,fut_dv_53])
    fut_dv_55 = client.submit(execute_task, TASKS['mDiffFit_00000079'], [fut_dv_44,fut_dv_53])
    fut_dv_56 = client.submit(execute_task, TASKS['mDiffFit_00000085'], [fut_dv_46,fut_dv_53])
    fut_dv_57 = client.submit(execute_task, TASKS['mDiffFit_00000090'], [fut_dv_49,fut_dv_53])
    fut_dv_58 = client.submit(execute_task, TASKS['mProject_00000065'], [])
    fut_dv_59 = client.submit(execute_task, TASKS['mDiffFit_00000073'], [fut_dv_43,fut_dv_58])
    fut_dv_60 = client.submit(execute_task, TASKS['mDiffFit_00000080'], [fut_dv_44,fut_dv_58])
    fut_dv_61 = client.submit(execute_task, TASKS['mDiffFit_00000086'], [fut_dv_46,fut_dv_58])
    fut_dv_62 = client.submit(execute_task, TASKS['mDiffFit_00000091'], [fut_dv_49,fut_dv_58])
    fut_dv_63 = client.submit(execute_task, TASKS['mDiffFit_00000095'], [fut_dv_53,fut_dv_58])
    fut_dv_64 = client.submit(execute_task, TASKS['mProject_00000066'], [])
    fut_dv_65 = client.submit(execute_task, TASKS['mDiffFit_00000074'], [fut_dv_43,fut_dv_64])
    fut_dv_66 = client.submit(execute_task, TASKS['mDiffFit_00000081'], [fut_dv_44,fut_dv_64])
    fut_dv_67 = client.submit(execute_task, TASKS['mDiffFit_00000087'], [fut_dv_46,fut_dv_64])
    fut_dv_68 = client.submit(execute_task, TASKS['mDiffFit_00000092'], [fut_dv_49,fut_dv_64])
    fut_dv_69 = client.submit(execute_task, TASKS['mDiffFit_00000096'], [fut_dv_53,fut_dv_64])
    fut_dv_70 = client.submit(execute_task, TASKS['mDiffFit_00000099'], [fut_dv_58,fut_dv_64])
    fut_dv_71 = client.submit(execute_task, TASKS['mProject_00000067'], [])
    fut_dv_72 = client.submit(execute_task, TASKS['mDiffFit_00000075'], [fut_dv_43,fut_dv_71])
    fut_dv_73 = client.submit(execute_task, TASKS['mDiffFit_00000082'], [fut_dv_44,fut_dv_71])
    fut_dv_74 = client.submit(execute_task, TASKS['mDiffFit_00000088'], [fut_dv_46,fut_dv_71])
    fut_dv_75 = client.submit(execute_task, TASKS['mDiffFit_00000093'], [fut_dv_49,fut_dv_71])
    fut_dv_76 = client.submit(execute_task, TASKS['mDiffFit_00000097'], [fut_dv_53,fut_dv_71])
    fut_dv_77 = client.submit(execute_task, TASKS['mDiffFit_00000100'], [fut_dv_58,fut_dv_71])
    fut_dv_78 = client.submit(execute_task, TASKS['mDiffFit_00000102'], [fut_dv_64,fut_dv_71])
    fut_dv_79 = client.submit(execute_task, TASKS['mProject_00000068'], [])
    fut_dv_80 = client.submit(execute_task, TASKS['mDiffFit_00000076'], [fut_dv_43,fut_dv_79])
    fut_dv_81 = client.submit(execute_task, TASKS['mDiffFit_00000083'], [fut_dv_44,fut_dv_79])
    fut_dv_82 = client.submit(execute_task, TASKS['mDiffFit_00000089'], [fut_dv_46,fut_dv_79])
    fut_dv_83 = client.submit(execute_task, TASKS['mDiffFit_00000098'], [fut_dv_53,fut_dv_79])
    fut_dv_84 = client.submit(execute_task, TASKS['mDiffFit_00000101'], [fut_dv_58,fut_dv_79])
    fut_dv_85 = client.submit(execute_task, TASKS['mDiffFit_00000104'], [fut_dv_71,fut_dv_79])
    fut_dv_86 = client.submit(execute_task, TASKS['mProject_00000119'], [])
    fut_dv_87 = client.submit(execute_task, TASKS['mProject_00000120'], [])
    fut_dv_88 = client.submit(execute_task, TASKS['mDiffFit_00000128'], [fut_dv_86,fut_dv_87])
    fut_dv_89 = client.submit(execute_task, TASKS['mProject_00000121'], [])
    fut_dv_90 = client.submit(execute_task, TASKS['mDiffFit_00000129'], [fut_dv_86,fut_dv_89])
    fut_dv_91 = client.submit(execute_task, TASKS['mDiffFit_00000136'], [fut_dv_87,fut_dv_89])
    fut_dv_92 = client.submit(execute_task, TASKS['mProject_00000122'], [])
    fut_dv_93 = client.submit(execute_task, TASKS['mDiffFit_00000130'], [fut_dv_86,fut_dv_92])
    fut_dv_94 = client.submit(execute_task, TASKS['mDiffFit_00000137'], [fut_dv_87,fut_dv_92])
    fut_dv_95 = client.submit(execute_task, TASKS['mDiffFit_00000143'], [fut_dv_89,fut_dv_92])
    fut_dv_96 = client.submit(execute_task, TASKS['mProject_00000123'], [])
    fut_dv_97 = client.submit(execute_task, TASKS['mDiffFit_00000131'], [fut_dv_86,fut_dv_96])
    fut_dv_98 = client.submit(execute_task, TASKS['mDiffFit_00000138'], [fut_dv_87,fut_dv_96])
    fut_dv_99 = client.submit(execute_task, TASKS['mDiffFit_00000144'], [fut_dv_89,fut_dv_96])
    fut_dv_100 = client.submit(execute_task, TASKS['mDiffFit_00000149'], [fut_dv_92,fut_dv_96])
    fut_dv_101 = client.submit(execute_task, TASKS['mProject_00000124'], [])
    fut_dv_102 = client.submit(execute_task, TASKS['mDiffFit_00000132'], [fut_dv_86,fut_dv_101])
    fut_dv_103 = client.submit(execute_task, TASKS['mDiffFit_00000139'], [fut_dv_87,fut_dv_101])
    fut_dv_104 = client.submit(execute_task, TASKS['mDiffFit_00000145'], [fut_dv_89,fut_dv_101])
    fut_dv_105 = client.submit(execute_task, TASKS['mDiffFit_00000150'], [fut_dv_92,fut_dv_101])
    fut_dv_106 = client.submit(execute_task, TASKS['mDiffFit_00000154'], [fut_dv_96,fut_dv_101])
    fut_dv_107 = client.submit(execute_task, TASKS['mProject_00000125'], [])
    fut_dv_108 = client.submit(execute_task, TASKS['mDiffFit_00000133'], [fut_dv_86,fut_dv_107])
    fut_dv_109 = client.submit(execute_task, TASKS['mDiffFit_00000140'], [fut_dv_87,fut_dv_107])
    fut_dv_110 = client.submit(execute_task, TASKS['mDiffFit_00000146'], [fut_dv_89,fut_dv_107])
    fut_dv_111 = client.submit(execute_task, TASKS['mDiffFit_00000151'], [fut_dv_92,fut_dv_107])
    fut_dv_112 = client.submit(execute_task, TASKS['mDiffFit_00000155'], [fut_dv_96,fut_dv_107])
    fut_dv_113 = client.submit(execute_task, TASKS['mDiffFit_00000158'], [fut_dv_101,fut_dv_107])
    fut_dv_114 = client.submit(execute_task, TASKS['mProject_00000126'], [])
    fut_dv_115 = client.submit(execute_task, TASKS['mDiffFit_00000134'], [fut_dv_86,fut_dv_114])
    fut_dv_116 = client.submit(execute_task, TASKS['mDiffFit_00000141'], [fut_dv_87,fut_dv_114])
    fut_dv_117 = client.submit(execute_task, TASKS['mDiffFit_00000147'], [fut_dv_89,fut_dv_114])
    fut_dv_118 = client.submit(execute_task, TASKS['mDiffFit_00000156'], [fut_dv_96,fut_dv_114])
    fut_dv_119 = client.submit(execute_task, TASKS['mDiffFit_00000159'], [fut_dv_101,fut_dv_114])
    fut_dv_120 = client.submit(execute_task, TASKS['mDiffFit_00000161'], [fut_dv_107,fut_dv_114])
    fut_dv_121 = client.submit(execute_task, TASKS['mProject_00000127'], [])
    fut_dv_122 = client.submit(execute_task, TASKS['mDiffFit_00000135'], [fut_dv_86,fut_dv_121])
    fut_dv_123 = client.submit(execute_task, TASKS['mDiffFit_00000142'], [fut_dv_87,fut_dv_121])
    fut_dv_124 = client.submit(execute_task, TASKS['mDiffFit_00000148'], [fut_dv_89,fut_dv_121])
    fut_dv_125 = client.submit(execute_task, TASKS['mDiffFit_00000153'], [fut_dv_92,fut_dv_121])
    fut_dv_126 = client.submit(execute_task, TASKS['mDiffFit_00000157'], [fut_dv_96,fut_dv_121])
    fut_dv_127 = client.submit(execute_task, TASKS['mDiffFit_00000160'], [fut_dv_101,fut_dv_121])
    fut_dv_128 = client.submit(execute_task, TASKS['mDiffFit_00000162'], [fut_dv_107,fut_dv_121])
    fut_dv_129 = client.submit(execute_task, TASKS['mDiffFit_00000163'], [fut_dv_114,fut_dv_121])
    fut_dv_130 = client.submit(execute_task, TASKS['mProject_00000187'], [])
    fut_dv_131 = client.submit(execute_task, TASKS['mProject_00000200'], [])
    fut_dv_132 = client.submit(execute_task, TASKS['mDiffFit_00000235'], [fut_dv_130,fut_dv_131])
    fut_dv_133 = client.submit(execute_task, TASKS['mProject_00000212'], [])
    fut_dv_134 = client.submit(execute_task, TASKS['mDiffFit_00000179'], [fut_dv_131,fut_dv_133])
    fut_dv_135 = client.submit(execute_task, TASKS['mDiffFit_00000189'], [fut_dv_130,fut_dv_133])
    fut_dv_136 = client.submit(execute_task, TASKS['mProject_00000213'], [])
    fut_dv_137 = client.submit(execute_task, TASKS['mDiffFit_00000193'], [fut_dv_133,fut_dv_136])
    fut_dv_138 = client.submit(execute_task, TASKS['mDiffFit_00000197'], [fut_dv_131,fut_dv_136])
    fut_dv_139 = client.submit(execute_task, TASKS['mDiffFit_00000203'], [fut_dv_130,fut_dv_136])
    fut_dv_140 = client.submit(execute_task, TASKS['mProject_00000223'], [])
    fut_dv_141 = client.submit(execute_task, TASKS['mDiffFit_00000185'], [fut_dv_130,fut_dv_140])
    fut_dv_142 = client.submit(execute_task, TASKS['mDiffFit_00000195'], [fut_dv_133,fut_dv_140])
    fut_dv_143 = client.submit(execute_task, TASKS['mDiffFit_00000202'], [fut_dv_131,fut_dv_140])
    fut_dv_144 = client.submit(execute_task, TASKS['mDiffFit_00000232'], [fut_dv_136,fut_dv_140])
    fut_dv_145 = client.submit(execute_task, TASKS['mProject_00000224'], [])
    fut_dv_146 = client.submit(execute_task, TASKS['mDiffFit_00000188'], [fut_dv_136,fut_dv_145])
    fut_dv_147 = client.submit(execute_task, TASKS['mDiffFit_00000210'], [fut_dv_131,fut_dv_145])
    fut_dv_148 = client.submit(execute_task, TASKS['mDiffFit_00000218'], [fut_dv_140,fut_dv_145])
    fut_dv_149 = client.submit(execute_task, TASKS['mDiffFit_00000233'], [fut_dv_133,fut_dv_145])
    fut_dv_150 = client.submit(execute_task, TASKS['mDiffFit_00000236'], [fut_dv_130,fut_dv_145])
    fut_dv_151 = client.submit(execute_task, TASKS['mProject_00000225'], [])
    fut_dv_152 = client.submit(execute_task, TASKS['mDiffFit_00000181'], [fut_dv_140,fut_dv_151])
    fut_dv_153 = client.submit(execute_task, TASKS['mDiffFit_00000182'], [fut_dv_131,fut_dv_151])
    fut_dv_154 = client.submit(execute_task, TASKS['mDiffFit_00000198'], [fut_dv_133,fut_dv_151])
    fut_dv_155 = client.submit(execute_task, TASKS['mDiffFit_00000208'], [fut_dv_130,fut_dv_151])
    fut_dv_156 = client.submit(execute_task, TASKS['mDiffFit_00000215'], [fut_dv_145,fut_dv_151])
    fut_dv_157 = client.submit(execute_task, TASKS['mDiffFit_00000222'], [fut_dv_136,fut_dv_151])
    fut_dv_158 = client.submit(execute_task, TASKS['mProject_00000226'], [])
    fut_dv_159 = client.submit(execute_task, TASKS['mDiffFit_00000186'], [fut_dv_133,fut_dv_158])
    fut_dv_160 = client.submit(execute_task, TASKS['mDiffFit_00000191'], [fut_dv_140,fut_dv_158])
    fut_dv_161 = client.submit(execute_task, TASKS['mDiffFit_00000196'], [fut_dv_136,fut_dv_158])
    fut_dv_162 = client.submit(execute_task, TASKS['mDiffFit_00000207'], [fut_dv_130,fut_dv_158])
    fut_dv_163 = client.submit(execute_task, TASKS['mDiffFit_00000219'], [fut_dv_131,fut_dv_158])
    fut_dv_164 = client.submit(execute_task, TASKS['mDiffFit_00000230'], [fut_dv_151,fut_dv_158])
    fut_dv_165 = client.submit(execute_task, TASKS['mDiffFit_00000228'], [fut_dv_145,fut_dv_158])
    fut_dv_166 = client.submit(execute_task, TASKS['mProject_00000231'], [])
    fut_dv_167 = client.submit(execute_task, TASKS['mDiffFit_00000183'], [fut_dv_140,fut_dv_166])
    fut_dv_168 = client.submit(execute_task, TASKS['mDiffFit_00000192'], [fut_dv_145,fut_dv_166])
    fut_dv_169 = client.submit(execute_task, TASKS['mDiffFit_00000199'], [fut_dv_158,fut_dv_166])
    fut_dv_170 = client.submit(execute_task, TASKS['mDiffFit_00000211'], [fut_dv_130,fut_dv_166])
    fut_dv_171 = client.submit(execute_task, TASKS['mDiffFit_00000216'], [fut_dv_133,fut_dv_166])
    fut_dv_172 = client.submit(execute_task, TASKS['mDiffFit_00000217'], [fut_dv_136,fut_dv_166])
    fut_dv_173 = client.submit(execute_task, TASKS['mDiffFit_00000220'], [fut_dv_131,fut_dv_166])
    fut_dv_174 = client.submit(execute_task, TASKS['mDiffFit_00000227'], [fut_dv_151,fut_dv_166])
    fut_dv_175 = client.submit(execute_task, TASKS['mConcatFit_00000214'], [fut_dv_134,fut_dv_152,fut_dv_153,fut_dv_167,fut_dv_141,fut_dv_159,fut_dv_146,fut_dv_135,fut_dv_160,fut_dv_168,fut_dv_137,fut_dv_142,fut_dv_161,fut_dv_138,fut_dv_154,fut_dv_169,fut_dv_143,fut_dv_139,fut_dv_162,fut_dv_155,fut_dv_147,fut_dv_170,fut_dv_156,fut_dv_171,fut_dv_172,fut_dv_148,fut_dv_163,fut_dv_173,fut_dv_157,fut_dv_174,fut_dv_165,fut_dv_164,fut_dv_144,fut_dv_149,fut_dv_132,fut_dv_150])
    fut_dv_176 = client.submit(execute_task, TASKS['mBgModel_00000206'], [fut_dv_175])
    fut_dv_177 = client.submit(execute_task, TASKS['mBackground_00000180'], [fut_dv_176,fut_dv_158])
    fut_dv_178 = client.submit(execute_task, TASKS['mBackground_00000184'], [fut_dv_176,fut_dv_140])
    fut_dv_179 = client.submit(execute_task, TASKS['mBackground_00000190'], [fut_dv_176,fut_dv_136])
    fut_dv_180 = client.submit(execute_task, TASKS['mBackground_00000201'], [fut_dv_131,fut_dv_176])
    fut_dv_181 = client.submit(execute_task, TASKS['mBackground_00000205'], [fut_dv_176,fut_dv_133])
    fut_dv_182 = client.submit(execute_task, TASKS['mBackground_00000221'], [fut_dv_176,fut_dv_166])
    fut_dv_183 = client.submit(execute_task, TASKS['mBackground_00000229'], [fut_dv_176,fut_dv_151])
    fut_dv_184 = client.submit(execute_task, TASKS['mBackground_00000209'], [fut_dv_130,fut_dv_176])
    fut_dv_185 = client.submit(execute_task, TASKS['mBackground_00000234'], [fut_dv_176,fut_dv_145])
    fut_dv_186 = client.submit(execute_task, TASKS['mImgtbl_00000204'], [fut_dv_177,fut_dv_178,fut_dv_179,fut_dv_180,fut_dv_181,fut_dv_184,fut_dv_182,fut_dv_183,fut_dv_185])
    fut_dv_187 = client.submit(execute_task, TASKS['mAdd_00000237'], [fut_dv_177,fut_dv_178,fut_dv_179,fut_dv_180,fut_dv_186,fut_dv_181,fut_dv_184,fut_dv_182,fut_dv_183,fut_dv_185])
    fut_dv_188 = client.submit(execute_task, TASKS['mViewer_00000194'], [fut_dv_187])
    fut_dv_189 = client.submit(execute_task, TASKS['mProject_00000240'], [])
    fut_dv_190 = client.submit(execute_task, TASKS['mDiffFit_00000238'], [fut_dv_46,fut_dv_189])
    fut_dv_191 = client.submit(execute_task, TASKS['mDiffFit_00000239'], [fut_dv_58,fut_dv_189])
    fut_dv_192 = client.submit(execute_task, TASKS['mDiffFit_00000245'], [fut_dv_43,fut_dv_189])
    fut_dv_193 = client.submit(execute_task, TASKS['mDiffFit_00000242'], [fut_dv_44,fut_dv_189])
    fut_dv_194 = client.submit(execute_task, TASKS['mDiffFit_00000094'], [fut_dv_49,fut_dv_79,fut_dv_189])
    fut_dv_195 = client.submit(execute_task, TASKS['mDiffFit_00000244'], [fut_dv_53,fut_dv_189])
    fut_dv_196 = client.submit(execute_task, TASKS['mDiffFit_00000243'], [fut_dv_64,fut_dv_189])
    fut_dv_197 = client.submit(execute_task, TASKS['mDiffFit_00000246'], [fut_dv_71,fut_dv_189])
    fut_dv_198 = client.submit(execute_task, TASKS['mProject_00000255'], [])
    fut_dv_199 = client.submit(execute_task, TASKS['mDiffFit_00000247'], [fut_dv_9,fut_dv_198])
    fut_dv_200 = client.submit(execute_task, TASKS['mDiffFit_00000248'], [fut_dv_0,fut_dv_198])
    fut_dv_201 = client.submit(execute_task, TASKS['mDiffFit_00000249'], [fut_dv_26,fut_dv_198])
    fut_dv_202 = client.submit(execute_task, TASKS['mDiffFit_00000250'], [fut_dv_5,fut_dv_198])
    fut_dv_203 = client.submit(execute_task, TASKS['mDiffFit_00000251'], [fut_dv_34,fut_dv_198])
    fut_dv_204 = client.submit(execute_task, TASKS['mDiffFit_00000252'], [fut_dv_3,fut_dv_198])
    fut_dv_205 = client.submit(execute_task, TASKS['mDiffFit_00000254'], [fut_dv_14,fut_dv_198])
    fut_dv_206 = client.submit(execute_task, TASKS['mDiffFit_00000022'], [fut_dv_1,fut_dv_20,fut_dv_198])
    fut_dv_207 = client.submit(execute_task, TASKS['mProject_00000264'], [])
    fut_dv_208 = client.submit(execute_task, TASKS['mDiffFit_00000256'], [fut_dv_20,fut_dv_198,fut_dv_207])
    fut_dv_209 = client.submit(execute_task, TASKS['mDiffFit_00000258'], [fut_dv_34,fut_dv_207])
    fut_dv_210 = client.submit(execute_task, TASKS['mDiffFit_00000259'], [fut_dv_5,fut_dv_207])
    fut_dv_211 = client.submit(execute_task, TASKS['mDiffFit_00000260'], [fut_dv_0,fut_dv_207])
    fut_dv_212 = client.submit(execute_task, TASKS['mDiffFit_00000261'], [fut_dv_26,fut_dv_207])
    fut_dv_213 = client.submit(execute_task, TASKS['mDiffFit_00000262'], [fut_dv_9,fut_dv_207])
    fut_dv_214 = client.submit(execute_task, TASKS['mDiffFit_00000263'], [fut_dv_14,fut_dv_207])
    fut_dv_215 = client.submit(execute_task, TASKS['mProject_00000267'], [])
    fut_dv_216 = client.submit(execute_task, TASKS['mDiffFit_00000265'], [fut_dv_46,fut_dv_215])
    fut_dv_217 = client.submit(execute_task, TASKS['mDiffFit_00000266'], [fut_dv_58,fut_dv_215])
    fut_dv_218 = client.submit(execute_task, TASKS['mDiffFit_00000271'], [fut_dv_43,fut_dv_215])
    fut_dv_219 = client.submit(execute_task, TASKS['mDiffFit_00000269'], [fut_dv_44,fut_dv_215])
    fut_dv_220 = client.submit(execute_task, TASKS['mDiffFit_00000273'], [fut_dv_49,fut_dv_189,fut_dv_215])
    fut_dv_221 = client.submit(execute_task, TASKS['mDiffFit_00000270'], [fut_dv_53,fut_dv_215])
    fut_dv_222 = client.submit(execute_task, TASKS['mDiffFit_00000103'], [fut_dv_64,fut_dv_79,fut_dv_215])
    fut_dv_223 = client.submit(execute_task, TASKS['mDiffFit_00000272'], [fut_dv_71,fut_dv_215])
    fut_dv_224 = client.submit(execute_task, TASKS['mConcatFit_00000105'], [fut_dv_45,fut_dv_47,fut_dv_50,fut_dv_54,fut_dv_59,fut_dv_65,fut_dv_72,fut_dv_80,fut_dv_48,fut_dv_51,fut_dv_55,fut_dv_60,fut_dv_66,fut_dv_73,fut_dv_81,fut_dv_52,fut_dv_56,fut_dv_61,fut_dv_67,fut_dv_74,fut_dv_82,fut_dv_57,fut_dv_62,fut_dv_68,fut_dv_75,fut_dv_194,fut_dv_63,fut_dv_69,fut_dv_76,fut_dv_83,fut_dv_70,fut_dv_77,fut_dv_84,fut_dv_78,fut_dv_222,fut_dv_85,fut_dv_190,fut_dv_191,fut_dv_193,fut_dv_196,fut_dv_195,fut_dv_192,fut_dv_197,fut_dv_216,fut_dv_217,fut_dv_219,fut_dv_221,fut_dv_218,fut_dv_223,fut_dv_220])
    fut_dv_225 = client.submit(execute_task, TASKS['mBgModel_00000106'], [fut_dv_224])
    fut_dv_226 = client.submit(execute_task, TASKS['mBackground_00000107'], [fut_dv_43,fut_dv_225])
    fut_dv_227 = client.submit(execute_task, TASKS['mBackground_00000108'], [fut_dv_44,fut_dv_225])
    fut_dv_228 = client.submit(execute_task, TASKS['mBackground_00000109'], [fut_dv_46,fut_dv_225])
    fut_dv_229 = client.submit(execute_task, TASKS['mBackground_00000110'], [fut_dv_49,fut_dv_225])
    fut_dv_230 = client.submit(execute_task, TASKS['mBackground_00000111'], [fut_dv_53,fut_dv_225])
    fut_dv_231 = client.submit(execute_task, TASKS['mBackground_00000112'], [fut_dv_58,fut_dv_225])
    fut_dv_232 = client.submit(execute_task, TASKS['mBackground_00000113'], [fut_dv_64,fut_dv_225])
    fut_dv_233 = client.submit(execute_task, TASKS['mBackground_00000114'], [fut_dv_71,fut_dv_225])
    fut_dv_234 = client.submit(execute_task, TASKS['mBackground_00000115'], [fut_dv_79,fut_dv_225])
    fut_dv_235 = client.submit(execute_task, TASKS['mBackground_00000241'], [fut_dv_225,fut_dv_189])
    fut_dv_236 = client.submit(execute_task, TASKS['mBackground_00000268'], [fut_dv_225,fut_dv_215])
    fut_dv_237 = client.submit(execute_task, TASKS['mImgtbl_00000116'], [fut_dv_226,fut_dv_227,fut_dv_228,fut_dv_229,fut_dv_230,fut_dv_231,fut_dv_232,fut_dv_233,fut_dv_234,fut_dv_235,fut_dv_236])
    fut_dv_238 = client.submit(execute_task, TASKS['mAdd_00000117'], [fut_dv_226,fut_dv_227,fut_dv_228,fut_dv_229,fut_dv_230,fut_dv_231,fut_dv_232,fut_dv_233,fut_dv_234,fut_dv_237,fut_dv_235,fut_dv_236])
    fut_dv_239 = client.submit(execute_task, TASKS['mViewer_00000118'], [fut_dv_238])
    fut_dv_240 = client.submit(execute_task, TASKS['mProject_00000282'], [])
    fut_dv_241 = client.submit(execute_task, TASKS['mDiffFit_00000274'], [fut_dv_20,fut_dv_198,fut_dv_240])
    fut_dv_242 = client.submit(execute_task, TASKS['mDiffFit_00000276'], [fut_dv_34,fut_dv_240])
    fut_dv_243 = client.submit(execute_task, TASKS['mDiffFit_00000277'], [fut_dv_5,fut_dv_240])
    fut_dv_244 = client.submit(execute_task, TASKS['mDiffFit_00000278'], [fut_dv_0,fut_dv_240])
    fut_dv_245 = client.submit(execute_task, TASKS['mDiffFit_00000279'], [fut_dv_26,fut_dv_240])
    fut_dv_246 = client.submit(execute_task, TASKS['mDiffFit_00000280'], [fut_dv_9,fut_dv_240])
    fut_dv_247 = client.submit(execute_task, TASKS['mDiffFit_00000281'], [fut_dv_14,fut_dv_240])
    fut_dv_248 = client.submit(execute_task, TASKS['mDiffFit_00000018'], [fut_dv_1,fut_dv_3,fut_dv_207,fut_dv_240])
    fut_dv_249 = client.submit(execute_task, TASKS['mConcatFit_00000046'], [fut_dv_2,fut_dv_4,fut_dv_6,fut_dv_10,fut_dv_15,fut_dv_21,fut_dv_27,fut_dv_35,fut_dv_248,fut_dv_7,fut_dv_11,fut_dv_16,fut_dv_206,fut_dv_28,fut_dv_36,fut_dv_8,fut_dv_12,fut_dv_17,fut_dv_22,fut_dv_29,fut_dv_37,fut_dv_13,fut_dv_18,fut_dv_23,fut_dv_30,fut_dv_38,fut_dv_19,fut_dv_24,fut_dv_31,fut_dv_39,fut_dv_25,fut_dv_32,fut_dv_40,fut_dv_33,fut_dv_41,fut_dv_42,fut_dv_199,fut_dv_200,fut_dv_201,fut_dv_202,fut_dv_203,fut_dv_204,fut_dv_205,fut_dv_208,fut_dv_209,fut_dv_210,fut_dv_211,fut_dv_212,fut_dv_213,fut_dv_214,fut_dv_241,fut_dv_242,fut_dv_243,fut_dv_244,fut_dv_245,fut_dv_246,fut_dv_247])
    fut_dv_250 = client.submit(execute_task, TASKS['mBgModel_00000047'], [fut_dv_249])
    fut_dv_251 = client.submit(execute_task, TASKS['mBackground_00000048'], [fut_dv_0,fut_dv_250])
    fut_dv_252 = client.submit(execute_task, TASKS['mBackground_00000049'], [fut_dv_1,fut_dv_250])
    fut_dv_253 = client.submit(execute_task, TASKS['mBackground_00000050'], [fut_dv_3,fut_dv_250])
    fut_dv_254 = client.submit(execute_task, TASKS['mBackground_00000051'], [fut_dv_5,fut_dv_250])
    fut_dv_255 = client.submit(execute_task, TASKS['mBackground_00000052'], [fut_dv_9,fut_dv_250])
    fut_dv_256 = client.submit(execute_task, TASKS['mBackground_00000053'], [fut_dv_14,fut_dv_250])
    fut_dv_257 = client.submit(execute_task, TASKS['mBackground_00000054'], [fut_dv_20,fut_dv_250])
    fut_dv_258 = client.submit(execute_task, TASKS['mBackground_00000055'], [fut_dv_26,fut_dv_250])
    fut_dv_259 = client.submit(execute_task, TASKS['mBackground_00000056'], [fut_dv_34,fut_dv_250])
    fut_dv_260 = client.submit(execute_task, TASKS['mBackground_00000253'], [fut_dv_250,fut_dv_198])
    fut_dv_261 = client.submit(execute_task, TASKS['mBackground_00000257'], [fut_dv_250,fut_dv_207])
    fut_dv_262 = client.submit(execute_task, TASKS['mBackground_00000275'], [fut_dv_250,fut_dv_240])
    fut_dv_263 = client.submit(execute_task, TASKS['mImgtbl_00000057'], [fut_dv_251,fut_dv_252,fut_dv_253,fut_dv_254,fut_dv_255,fut_dv_256,fut_dv_257,fut_dv_258,fut_dv_259,fut_dv_260,fut_dv_261,fut_dv_262])
    fut_dv_264 = client.submit(execute_task, TASKS['mAdd_00000058'], [fut_dv_251,fut_dv_252,fut_dv_253,fut_dv_254,fut_dv_255,fut_dv_256,fut_dv_257,fut_dv_258,fut_dv_259,fut_dv_263,fut_dv_260,fut_dv_261,fut_dv_262])
    fut_dv_265 = client.submit(execute_task, TASKS['mViewer_00000059'], [fut_dv_264])
    fut_dv_266 = client.submit(execute_task, TASKS['mProject_00000291'], [])
    fut_dv_267 = client.submit(execute_task, TASKS['mDiffFit_00000283'], [fut_dv_107,fut_dv_266])
    fut_dv_268 = client.submit(execute_task, TASKS['mDiffFit_00000285'], [fut_dv_121,fut_dv_266])
    fut_dv_269 = client.submit(execute_task, TASKS['mDiffFit_00000286'], [fut_dv_89,fut_dv_266])
    fut_dv_270 = client.submit(execute_task, TASKS['mDiffFit_00000287'], [fut_dv_96,fut_dv_266])
    fut_dv_271 = client.submit(execute_task, TASKS['mDiffFit_00000288'], [fut_dv_87,fut_dv_266])
    fut_dv_272 = client.submit(execute_task, TASKS['mDiffFit_00000289'], [fut_dv_101,fut_dv_266])
    fut_dv_273 = client.submit(execute_task, TASKS['mDiffFit_00000290'], [fut_dv_86,fut_dv_266])
    fut_dv_274 = client.submit(execute_task, TASKS['mDiffFit_00000152'], [fut_dv_92,fut_dv_114,fut_dv_266])
    fut_dv_275 = client.submit(execute_task, TASKS['mConcatFit_00000164'], [fut_dv_88,fut_dv_90,fut_dv_93,fut_dv_97,fut_dv_102,fut_dv_108,fut_dv_115,fut_dv_122,fut_dv_91,fut_dv_94,fut_dv_98,fut_dv_103,fut_dv_109,fut_dv_116,fut_dv_123,fut_dv_95,fut_dv_99,fut_dv_104,fut_dv_110,fut_dv_117,fut_dv_124,fut_dv_100,fut_dv_105,fut_dv_111,fut_dv_274,fut_dv_125,fut_dv_106,fut_dv_112,fut_dv_118,fut_dv_126,fut_dv_113,fut_dv_119,fut_dv_127,fut_dv_120,fut_dv_128,fut_dv_129,fut_dv_267,fut_dv_268,fut_dv_269,fut_dv_270,fut_dv_271,fut_dv_272,fut_dv_273])
    fut_dv_276 = client.submit(execute_task, TASKS['mBgModel_00000165'], [fut_dv_275])
    fut_dv_277 = client.submit(execute_task, TASKS['mBackground_00000166'], [fut_dv_86,fut_dv_276])
    fut_dv_278 = client.submit(execute_task, TASKS['mBackground_00000167'], [fut_dv_87,fut_dv_276])
    fut_dv_279 = client.submit(execute_task, TASKS['mBackground_00000168'], [fut_dv_89,fut_dv_276])
    fut_dv_280 = client.submit(execute_task, TASKS['mBackground_00000169'], [fut_dv_92,fut_dv_276])
    fut_dv_281 = client.submit(execute_task, TASKS['mBackground_00000170'], [fut_dv_96,fut_dv_276])
    fut_dv_282 = client.submit(execute_task, TASKS['mBackground_00000171'], [fut_dv_101,fut_dv_276])
    fut_dv_283 = client.submit(execute_task, TASKS['mBackground_00000172'], [fut_dv_107,fut_dv_276])
    fut_dv_284 = client.submit(execute_task, TASKS['mBackground_00000173'], [fut_dv_114,fut_dv_276])
    fut_dv_285 = client.submit(execute_task, TASKS['mBackground_00000174'], [fut_dv_121,fut_dv_276])
    fut_dv_286 = client.submit(execute_task, TASKS['mBackground_00000284'], [fut_dv_276,fut_dv_266])
    fut_dv_287 = client.submit(execute_task, TASKS['mImgtbl_00000175'], [fut_dv_277,fut_dv_278,fut_dv_279,fut_dv_280,fut_dv_281,fut_dv_282,fut_dv_283,fut_dv_284,fut_dv_285,fut_dv_286])
    fut_dv_288 = client.submit(execute_task, TASKS['mAdd_00000176'], [fut_dv_277,fut_dv_278,fut_dv_279,fut_dv_280,fut_dv_281,fut_dv_282,fut_dv_283,fut_dv_284,fut_dv_285,fut_dv_287,fut_dv_286])
    fut_dv_289 = client.submit(execute_task, TASKS['mViewer_00000177'], [fut_dv_288])
    fut_dv_290 = client.submit(execute_task, TASKS['mViewer_00000178'], [fut_dv_264,fut_dv_238,fut_dv_288,fut_dv_187])
    TASKS['mViewer_00000178'] = fut_dv_290.result()
    TASKS['mViewer_00000177'] = fut_dv_289.result()
    TASKS['mAdd_00000176'] = fut_dv_288.result()
    TASKS['mImgtbl_00000175'] = fut_dv_287.result()
    TASKS['mBackground_00000284'] = fut_dv_286.result()
    TASKS['mBackground_00000174'] = fut_dv_285.result()
    TASKS['mBackground_00000173'] = fut_dv_284.result()
    TASKS['mBackground_00000172'] = fut_dv_283.result()
    TASKS['mBackground_00000171'] = fut_dv_282.result()
    TASKS['mBackground_00000170'] = fut_dv_281.result()
    TASKS['mBackground_00000169'] = fut_dv_280.result()
    TASKS['mBackground_00000168'] = fut_dv_279.result()
    TASKS['mBackground_00000167'] = fut_dv_278.result()
    TASKS['mBackground_00000166'] = fut_dv_277.result()
    TASKS['mBgModel_00000165'] = fut_dv_276.result()
    TASKS['mConcatFit_00000164'] = fut_dv_275.result()
    TASKS['mDiffFit_00000152'] = fut_dv_274.result()
    TASKS['mDiffFit_00000290'] = fut_dv_273.result()
    TASKS['mDiffFit_00000289'] = fut_dv_272.result()
    TASKS['mDiffFit_00000288'] = fut_dv_271.result()
    TASKS['mDiffFit_00000287'] = fut_dv_270.result()
    TASKS['mDiffFit_00000286'] = fut_dv_269.result()
    TASKS['mDiffFit_00000285'] = fut_dv_268.result()
    TASKS['mDiffFit_00000283'] = fut_dv_267.result()
    TASKS['mProject_00000291'] = fut_dv_266.result()
    TASKS['mViewer_00000059'] = fut_dv_265.result()
    TASKS['mAdd_00000058'] = fut_dv_264.result()
    TASKS['mImgtbl_00000057'] = fut_dv_263.result()
    TASKS['mBackground_00000275'] = fut_dv_262.result()
    TASKS['mBackground_00000257'] = fut_dv_261.result()
    TASKS['mBackground_00000253'] = fut_dv_260.result()
    TASKS['mBackground_00000056'] = fut_dv_259.result()
    TASKS['mBackground_00000055'] = fut_dv_258.result()
    TASKS['mBackground_00000054'] = fut_dv_257.result()
    TASKS['mBackground_00000053'] = fut_dv_256.result()
    TASKS['mBackground_00000052'] = fut_dv_255.result()
    TASKS['mBackground_00000051'] = fut_dv_254.result()
    TASKS['mBackground_00000050'] = fut_dv_253.result()
    TASKS['mBackground_00000049'] = fut_dv_252.result()
    TASKS['mBackground_00000048'] = fut_dv_251.result()
    TASKS['mBgModel_00000047'] = fut_dv_250.result()
    TASKS['mConcatFit_00000046'] = fut_dv_249.result()
    TASKS['mDiffFit_00000018'] = fut_dv_248.result()
    TASKS['mDiffFit_00000281'] = fut_dv_247.result()
    TASKS['mDiffFit_00000280'] = fut_dv_246.result()
    TASKS['mDiffFit_00000279'] = fut_dv_245.result()
    TASKS['mDiffFit_00000278'] = fut_dv_244.result()
    TASKS['mDiffFit_00000277'] = fut_dv_243.result()
    TASKS['mDiffFit_00000276'] = fut_dv_242.result()
    TASKS['mDiffFit_00000274'] = fut_dv_241.result()
    TASKS['mProject_00000282'] = fut_dv_240.result()
    TASKS['mViewer_00000118'] = fut_dv_239.result()
    TASKS['mAdd_00000117'] = fut_dv_238.result()
    TASKS['mImgtbl_00000116'] = fut_dv_237.result()
    TASKS['mBackground_00000268'] = fut_dv_236.result()
    TASKS['mBackground_00000241'] = fut_dv_235.result()
    TASKS['mBackground_00000115'] = fut_dv_234.result()
    TASKS['mBackground_00000114'] = fut_dv_233.result()
    TASKS['mBackground_00000113'] = fut_dv_232.result()
    TASKS['mBackground_00000112'] = fut_dv_231.result()
    TASKS['mBackground_00000111'] = fut_dv_230.result()
    TASKS['mBackground_00000110'] = fut_dv_229.result()
    TASKS['mBackground_00000109'] = fut_dv_228.result()
    TASKS['mBackground_00000108'] = fut_dv_227.result()
    TASKS['mBackground_00000107'] = fut_dv_226.result()
    TASKS['mBgModel_00000106'] = fut_dv_225.result()
    TASKS['mConcatFit_00000105'] = fut_dv_224.result()
    TASKS['mDiffFit_00000272'] = fut_dv_223.result()
    TASKS['mDiffFit_00000103'] = fut_dv_222.result()
    TASKS['mDiffFit_00000270'] = fut_dv_221.result()
    TASKS['mDiffFit_00000273'] = fut_dv_220.result()
    TASKS['mDiffFit_00000269'] = fut_dv_219.result()
    TASKS['mDiffFit_00000271'] = fut_dv_218.result()
    TASKS['mDiffFit_00000266'] = fut_dv_217.result()
    TASKS['mDiffFit_00000265'] = fut_dv_216.result()
    TASKS['mProject_00000267'] = fut_dv_215.result()
    TASKS['mDiffFit_00000263'] = fut_dv_214.result()
    TASKS['mDiffFit_00000262'] = fut_dv_213.result()
    TASKS['mDiffFit_00000261'] = fut_dv_212.result()
    TASKS['mDiffFit_00000260'] = fut_dv_211.result()
    TASKS['mDiffFit_00000259'] = fut_dv_210.result()
    TASKS['mDiffFit_00000258'] = fut_dv_209.result()
    TASKS['mDiffFit_00000256'] = fut_dv_208.result()
    TASKS['mProject_00000264'] = fut_dv_207.result()
    TASKS['mDiffFit_00000022'] = fut_dv_206.result()
    TASKS['mDiffFit_00000254'] = fut_dv_205.result()
    TASKS['mDiffFit_00000252'] = fut_dv_204.result()
    TASKS['mDiffFit_00000251'] = fut_dv_203.result()
    TASKS['mDiffFit_00000250'] = fut_dv_202.result()
    TASKS['mDiffFit_00000249'] = fut_dv_201.result()
    TASKS['mDiffFit_00000248'] = fut_dv_200.result()
    TASKS['mDiffFit_00000247'] = fut_dv_199.result()
    TASKS['mProject_00000255'] = fut_dv_198.result()
    TASKS['mDiffFit_00000246'] = fut_dv_197.result()
    TASKS['mDiffFit_00000243'] = fut_dv_196.result()
    TASKS['mDiffFit_00000244'] = fut_dv_195.result()
    TASKS['mDiffFit_00000094'] = fut_dv_194.result()
    TASKS['mDiffFit_00000242'] = fut_dv_193.result()
    TASKS['mDiffFit_00000245'] = fut_dv_192.result()
    TASKS['mDiffFit_00000239'] = fut_dv_191.result()
    TASKS['mDiffFit_00000238'] = fut_dv_190.result()
    TASKS['mProject_00000240'] = fut_dv_189.result()
    TASKS['mViewer_00000194'] = fut_dv_188.result()
    TASKS['mAdd_00000237'] = fut_dv_187.result()
    TASKS['mImgtbl_00000204'] = fut_dv_186.result()
    TASKS['mBackground_00000234'] = fut_dv_185.result()
    TASKS['mBackground_00000209'] = fut_dv_184.result()
    TASKS['mBackground_00000229'] = fut_dv_183.result()
    TASKS['mBackground_00000221'] = fut_dv_182.result()
    TASKS['mBackground_00000205'] = fut_dv_181.result()
    TASKS['mBackground_00000201'] = fut_dv_180.result()
    TASKS['mBackground_00000190'] = fut_dv_179.result()
    TASKS['mBackground_00000184'] = fut_dv_178.result()
    TASKS['mBackground_00000180'] = fut_dv_177.result()
    TASKS['mBgModel_00000206'] = fut_dv_176.result()
    TASKS['mConcatFit_00000214'] = fut_dv_175.result()
    TASKS['mDiffFit_00000227'] = fut_dv_174.result()
    TASKS['mDiffFit_00000220'] = fut_dv_173.result()
    TASKS['mDiffFit_00000217'] = fut_dv_172.result()
    TASKS['mDiffFit_00000216'] = fut_dv_171.result()
    TASKS['mDiffFit_00000211'] = fut_dv_170.result()
    TASKS['mDiffFit_00000199'] = fut_dv_169.result()
    TASKS['mDiffFit_00000192'] = fut_dv_168.result()
    TASKS['mDiffFit_00000183'] = fut_dv_167.result()
    TASKS['mProject_00000231'] = fut_dv_166.result()
    TASKS['mDiffFit_00000228'] = fut_dv_165.result()
    TASKS['mDiffFit_00000230'] = fut_dv_164.result()
    TASKS['mDiffFit_00000219'] = fut_dv_163.result()
    TASKS['mDiffFit_00000207'] = fut_dv_162.result()
    TASKS['mDiffFit_00000196'] = fut_dv_161.result()
    TASKS['mDiffFit_00000191'] = fut_dv_160.result()
    TASKS['mDiffFit_00000186'] = fut_dv_159.result()
    TASKS['mProject_00000226'] = fut_dv_158.result()
    TASKS['mDiffFit_00000222'] = fut_dv_157.result()
    TASKS['mDiffFit_00000215'] = fut_dv_156.result()
    TASKS['mDiffFit_00000208'] = fut_dv_155.result()
    TASKS['mDiffFit_00000198'] = fut_dv_154.result()
    TASKS['mDiffFit_00000182'] = fut_dv_153.result()
    TASKS['mDiffFit_00000181'] = fut_dv_152.result()
    TASKS['mProject_00000225'] = fut_dv_151.result()
    TASKS['mDiffFit_00000236'] = fut_dv_150.result()
    TASKS['mDiffFit_00000233'] = fut_dv_149.result()
    TASKS['mDiffFit_00000218'] = fut_dv_148.result()
    TASKS['mDiffFit_00000210'] = fut_dv_147.result()
    TASKS['mDiffFit_00000188'] = fut_dv_146.result()
    TASKS['mProject_00000224'] = fut_dv_145.result()
    TASKS['mDiffFit_00000232'] = fut_dv_144.result()
    TASKS['mDiffFit_00000202'] = fut_dv_143.result()
    TASKS['mDiffFit_00000195'] = fut_dv_142.result()
    TASKS['mDiffFit_00000185'] = fut_dv_141.result()
    TASKS['mProject_00000223'] = fut_dv_140.result()
    TASKS['mDiffFit_00000203'] = fut_dv_139.result()
    TASKS['mDiffFit_00000197'] = fut_dv_138.result()
    TASKS['mDiffFit_00000193'] = fut_dv_137.result()
    TASKS['mProject_00000213'] = fut_dv_136.result()
    TASKS['mDiffFit_00000189'] = fut_dv_135.result()
    TASKS['mDiffFit_00000179'] = fut_dv_134.result()
    TASKS['mProject_00000212'] = fut_dv_133.result()
    TASKS['mDiffFit_00000235'] = fut_dv_132.result()
    TASKS['mProject_00000200'] = fut_dv_131.result()
    TASKS['mProject_00000187'] = fut_dv_130.result()
    TASKS['mDiffFit_00000163'] = fut_dv_129.result()
    TASKS['mDiffFit_00000162'] = fut_dv_128.result()
    TASKS['mDiffFit_00000160'] = fut_dv_127.result()
    TASKS['mDiffFit_00000157'] = fut_dv_126.result()
    TASKS['mDiffFit_00000153'] = fut_dv_125.result()
    TASKS['mDiffFit_00000148'] = fut_dv_124.result()
    TASKS['mDiffFit_00000142'] = fut_dv_123.result()
    TASKS['mDiffFit_00000135'] = fut_dv_122.result()
    TASKS['mProject_00000127'] = fut_dv_121.result()
    TASKS['mDiffFit_00000161'] = fut_dv_120.result()
    TASKS['mDiffFit_00000159'] = fut_dv_119.result()
    TASKS['mDiffFit_00000156'] = fut_dv_118.result()
    TASKS['mDiffFit_00000147'] = fut_dv_117.result()
    TASKS['mDiffFit_00000141'] = fut_dv_116.result()
    TASKS['mDiffFit_00000134'] = fut_dv_115.result()
    TASKS['mProject_00000126'] = fut_dv_114.result()
    TASKS['mDiffFit_00000158'] = fut_dv_113.result()
    TASKS['mDiffFit_00000155'] = fut_dv_112.result()
    TASKS['mDiffFit_00000151'] = fut_dv_111.result()
    TASKS['mDiffFit_00000146'] = fut_dv_110.result()
    TASKS['mDiffFit_00000140'] = fut_dv_109.result()
    TASKS['mDiffFit_00000133'] = fut_dv_108.result()
    TASKS['mProject_00000125'] = fut_dv_107.result()
    TASKS['mDiffFit_00000154'] = fut_dv_106.result()
    TASKS['mDiffFit_00000150'] = fut_dv_105.result()
    TASKS['mDiffFit_00000145'] = fut_dv_104.result()
    TASKS['mDiffFit_00000139'] = fut_dv_103.result()
    TASKS['mDiffFit_00000132'] = fut_dv_102.result()
    TASKS['mProject_00000124'] = fut_dv_101.result()
    TASKS['mDiffFit_00000149'] = fut_dv_100.result()
    TASKS['mDiffFit_00000144'] = fut_dv_99.result()
    TASKS['mDiffFit_00000138'] = fut_dv_98.result()
    TASKS['mDiffFit_00000131'] = fut_dv_97.result()
    TASKS['mProject_00000123'] = fut_dv_96.result()
    TASKS['mDiffFit_00000143'] = fut_dv_95.result()
    TASKS['mDiffFit_00000137'] = fut_dv_94.result()
    TASKS['mDiffFit_00000130'] = fut_dv_93.result()
    TASKS['mProject_00000122'] = fut_dv_92.result()
    TASKS['mDiffFit_00000136'] = fut_dv_91.result()
    TASKS['mDiffFit_00000129'] = fut_dv_90.result()
    TASKS['mProject_00000121'] = fut_dv_89.result()
    TASKS['mDiffFit_00000128'] = fut_dv_88.result()
    TASKS['mProject_00000120'] = fut_dv_87.result()
    TASKS['mProject_00000119'] = fut_dv_86.result()
    TASKS['mDiffFit_00000104'] = fut_dv_85.result()
    TASKS['mDiffFit_00000101'] = fut_dv_84.result()
    TASKS['mDiffFit_00000098'] = fut_dv_83.result()
    TASKS['mDiffFit_00000089'] = fut_dv_82.result()
    TASKS['mDiffFit_00000083'] = fut_dv_81.result()
    TASKS['mDiffFit_00000076'] = fut_dv_80.result()
    TASKS['mProject_00000068'] = fut_dv_79.result()
    TASKS['mDiffFit_00000102'] = fut_dv_78.result()
    TASKS['mDiffFit_00000100'] = fut_dv_77.result()
    TASKS['mDiffFit_00000097'] = fut_dv_76.result()
    TASKS['mDiffFit_00000093'] = fut_dv_75.result()
    TASKS['mDiffFit_00000088'] = fut_dv_74.result()
    TASKS['mDiffFit_00000082'] = fut_dv_73.result()
    TASKS['mDiffFit_00000075'] = fut_dv_72.result()
    TASKS['mProject_00000067'] = fut_dv_71.result()
    TASKS['mDiffFit_00000099'] = fut_dv_70.result()
    TASKS['mDiffFit_00000096'] = fut_dv_69.result()
    TASKS['mDiffFit_00000092'] = fut_dv_68.result()
    TASKS['mDiffFit_00000087'] = fut_dv_67.result()
    TASKS['mDiffFit_00000081'] = fut_dv_66.result()
    TASKS['mDiffFit_00000074'] = fut_dv_65.result()
    TASKS['mProject_00000066'] = fut_dv_64.result()
    TASKS['mDiffFit_00000095'] = fut_dv_63.result()
    TASKS['mDiffFit_00000091'] = fut_dv_62.result()
    TASKS['mDiffFit_00000086'] = fut_dv_61.result()
    TASKS['mDiffFit_00000080'] = fut_dv_60.result()
    TASKS['mDiffFit_00000073'] = fut_dv_59.result()
    TASKS['mProject_00000065'] = fut_dv_58.result()
    TASKS['mDiffFit_00000090'] = fut_dv_57.result()
    TASKS['mDiffFit_00000085'] = fut_dv_56.result()
    TASKS['mDiffFit_00000079'] = fut_dv_55.result()
    TASKS['mDiffFit_00000072'] = fut_dv_54.result()
    TASKS['mProject_00000064'] = fut_dv_53.result()
    TASKS['mDiffFit_00000084'] = fut_dv_52.result()
    TASKS['mDiffFit_00000078'] = fut_dv_51.result()
    TASKS['mDiffFit_00000071'] = fut_dv_50.result()
    TASKS['mProject_00000063'] = fut_dv_49.result()
    TASKS['mDiffFit_00000077'] = fut_dv_48.result()
    TASKS['mDiffFit_00000070'] = fut_dv_47.result()
    TASKS['mProject_00000062'] = fut_dv_46.result()
    TASKS['mDiffFit_00000069'] = fut_dv_45.result()
    TASKS['mProject_00000061'] = fut_dv_44.result()
    TASKS['mProject_00000060'] = fut_dv_43.result()
    TASKS['mDiffFit_00000045'] = fut_dv_42.result()
    TASKS['mDiffFit_00000044'] = fut_dv_41.result()
    TASKS['mDiffFit_00000042'] = fut_dv_40.result()
    TASKS['mDiffFit_00000039'] = fut_dv_39.result()
    TASKS['mDiffFit_00000035'] = fut_dv_38.result()
    TASKS['mDiffFit_00000030'] = fut_dv_37.result()
    TASKS['mDiffFit_00000024'] = fut_dv_36.result()
    TASKS['mDiffFit_00000017'] = fut_dv_35.result()
    TASKS['mProject_00000009'] = fut_dv_34.result()
    TASKS['mDiffFit_00000043'] = fut_dv_33.result()
    TASKS['mDiffFit_00000041'] = fut_dv_32.result()
    TASKS['mDiffFit_00000038'] = fut_dv_31.result()
    TASKS['mDiffFit_00000034'] = fut_dv_30.result()
    TASKS['mDiffFit_00000029'] = fut_dv_29.result()
    TASKS['mDiffFit_00000023'] = fut_dv_28.result()
    TASKS['mDiffFit_00000016'] = fut_dv_27.result()
    TASKS['mProject_00000008'] = fut_dv_26.result()
    TASKS['mDiffFit_00000040'] = fut_dv_25.result()
    TASKS['mDiffFit_00000037'] = fut_dv_24.result()
    TASKS['mDiffFit_00000033'] = fut_dv_23.result()
    TASKS['mDiffFit_00000028'] = fut_dv_22.result()
    TASKS['mDiffFit_00000015'] = fut_dv_21.result()
    TASKS['mProject_00000007'] = fut_dv_20.result()
    TASKS['mDiffFit_00000036'] = fut_dv_19.result()
    TASKS['mDiffFit_00000032'] = fut_dv_18.result()
    TASKS['mDiffFit_00000027'] = fut_dv_17.result()
    TASKS['mDiffFit_00000021'] = fut_dv_16.result()
    TASKS['mDiffFit_00000014'] = fut_dv_15.result()
    TASKS['mProject_00000006'] = fut_dv_14.result()
    TASKS['mDiffFit_00000031'] = fut_dv_13.result()
    TASKS['mDiffFit_00000026'] = fut_dv_12.result()
    TASKS['mDiffFit_00000020'] = fut_dv_11.result()
    TASKS['mDiffFit_00000013'] = fut_dv_10.result()
    TASKS['mProject_00000005'] = fut_dv_9.result()
    TASKS['mDiffFit_00000025'] = fut_dv_8.result()
    TASKS['mDiffFit_00000019'] = fut_dv_7.result()
    TASKS['mDiffFit_00000012'] = fut_dv_6.result()
    TASKS['mProject_00000004'] = fut_dv_5.result()
    TASKS['mDiffFit_00000011'] = fut_dv_4.result()
    TASKS['mProject_00000003'] = fut_dv_3.result()
    TASKS['mDiffFit_00000010'] = fut_dv_2.result()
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
