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
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000001', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000002'] = WorkflowTask(dag_id = 'mProject_00000002',
                 name = 'mProject_00000002',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000002', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000003'] = WorkflowTask(dag_id = 'mProject_00000003',
                 name = 'mProject_00000003',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000003', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000004'] = WorkflowTask(dag_id = 'mProject_00000004',
                 name = 'mProject_00000004',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000004', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0004"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0004'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000005'] = WorkflowTask(dag_id = 'mDiffFit_00000005',
                 name = 'mDiffFit_00000005',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000005', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000005_outfile_0005": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000005_outfile_0005'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000006'] = WorkflowTask(dag_id = 'mDiffFit_00000006',
                 name = 'mDiffFit_00000006',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000006', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000006_outfile_0006": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000006_outfile_0006'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000007'] = WorkflowTask(dag_id = 'mDiffFit_00000007',
                 name = 'mDiffFit_00000007',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000007', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000007_outfile_0007": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078", "60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082", "60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078', '60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082', '60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000007_outfile_0007'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000008'] = WorkflowTask(dag_id = 'mDiffFit_00000008',
                 name = 'mDiffFit_00000008',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000008', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000008_outfile_0008": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000008_outfile_0008'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000009'] = WorkflowTask(dag_id = 'mDiffFit_00000009',
                 name = 'mDiffFit_00000009',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000009', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000009_outfile_0009": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090", "60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090', '60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000009_outfile_0009'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000010'] = WorkflowTask(dag_id = 'mDiffFit_00000010',
                 name = 'mDiffFit_00000010',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000010', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000010_outfile_0010": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000010_outfile_0010'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000011'] = WorkflowTask(dag_id = 'mConcatFit_00000011',
                 name = 'mConcatFit_00000011',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mConcatFit_00000011', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mConcatFit_00000011_outfile_0011": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mDiffFit_00000089_outfile_0089", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000079_outfile_0079", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000092_outfile_0092", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000005_outfile_0005", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000077_outfile_0077", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000009_outfile_0009", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000087_outfile_0087", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000093_outfile_0093", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000006_outfile_0006", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000008_outfile_0008", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000085_outfile_0085", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000081_outfile_0081", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000007_outfile_0007", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000086_outfile_0086", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000075_outfile_0075", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000010_outfile_0010"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000089_outfile_0089', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000079_outfile_0079', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000092_outfile_0092', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000005_outfile_0005', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000077_outfile_0077', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000009_outfile_0009', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000087_outfile_0087', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000093_outfile_0093', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000006_outfile_0006', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000008_outfile_0008', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000085_outfile_0085', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000081_outfile_0081', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000007_outfile_0007', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000086_outfile_0086', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000075_outfile_0075', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000010_outfile_0010'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000011_outfile_0011'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000012'] = WorkflowTask(dag_id = 'mBgModel_00000012',
                 name = 'mBgModel_00000012',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBgModel_00000012', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mConcatFit_00000011_outfile_0011"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000011_outfile_0011'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000013'] = WorkflowTask(dag_id = 'mBackground_00000013',
                 name = 'mBackground_00000013',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000013', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000014'] = WorkflowTask(dag_id = 'mBackground_00000014',
                 name = 'mBackground_00000014',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000014', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000015'] = WorkflowTask(dag_id = 'mBackground_00000015',
                 name = 'mBackground_00000015',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000015', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000016'] = WorkflowTask(dag_id = 'mBackground_00000016',
                 name = 'mBackground_00000016',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000016', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000017'] = WorkflowTask(dag_id = 'mImgtbl_00000017',
                 name = 'mImgtbl_00000017',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mImgtbl_00000017', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mImgtbl_00000017_outfile_0017": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013", "60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091", "60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088", "60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080", "60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014", "60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076", "60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084", "60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015", "60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013', '60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091', '60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088', '60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080', '60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014', '60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076', '60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084', '60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015', '60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mImgtbl_00000017_outfile_0017'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000018'] = WorkflowTask(dag_id = 'mAdd_00000018',
                 name = 'mAdd_00000018',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mAdd_00000018', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013", "60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091", "60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088", "60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080", "60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014", "60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076", "60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084", "60_5000_0.6_100/dask-wf/data/mImgtbl_00000017_outfile_0017", "60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015", "60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000013_outfile_0013', '60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091', '60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088', '60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080', '60_5000_0.6_100/dask-wf/data/mBackground_00000014_outfile_0014', '60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076', '60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084', '60_5000_0.6_100/dask-wf/data/mImgtbl_00000017_outfile_0017', '60_5000_0.6_100/dask-wf/data/mBackground_00000015_outfile_0015', '60_5000_0.6_100/dask-wf/data/mBackground_00000016_outfile_0016'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000019'] = WorkflowTask(dag_id = 'mViewer_00000019',
                 name = 'mViewer_00000019',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mViewer_00000019', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mViewer_00000019_outfile_0019": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mViewer_00000019_outfile_0019'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000020'] = WorkflowTask(dag_id = 'mProject_00000020',
                 name = 'mProject_00000020',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000020', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0005"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0005'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000021'] = WorkflowTask(dag_id = 'mProject_00000021',
                 name = 'mProject_00000021',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000021', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0006"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0006'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000022'] = WorkflowTask(dag_id = 'mProject_00000022',
                 name = 'mProject_00000022',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000022', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0007"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0007'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000023'] = WorkflowTask(dag_id = 'mProject_00000023',
                 name = 'mProject_00000023',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000023', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0008"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0008'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000024'] = WorkflowTask(dag_id = 'mDiffFit_00000024',
                 name = 'mDiffFit_00000024',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000024', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000024_outfile_0024": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021", "60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021', '60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000024_outfile_0024'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000025'] = WorkflowTask(dag_id = 'mDiffFit_00000025',
                 name = 'mDiffFit_00000025',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000025', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000025_outfile_0025": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065", "60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020", "60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065', '60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020', '60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000025_outfile_0025'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000026'] = WorkflowTask(dag_id = 'mDiffFit_00000026',
                 name = 'mDiffFit_00000026',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000026', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000026_outfile_0026": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000026_outfile_0026'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000027'] = WorkflowTask(dag_id = 'mDiffFit_00000027',
                 name = 'mDiffFit_00000027',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000027', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000027_outfile_0027": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021", "60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021', '60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000027_outfile_0027'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000028'] = WorkflowTask(dag_id = 'mDiffFit_00000028',
                 name = 'mDiffFit_00000028',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000028', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000028_outfile_0028": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000028_outfile_0028'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000029'] = WorkflowTask(dag_id = 'mDiffFit_00000029',
                 name = 'mDiffFit_00000029',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000029', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000029_outfile_0029": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023", "60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023', '60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000029_outfile_0029'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000030'] = WorkflowTask(dag_id = 'mConcatFit_00000030',
                 name = 'mConcatFit_00000030',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mConcatFit_00000030', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mConcatFit_00000030_outfile_0030": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mDiffFit_00000024_outfile_0024", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000025_outfile_0025", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000064_outfile_0064", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000066_outfile_0066", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000026_outfile_0026", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000072_outfile_0072", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000097_outfile_0097", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000027_outfile_0027", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000074_outfile_0074", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000095_outfile_0095", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000029_outfile_0029", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000028_outfile_0028"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000024_outfile_0024', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000025_outfile_0025', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000064_outfile_0064', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000066_outfile_0066', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000026_outfile_0026', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000072_outfile_0072', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000097_outfile_0097', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000027_outfile_0027', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000074_outfile_0074', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000095_outfile_0095', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000029_outfile_0029', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000028_outfile_0028'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000030_outfile_0030'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000031'] = WorkflowTask(dag_id = 'mBgModel_00000031',
                 name = 'mBgModel_00000031',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBgModel_00000031', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mConcatFit_00000030_outfile_0030"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000030_outfile_0030'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000032'] = WorkflowTask(dag_id = 'mBackground_00000032',
                 name = 'mBackground_00000032',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000032', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000033'] = WorkflowTask(dag_id = 'mBackground_00000033',
                 name = 'mBackground_00000033',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000033', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000034'] = WorkflowTask(dag_id = 'mBackground_00000034',
                 name = 'mBackground_00000034',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000034', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000022_outfile_0022'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000035'] = WorkflowTask(dag_id = 'mBackground_00000035',
                 name = 'mBackground_00000035',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000035', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000036'] = WorkflowTask(dag_id = 'mImgtbl_00000036',
                 name = 'mImgtbl_00000036',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mImgtbl_00000036', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mImgtbl_00000036_outfile_0036": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033", "60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063", "60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034", "60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032", "60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071", "60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035", "60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033', '60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063', '60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034', '60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032', '60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071', '60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035', '60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mImgtbl_00000036_outfile_0036'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000037'] = WorkflowTask(dag_id = 'mAdd_00000037',
                 name = 'mAdd_00000037',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mAdd_00000037', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033", "60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063", "60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034", "60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032", "60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071", "60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035", "60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096", "60_5000_0.6_100/dask-wf/data/mImgtbl_00000036_outfile_0036"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000033_outfile_0033', '60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063', '60_5000_0.6_100/dask-wf/data/mBackground_00000034_outfile_0034', '60_5000_0.6_100/dask-wf/data/mBackground_00000032_outfile_0032', '60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071', '60_5000_0.6_100/dask-wf/data/mBackground_00000035_outfile_0035', '60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096', '60_5000_0.6_100/dask-wf/data/mImgtbl_00000036_outfile_0036'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000038'] = WorkflowTask(dag_id = 'mViewer_00000038',
                 name = 'mViewer_00000038',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mViewer_00000038', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mViewer_00000038_outfile_0038": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mViewer_00000038_outfile_0038'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000039'] = WorkflowTask(dag_id = 'mProject_00000039',
                 name = 'mProject_00000039',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000039', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0009"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0009'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000040'] = WorkflowTask(dag_id = 'mProject_00000040',
                 name = 'mProject_00000040',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000040', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0010"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0010'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000041'] = WorkflowTask(dag_id = 'mProject_00000041',
                 name = 'mProject_00000041',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000041', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0011"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0011'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000042'] = WorkflowTask(dag_id = 'mProject_00000042',
                 name = 'mProject_00000042',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000042', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0012"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0012'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000043'] = WorkflowTask(dag_id = 'mDiffFit_00000043',
                 name = 'mDiffFit_00000043',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000043', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000043_outfile_0043": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000043_outfile_0043'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000044'] = WorkflowTask(dag_id = 'mDiffFit_00000044',
                 name = 'mDiffFit_00000044',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000044', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000044_outfile_0044": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000044_outfile_0044'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000045'] = WorkflowTask(dag_id = 'mDiffFit_00000045',
                 name = 'mDiffFit_00000045',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000045', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000045_outfile_0045": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000045_outfile_0045'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000046'] = WorkflowTask(dag_id = 'mDiffFit_00000046',
                 name = 'mDiffFit_00000046',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000046', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000046_outfile_0046": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061", "60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061', '60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000046_outfile_0046'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000047'] = WorkflowTask(dag_id = 'mDiffFit_00000047',
                 name = 'mDiffFit_00000047',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000047', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000047_outfile_0047": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042", "60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042', '60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000047_outfile_0047'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000048'] = WorkflowTask(dag_id = 'mDiffFit_00000048',
                 name = 'mDiffFit_00000048',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000048', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000048_outfile_0048": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000048_outfile_0048'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mConcatFit_00000049'] = WorkflowTask(dag_id = 'mConcatFit_00000049',
                 name = 'mConcatFit_00000049',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mConcatFit_00000049', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mConcatFit_00000049_outfile_0049": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mDiffFit_00000044_outfile_0044", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000048_outfile_0048", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000046_outfile_0046", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000059_outfile_0059", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000047_outfile_0047", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000062_outfile_0062", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000068_outfile_0068", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000070_outfile_0070", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000045_outfile_0045", "60_5000_0.6_100/dask-wf/data/mDiffFit_00000043_outfile_0043"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000044_outfile_0044', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000048_outfile_0048', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000046_outfile_0046', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000059_outfile_0059', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000047_outfile_0047', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000062_outfile_0062', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000068_outfile_0068', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000070_outfile_0070', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000045_outfile_0045', '60_5000_0.6_100/dask-wf/data/mDiffFit_00000043_outfile_0043'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000049_outfile_0049'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBgModel_00000050'] = WorkflowTask(dag_id = 'mBgModel_00000050',
                 name = 'mBgModel_00000050',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBgModel_00000050', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mConcatFit_00000049_outfile_0049"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mConcatFit_00000049_outfile_0049'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000051'] = WorkflowTask(dag_id = 'mBackground_00000051',
                 name = 'mBackground_00000051',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000051', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000052'] = WorkflowTask(dag_id = 'mBackground_00000052',
                 name = 'mBackground_00000052',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000052', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050", "60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050', '60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000053'] = WorkflowTask(dag_id = 'mBackground_00000053',
                 name = 'mBackground_00000053',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000053', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041", "60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000041_outfile_0041', '60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000054'] = WorkflowTask(dag_id = 'mBackground_00000054',
                 name = 'mBackground_00000054',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000054', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050", "60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050', '60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mImgtbl_00000055'] = WorkflowTask(dag_id = 'mImgtbl_00000055',
                 name = 'mImgtbl_00000055',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mImgtbl_00000055', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mImgtbl_00000055_outfile_0055": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054", "60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051", "60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052", "60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053", "60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069", "60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054', '60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051', '60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052', '60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053', '60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069', '60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mImgtbl_00000055_outfile_0055'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mAdd_00000056'] = WorkflowTask(dag_id = 'mAdd_00000056',
                 name = 'mAdd_00000056',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mAdd_00000056', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054", "60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051", "60_5000_0.6_100/dask-wf/data/mImgtbl_00000055_outfile_0055", "60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052", "60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053", "60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069", "60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000054_outfile_0054', '60_5000_0.6_100/dask-wf/data/mBackground_00000051_outfile_0051', '60_5000_0.6_100/dask-wf/data/mImgtbl_00000055_outfile_0055', '60_5000_0.6_100/dask-wf/data/mBackground_00000052_outfile_0052', '60_5000_0.6_100/dask-wf/data/mBackground_00000053_outfile_0053', '60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069', '60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000057'] = WorkflowTask(dag_id = 'mViewer_00000057',
                 name = 'mViewer_00000057',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mViewer_00000057', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mViewer_00000057_outfile_0057": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mViewer_00000057_outfile_0057'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mViewer_00000058'] = WorkflowTask(dag_id = 'mViewer_00000058',
                 name = 'mViewer_00000058',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mViewer_00000058', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mViewer_00000058_outfile_0058": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037", "60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018", "60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mAdd_00000037_outfile_0037', '60_5000_0.6_100/dask-wf/data/mAdd_00000018_outfile_0018', '60_5000_0.6_100/dask-wf/data/mAdd_00000056_outfile_0056'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mViewer_00000058_outfile_0058'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000059'] = WorkflowTask(dag_id = 'mDiffFit_00000059',
                 name = 'mDiffFit_00000059',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000059', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000059_outfile_0059": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042", "60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042', '60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000059_outfile_0059'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000060'] = WorkflowTask(dag_id = 'mBackground_00000060',
                 name = 'mBackground_00000060',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000060', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050", "60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050', '60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000060_outfile_0060'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000061'] = WorkflowTask(dag_id = 'mProject_00000061',
                 name = 'mProject_00000061',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000061', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0013"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0013'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000062'] = WorkflowTask(dag_id = 'mDiffFit_00000062',
                 name = 'mDiffFit_00000062',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000062', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000062_outfile_0062": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039", "60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067", "60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000039_outfile_0039', '60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067', '60_5000_0.6_100/dask-wf/data/mProject_00000061_outfile_0061'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000062_outfile_0062'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000063'] = WorkflowTask(dag_id = 'mBackground_00000063',
                 name = 'mBackground_00000063',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000063', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065", "60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065', '60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000063_outfile_0063'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000064'] = WorkflowTask(dag_id = 'mDiffFit_00000064',
                 name = 'mDiffFit_00000064',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000064', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000064_outfile_0064": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065", "60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065', '60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000064_outfile_0064'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000065'] = WorkflowTask(dag_id = 'mProject_00000065',
                 name = 'mProject_00000065',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000065', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0014"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0014'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000066'] = WorkflowTask(dag_id = 'mDiffFit_00000066',
                 name = 'mDiffFit_00000066',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000066', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000066_outfile_0066": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065", "60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000065_outfile_0065', '60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000066_outfile_0066'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000067'] = WorkflowTask(dag_id = 'mProject_00000067',
                 name = 'mProject_00000067',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000067', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0015"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0015'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000068'] = WorkflowTask(dag_id = 'mDiffFit_00000068',
                 name = 'mDiffFit_00000068',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000068', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000068_outfile_0068": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067", "60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067', '60_5000_0.6_100/dask-wf/data/mProject_00000042_outfile_0042'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000068_outfile_0068'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000069'] = WorkflowTask(dag_id = 'mBackground_00000069',
                 name = 'mBackground_00000069',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000069', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067", "60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067', '60_5000_0.6_100/dask-wf/data/mBgModel_00000050_outfile_0050'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000069_outfile_0069'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000070'] = WorkflowTask(dag_id = 'mDiffFit_00000070',
                 name = 'mDiffFit_00000070',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000070', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000070_outfile_0070": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067", "60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000067_outfile_0067', '60_5000_0.6_100/dask-wf/data/mProject_00000040_outfile_0040'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000070_outfile_0070'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000071'] = WorkflowTask(dag_id = 'mBackground_00000071',
                 name = 'mBackground_00000071',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000071', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000071_outfile_0071'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000072'] = WorkflowTask(dag_id = 'mDiffFit_00000072',
                 name = 'mDiffFit_00000072',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000072', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000072_outfile_0072": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098", "60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098', '60_5000_0.6_100/dask-wf/data/mProject_00000023_outfile_0023'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000072_outfile_0072'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000073'] = WorkflowTask(dag_id = 'mProject_00000073',
                 name = 'mProject_00000073',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000073', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0016"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0016'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000074'] = WorkflowTask(dag_id = 'mDiffFit_00000074',
                 name = 'mDiffFit_00000074',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000074', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000074_outfile_0074": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073", "60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000073_outfile_0073', '60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000074_outfile_0074'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000075'] = WorkflowTask(dag_id = 'mDiffFit_00000075',
                 name = 'mDiffFit_00000075',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000075', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000075_outfile_0075": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000075_outfile_0075'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000076'] = WorkflowTask(dag_id = 'mBackground_00000076',
                 name = 'mBackground_00000076',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000076', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078", "60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078', '60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000076_outfile_0076'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000077'] = WorkflowTask(dag_id = 'mDiffFit_00000077',
                 name = 'mDiffFit_00000077',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000077', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000077_outfile_0077": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078", "60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078', '60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000077_outfile_0077'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000078'] = WorkflowTask(dag_id = 'mProject_00000078',
                 name = 'mProject_00000078',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000078', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0017"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0017'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000079'] = WorkflowTask(dag_id = 'mDiffFit_00000079',
                 name = 'mDiffFit_00000079',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000079', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000079_outfile_0079": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082", "60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082', '60_5000_0.6_100/dask-wf/data/mProject_00000002_outfile_0002'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000079_outfile_0079'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000080'] = WorkflowTask(dag_id = 'mBackground_00000080',
                 name = 'mBackground_00000080',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000080', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000080_outfile_0080'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000081'] = WorkflowTask(dag_id = 'mDiffFit_00000081',
                 name = 'mDiffFit_00000081',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000081', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000081_outfile_0081": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082", "60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082', '60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000081_outfile_0081'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000082'] = WorkflowTask(dag_id = 'mProject_00000082',
                 name = 'mProject_00000082',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000082', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0018"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0018'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000083'] = WorkflowTask(dag_id = 'mProject_00000083',
                 name = 'mProject_00000083',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000083', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0019"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0019'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000084'] = WorkflowTask(dag_id = 'mBackground_00000084',
                 name = 'mBackground_00000084',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000084', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000084_outfile_0084'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000085'] = WorkflowTask(dag_id = 'mDiffFit_00000085',
                 name = 'mDiffFit_00000085',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000085', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000085_outfile_0085": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004", "60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004', '60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000085_outfile_0085'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000086'] = WorkflowTask(dag_id = 'mDiffFit_00000086',
                 name = 'mDiffFit_00000086',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000086', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000086_outfile_0086": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000086_outfile_0086'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000087'] = WorkflowTask(dag_id = 'mDiffFit_00000087',
                 name = 'mDiffFit_00000087',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000087', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000087_outfile_0087": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078", "60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082", "60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090", "60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000078_outfile_0078', '60_5000_0.6_100/dask-wf/data/mProject_00000082_outfile_0082', '60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090', '60_5000_0.6_100/dask-wf/data/mProject_00000001_outfile_0001'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000087_outfile_0087'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000088'] = WorkflowTask(dag_id = 'mBackground_00000088',
                 name = 'mBackground_00000088',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000088', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012", "60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012', '60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000088_outfile_0088'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000089'] = WorkflowTask(dag_id = 'mDiffFit_00000089',
                 name = 'mDiffFit_00000089',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000089', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000089_outfile_0089": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000089_outfile_0089'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000090'] = WorkflowTask(dag_id = 'mProject_00000090',
                 name = 'mProject_00000090',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000090', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0020"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0020'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000091'] = WorkflowTask(dag_id = 'mBackground_00000091',
                 name = 'mBackground_00000091',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000091', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mBgModel_00000012_outfile_0012'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000091_outfile_0091'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000092'] = WorkflowTask(dag_id = 'mDiffFit_00000092',
                 name = 'mDiffFit_00000092',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000092', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000092_outfile_0092": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090", "60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mProject_00000090_outfile_0090', '60_5000_0.6_100/dask-wf/data/mProject_00000004_outfile_0004'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000092_outfile_0092'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000093'] = WorkflowTask(dag_id = 'mDiffFit_00000093',
                 name = 'mDiffFit_00000093',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000093', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000093_outfile_0093": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094", "60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083", "60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094', '60_5000_0.6_100/dask-wf/data/mProject_00000083_outfile_0083', '60_5000_0.6_100/dask-wf/data/mProject_00000003_outfile_0003'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000093_outfile_0093'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000094'] = WorkflowTask(dag_id = 'mProject_00000094',
                 name = 'mProject_00000094',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000094', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0021"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0021'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000094_outfile_0094'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000095'] = WorkflowTask(dag_id = 'mDiffFit_00000095',
                 name = 'mDiffFit_00000095',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000095', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000095_outfile_0095": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098", "60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098', '60_5000_0.6_100/dask-wf/data/mProject_00000021_outfile_0021'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000095_outfile_0095'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mBackground_00000096'] = WorkflowTask(dag_id = 'mBackground_00000096',
                 name = 'mBackground_00000096',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mBackground_00000096', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031", "60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mBgModel_00000031_outfile_0031', '60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mBackground_00000096_outfile_0096'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mDiffFit_00000097'] = WorkflowTask(dag_id = 'mDiffFit_00000097',
                 name = 'mDiffFit_00000097',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mDiffFit_00000097', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mDiffFit_00000097_outfile_0097": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098", "60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098', '60_5000_0.6_100/dask-wf/data/mProject_00000020_outfile_0020'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mDiffFit_00000097_outfile_0097'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    TASKS['mProject_00000098'] = WorkflowTask(dag_id = 'mProject_00000098',
                 name = 'mProject_00000098',
                 command_arguments = ['60_5000_0.6_100/dask-wf/bin/wfbench', '--name mProject_00000098', '--percent-cpu 0.6', '--cpu-work 60', '--num-chunks 10', '--output-files \'{"60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098": 41666667}\'', '--input-files \'["60_5000_0.6_100/dask-wf/data/workflow_infile_0022"]\''],
                 inputs = ['60_5000_0.6_100/dask-wf/data/workflow_infile_0022'],
                 outputs = ['60_5000_0.6_100/dask-wf/data/mProject_00000098_outfile_0098'],
                 simulate = simulate,
                 randomizer = randomizer,
                 simulate_minimum_execution_time = 0.1,
                 simulate_maximum_execution_time = 1.1,
                 )
    fut_dv_0 = client.submit(execute_task, TASKS['mProject_00000001'], [])
    fut_dv_1 = client.submit(execute_task, TASKS['mProject_00000002'], [])
    fut_dv_2 = client.submit(execute_task, TASKS['mProject_00000003'], [])
    fut_dv_3 = client.submit(execute_task, TASKS['mDiffFit_00000006'], [fut_dv_0,fut_dv_2])
    fut_dv_4 = client.submit(execute_task, TASKS['mProject_00000004'], [])
    fut_dv_5 = client.submit(execute_task, TASKS['mDiffFit_00000010'], [fut_dv_2,fut_dv_4])
    fut_dv_6 = client.submit(execute_task, TASKS['mProject_00000020'], [])
    fut_dv_7 = client.submit(execute_task, TASKS['mProject_00000021'], [])
    fut_dv_8 = client.submit(execute_task, TASKS['mDiffFit_00000024'], [fut_dv_6,fut_dv_7])
    fut_dv_9 = client.submit(execute_task, TASKS['mProject_00000022'], [])
    fut_dv_10 = client.submit(execute_task, TASKS['mDiffFit_00000027'], [fut_dv_7,fut_dv_9])
    fut_dv_11 = client.submit(execute_task, TASKS['mProject_00000023'], [])
    fut_dv_12 = client.submit(execute_task, TASKS['mDiffFit_00000026'], [fut_dv_6,fut_dv_11])
    fut_dv_13 = client.submit(execute_task, TASKS['mDiffFit_00000028'], [fut_dv_7,fut_dv_11])
    fut_dv_14 = client.submit(execute_task, TASKS['mProject_00000039'], [])
    fut_dv_15 = client.submit(execute_task, TASKS['mProject_00000040'], [])
    fut_dv_16 = client.submit(execute_task, TASKS['mDiffFit_00000043'], [fut_dv_14,fut_dv_15])
    fut_dv_17 = client.submit(execute_task, TASKS['mProject_00000041'], [])
    fut_dv_18 = client.submit(execute_task, TASKS['mProject_00000042'], [])
    fut_dv_19 = client.submit(execute_task, TASKS['mDiffFit_00000045'], [fut_dv_14,fut_dv_18])
    fut_dv_20 = client.submit(execute_task, TASKS['mDiffFit_00000047'], [fut_dv_15,fut_dv_18])
    fut_dv_21 = client.submit(execute_task, TASKS['mDiffFit_00000048'], [fut_dv_17,fut_dv_18])
    fut_dv_22 = client.submit(execute_task, TASKS['mProject_00000061'], [])
    fut_dv_23 = client.submit(execute_task, TASKS['mDiffFit_00000059'], [fut_dv_18,fut_dv_22])
    fut_dv_24 = client.submit(execute_task, TASKS['mDiffFit_00000046'], [fut_dv_15,fut_dv_17,fut_dv_22])
    fut_dv_25 = client.submit(execute_task, TASKS['mProject_00000065'], [])
    fut_dv_26 = client.submit(execute_task, TASKS['mDiffFit_00000066'], [fut_dv_7,fut_dv_25])
    fut_dv_27 = client.submit(execute_task, TASKS['mProject_00000067'], [])
    fut_dv_28 = client.submit(execute_task, TASKS['mDiffFit_00000070'], [fut_dv_15,fut_dv_27])
    fut_dv_29 = client.submit(execute_task, TASKS['mDiffFit_00000044'], [fut_dv_14,fut_dv_17,fut_dv_27])
    fut_dv_30 = client.submit(execute_task, TASKS['mDiffFit_00000068'], [fut_dv_18,fut_dv_27])
    fut_dv_31 = client.submit(execute_task, TASKS['mDiffFit_00000062'], [fut_dv_14,fut_dv_22,fut_dv_27])
    fut_dv_32 = client.submit(execute_task, TASKS['mConcatFit_00000049'], [fut_dv_16,fut_dv_29,fut_dv_19,fut_dv_24,fut_dv_20,fut_dv_21,fut_dv_23,fut_dv_31,fut_dv_30,fut_dv_28])
    fut_dv_33 = client.submit(execute_task, TASKS['mBgModel_00000050'], [fut_dv_32])
    fut_dv_34 = client.submit(execute_task, TASKS['mBackground_00000051'], [fut_dv_14,fut_dv_33])
    fut_dv_35 = client.submit(execute_task, TASKS['mBackground_00000052'], [fut_dv_15,fut_dv_33])
    fut_dv_36 = client.submit(execute_task, TASKS['mBackground_00000053'], [fut_dv_17,fut_dv_33])
    fut_dv_37 = client.submit(execute_task, TASKS['mBackground_00000054'], [fut_dv_18,fut_dv_33])
    fut_dv_38 = client.submit(execute_task, TASKS['mBackground_00000060'], [fut_dv_33,fut_dv_22])
    fut_dv_39 = client.submit(execute_task, TASKS['mBackground_00000069'], [fut_dv_33,fut_dv_27])
    fut_dv_40 = client.submit(execute_task, TASKS['mImgtbl_00000055'], [fut_dv_34,fut_dv_35,fut_dv_36,fut_dv_37,fut_dv_38,fut_dv_39])
    fut_dv_41 = client.submit(execute_task, TASKS['mAdd_00000056'], [fut_dv_34,fut_dv_35,fut_dv_36,fut_dv_37,fut_dv_40,fut_dv_38,fut_dv_39])
    fut_dv_42 = client.submit(execute_task, TASKS['mViewer_00000057'], [fut_dv_41])
    fut_dv_43 = client.submit(execute_task, TASKS['mProject_00000073'], [])
    fut_dv_44 = client.submit(execute_task, TASKS['mDiffFit_00000074'], [fut_dv_7,fut_dv_43])
    fut_dv_45 = client.submit(execute_task, TASKS['mDiffFit_00000025'], [fut_dv_6,fut_dv_9,fut_dv_25,fut_dv_43])
    fut_dv_46 = client.submit(execute_task, TASKS['mProject_00000078'], [])
    fut_dv_47 = client.submit(execute_task, TASKS['mProject_00000082'], [])
    fut_dv_48 = client.submit(execute_task, TASKS['mDiffFit_00000007'], [fut_dv_0,fut_dv_4,fut_dv_46,fut_dv_47])
    fut_dv_49 = client.submit(execute_task, TASKS['mProject_00000083'], [])
    fut_dv_50 = client.submit(execute_task, TASKS['mDiffFit_00000086'], [fut_dv_0,fut_dv_49])
    fut_dv_51 = client.submit(execute_task, TASKS['mDiffFit_00000008'], [fut_dv_1,fut_dv_2,fut_dv_49])
    fut_dv_52 = client.submit(execute_task, TASKS['mDiffFit_00000077'], [fut_dv_2,fut_dv_46,fut_dv_49])
    fut_dv_53 = client.submit(execute_task, TASKS['mDiffFit_00000081'], [fut_dv_2,fut_dv_47,fut_dv_49])
    fut_dv_54 = client.submit(execute_task, TASKS['mProject_00000090'], [])
    fut_dv_55 = client.submit(execute_task, TASKS['mDiffFit_00000087'], [fut_dv_0,fut_dv_46,fut_dv_47,fut_dv_54])
    fut_dv_56 = client.submit(execute_task, TASKS['mDiffFit_00000089'], [fut_dv_2,fut_dv_54])
    fut_dv_57 = client.submit(execute_task, TASKS['mDiffFit_00000009'], [fut_dv_1,fut_dv_4,fut_dv_54])
    fut_dv_58 = client.submit(execute_task, TASKS['mDiffFit_00000085'], [fut_dv_4,fut_dv_49,fut_dv_54])
    fut_dv_59 = client.submit(execute_task, TASKS['mProject_00000094'], [])
    fut_dv_60 = client.submit(execute_task, TASKS['mDiffFit_00000092'], [fut_dv_4,fut_dv_54,fut_dv_59])
    fut_dv_61 = client.submit(execute_task, TASKS['mDiffFit_00000093'], [fut_dv_2,fut_dv_49,fut_dv_59])
    fut_dv_62 = client.submit(execute_task, TASKS['mDiffFit_00000005'], [fut_dv_0,fut_dv_1,fut_dv_59])
    fut_dv_63 = client.submit(execute_task, TASKS['mDiffFit_00000075'], [fut_dv_1,fut_dv_46,fut_dv_59])
    fut_dv_64 = client.submit(execute_task, TASKS['mDiffFit_00000079'], [fut_dv_1,fut_dv_47,fut_dv_59])
    fut_dv_65 = client.submit(execute_task, TASKS['mConcatFit_00000011'], [fut_dv_62,fut_dv_3,fut_dv_48,fut_dv_51,fut_dv_57,fut_dv_5,fut_dv_63,fut_dv_52,fut_dv_64,fut_dv_53,fut_dv_58,fut_dv_50,fut_dv_55,fut_dv_56,fut_dv_60,fut_dv_61])
    fut_dv_66 = client.submit(execute_task, TASKS['mBgModel_00000012'], [fut_dv_65])
    fut_dv_67 = client.submit(execute_task, TASKS['mBackground_00000013'], [fut_dv_0,fut_dv_66])
    fut_dv_68 = client.submit(execute_task, TASKS['mBackground_00000014'], [fut_dv_1,fut_dv_66])
    fut_dv_69 = client.submit(execute_task, TASKS['mBackground_00000015'], [fut_dv_2,fut_dv_66])
    fut_dv_70 = client.submit(execute_task, TASKS['mBackground_00000016'], [fut_dv_4,fut_dv_66])
    fut_dv_71 = client.submit(execute_task, TASKS['mBackground_00000076'], [fut_dv_66,fut_dv_46])
    fut_dv_72 = client.submit(execute_task, TASKS['mBackground_00000080'], [fut_dv_66,fut_dv_47])
    fut_dv_73 = client.submit(execute_task, TASKS['mBackground_00000084'], [fut_dv_66,fut_dv_49])
    fut_dv_74 = client.submit(execute_task, TASKS['mBackground_00000088'], [fut_dv_66,fut_dv_54])
    fut_dv_75 = client.submit(execute_task, TASKS['mBackground_00000091'], [fut_dv_66,fut_dv_59])
    fut_dv_76 = client.submit(execute_task, TASKS['mImgtbl_00000017'], [fut_dv_67,fut_dv_68,fut_dv_69,fut_dv_70,fut_dv_71,fut_dv_72,fut_dv_73,fut_dv_74,fut_dv_75])
    fut_dv_77 = client.submit(execute_task, TASKS['mAdd_00000018'], [fut_dv_67,fut_dv_68,fut_dv_69,fut_dv_70,fut_dv_76,fut_dv_71,fut_dv_72,fut_dv_73,fut_dv_74,fut_dv_75])
    fut_dv_78 = client.submit(execute_task, TASKS['mViewer_00000019'], [fut_dv_77])
    fut_dv_79 = client.submit(execute_task, TASKS['mProject_00000098'], [])
    fut_dv_80 = client.submit(execute_task, TASKS['mDiffFit_00000095'], [fut_dv_7,fut_dv_79])
    fut_dv_81 = client.submit(execute_task, TASKS['mDiffFit_00000097'], [fut_dv_6,fut_dv_79])
    fut_dv_82 = client.submit(execute_task, TASKS['mDiffFit_00000029'], [fut_dv_9,fut_dv_11,fut_dv_79])
    fut_dv_83 = client.submit(execute_task, TASKS['mDiffFit_00000064'], [fut_dv_11,fut_dv_25,fut_dv_79])
    fut_dv_84 = client.submit(execute_task, TASKS['mDiffFit_00000072'], [fut_dv_11,fut_dv_43,fut_dv_79])
    fut_dv_85 = client.submit(execute_task, TASKS['mConcatFit_00000030'], [fut_dv_8,fut_dv_45,fut_dv_12,fut_dv_10,fut_dv_13,fut_dv_82,fut_dv_83,fut_dv_26,fut_dv_84,fut_dv_44,fut_dv_80,fut_dv_81])
    fut_dv_86 = client.submit(execute_task, TASKS['mBgModel_00000031'], [fut_dv_85])
    fut_dv_87 = client.submit(execute_task, TASKS['mBackground_00000032'], [fut_dv_6,fut_dv_86])
    fut_dv_88 = client.submit(execute_task, TASKS['mBackground_00000033'], [fut_dv_7,fut_dv_86])
    fut_dv_89 = client.submit(execute_task, TASKS['mBackground_00000034'], [fut_dv_9,fut_dv_86])
    fut_dv_90 = client.submit(execute_task, TASKS['mBackground_00000035'], [fut_dv_11,fut_dv_86])
    fut_dv_91 = client.submit(execute_task, TASKS['mBackground_00000063'], [fut_dv_86,fut_dv_25])
    fut_dv_92 = client.submit(execute_task, TASKS['mBackground_00000071'], [fut_dv_86,fut_dv_43])
    fut_dv_93 = client.submit(execute_task, TASKS['mBackground_00000096'], [fut_dv_86,fut_dv_79])
    fut_dv_94 = client.submit(execute_task, TASKS['mImgtbl_00000036'], [fut_dv_87,fut_dv_88,fut_dv_89,fut_dv_90,fut_dv_91,fut_dv_92,fut_dv_93])
    fut_dv_95 = client.submit(execute_task, TASKS['mAdd_00000037'], [fut_dv_87,fut_dv_88,fut_dv_89,fut_dv_90,fut_dv_94,fut_dv_91,fut_dv_92,fut_dv_93])
    fut_dv_96 = client.submit(execute_task, TASKS['mViewer_00000038'], [fut_dv_95])
    fut_dv_97 = client.submit(execute_task, TASKS['mViewer_00000058'], [fut_dv_77,fut_dv_95,fut_dv_41])
    TASKS['mViewer_00000058'] = fut_dv_97.result()
    TASKS['mViewer_00000038'] = fut_dv_96.result()
    TASKS['mAdd_00000037'] = fut_dv_95.result()
    TASKS['mImgtbl_00000036'] = fut_dv_94.result()
    TASKS['mBackground_00000096'] = fut_dv_93.result()
    TASKS['mBackground_00000071'] = fut_dv_92.result()
    TASKS['mBackground_00000063'] = fut_dv_91.result()
    TASKS['mBackground_00000035'] = fut_dv_90.result()
    TASKS['mBackground_00000034'] = fut_dv_89.result()
    TASKS['mBackground_00000033'] = fut_dv_88.result()
    TASKS['mBackground_00000032'] = fut_dv_87.result()
    TASKS['mBgModel_00000031'] = fut_dv_86.result()
    TASKS['mConcatFit_00000030'] = fut_dv_85.result()
    TASKS['mDiffFit_00000072'] = fut_dv_84.result()
    TASKS['mDiffFit_00000064'] = fut_dv_83.result()
    TASKS['mDiffFit_00000029'] = fut_dv_82.result()
    TASKS['mDiffFit_00000097'] = fut_dv_81.result()
    TASKS['mDiffFit_00000095'] = fut_dv_80.result()
    TASKS['mProject_00000098'] = fut_dv_79.result()
    TASKS['mViewer_00000019'] = fut_dv_78.result()
    TASKS['mAdd_00000018'] = fut_dv_77.result()
    TASKS['mImgtbl_00000017'] = fut_dv_76.result()
    TASKS['mBackground_00000091'] = fut_dv_75.result()
    TASKS['mBackground_00000088'] = fut_dv_74.result()
    TASKS['mBackground_00000084'] = fut_dv_73.result()
    TASKS['mBackground_00000080'] = fut_dv_72.result()
    TASKS['mBackground_00000076'] = fut_dv_71.result()
    TASKS['mBackground_00000016'] = fut_dv_70.result()
    TASKS['mBackground_00000015'] = fut_dv_69.result()
    TASKS['mBackground_00000014'] = fut_dv_68.result()
    TASKS['mBackground_00000013'] = fut_dv_67.result()
    TASKS['mBgModel_00000012'] = fut_dv_66.result()
    TASKS['mConcatFit_00000011'] = fut_dv_65.result()
    TASKS['mDiffFit_00000079'] = fut_dv_64.result()
    TASKS['mDiffFit_00000075'] = fut_dv_63.result()
    TASKS['mDiffFit_00000005'] = fut_dv_62.result()
    TASKS['mDiffFit_00000093'] = fut_dv_61.result()
    TASKS['mDiffFit_00000092'] = fut_dv_60.result()
    TASKS['mProject_00000094'] = fut_dv_59.result()
    TASKS['mDiffFit_00000085'] = fut_dv_58.result()
    TASKS['mDiffFit_00000009'] = fut_dv_57.result()
    TASKS['mDiffFit_00000089'] = fut_dv_56.result()
    TASKS['mDiffFit_00000087'] = fut_dv_55.result()
    TASKS['mProject_00000090'] = fut_dv_54.result()
    TASKS['mDiffFit_00000081'] = fut_dv_53.result()
    TASKS['mDiffFit_00000077'] = fut_dv_52.result()
    TASKS['mDiffFit_00000008'] = fut_dv_51.result()
    TASKS['mDiffFit_00000086'] = fut_dv_50.result()
    TASKS['mProject_00000083'] = fut_dv_49.result()
    TASKS['mDiffFit_00000007'] = fut_dv_48.result()
    TASKS['mProject_00000082'] = fut_dv_47.result()
    TASKS['mProject_00000078'] = fut_dv_46.result()
    TASKS['mDiffFit_00000025'] = fut_dv_45.result()
    TASKS['mDiffFit_00000074'] = fut_dv_44.result()
    TASKS['mProject_00000073'] = fut_dv_43.result()
    TASKS['mViewer_00000057'] = fut_dv_42.result()
    TASKS['mAdd_00000056'] = fut_dv_41.result()
    TASKS['mImgtbl_00000055'] = fut_dv_40.result()
    TASKS['mBackground_00000069'] = fut_dv_39.result()
    TASKS['mBackground_00000060'] = fut_dv_38.result()
    TASKS['mBackground_00000054'] = fut_dv_37.result()
    TASKS['mBackground_00000053'] = fut_dv_36.result()
    TASKS['mBackground_00000052'] = fut_dv_35.result()
    TASKS['mBackground_00000051'] = fut_dv_34.result()
    TASKS['mBgModel_00000050'] = fut_dv_33.result()
    TASKS['mConcatFit_00000049'] = fut_dv_32.result()
    TASKS['mDiffFit_00000062'] = fut_dv_31.result()
    TASKS['mDiffFit_00000068'] = fut_dv_30.result()
    TASKS['mDiffFit_00000044'] = fut_dv_29.result()
    TASKS['mDiffFit_00000070'] = fut_dv_28.result()
    TASKS['mProject_00000067'] = fut_dv_27.result()
    TASKS['mDiffFit_00000066'] = fut_dv_26.result()
    TASKS['mProject_00000065'] = fut_dv_25.result()
    TASKS['mDiffFit_00000046'] = fut_dv_24.result()
    TASKS['mDiffFit_00000059'] = fut_dv_23.result()
    TASKS['mProject_00000061'] = fut_dv_22.result()
    TASKS['mDiffFit_00000048'] = fut_dv_21.result()
    TASKS['mDiffFit_00000047'] = fut_dv_20.result()
    TASKS['mDiffFit_00000045'] = fut_dv_19.result()
    TASKS['mProject_00000042'] = fut_dv_18.result()
    TASKS['mProject_00000041'] = fut_dv_17.result()
    TASKS['mDiffFit_00000043'] = fut_dv_16.result()
    TASKS['mProject_00000040'] = fut_dv_15.result()
    TASKS['mProject_00000039'] = fut_dv_14.result()
    TASKS['mDiffFit_00000028'] = fut_dv_13.result()
    TASKS['mDiffFit_00000026'] = fut_dv_12.result()
    TASKS['mProject_00000023'] = fut_dv_11.result()
    TASKS['mDiffFit_00000027'] = fut_dv_10.result()
    TASKS['mProject_00000022'] = fut_dv_9.result()
    TASKS['mDiffFit_00000024'] = fut_dv_8.result()
    TASKS['mProject_00000021'] = fut_dv_7.result()
    TASKS['mProject_00000020'] = fut_dv_6.result()
    TASKS['mDiffFit_00000010'] = fut_dv_5.result()
    TASKS['mProject_00000004'] = fut_dv_4.result()
    TASKS['mDiffFit_00000006'] = fut_dv_3.result()
    TASKS['mProject_00000003'] = fut_dv_2.result()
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
