cwlVersion: v1.2
id: main
class: Workflow
requirements:
  MultipleInputFeatureRequirement: {}
  StepInputExpressionRequirement: {}
  InlineJavascriptRequirement: {}


inputs:
  mProject_00000001_input:
    type: File[]
  mProject_00000002_input:
    type: File[]
  mProject_00000003_input:
    type: File[]
  mProject_00000004_input:
    type: File[]
  mProject_00000005_input:
    type: File[]
  mProject_00000006_input:
    type: File[]
  mProject_00000007_input:
    type: File[]
  mProject_00000008_input:
    type: File[]
  mProject_00000009_input:
    type: File[]
  mProject_00000060_input:
    type: File[]
  mProject_00000061_input:
    type: File[]
  mProject_00000062_input:
    type: File[]
  mProject_00000063_input:
    type: File[]
  mProject_00000064_input:
    type: File[]
  mProject_00000065_input:
    type: File[]
  mProject_00000066_input:
    type: File[]
  mProject_00000067_input:
    type: File[]
  mProject_00000068_input:
    type: File[]
  mProject_00000119_input:
    type: File[]
  mProject_00000120_input:
    type: File[]
  mProject_00000121_input:
    type: File[]
  mProject_00000122_input:
    type: File[]
  mProject_00000123_input:
    type: File[]
  mProject_00000124_input:
    type: File[]
  mProject_00000125_input:
    type: File[]
  mProject_00000126_input:
    type: File[]
  mProject_00000127_input:
    type: File[]
  mProject_00000179_input:
    type: File[]
  mProject_00000192_input:
    type: File[]
  mProject_00000197_input:
    type: File[]
  mProject_00000206_input:
    type: File[]
  mProject_00000219_input:
    type: File[]
  mProject_00000232_input:
    type: File[]
  mProject_00000245_input:
    type: File[]
  mProject_00000257_input:
    type: File[]
  mProject_00000258_input:
    type: File[]
  mProject_00000268_input:
    type: File[]
  mProject_00000269_input:
    type: File[]
  mProject_00000270_input:
    type: File[]
  mProject_00000271_input:
    type: File[]
  mProject_00000276_input:
    type: File[]
  mProject_00000291_input:
    type: File[]
  mProject_00000304_input:
    type: File[]
  mProject_00000316_input:
    type: File[]
  mProject_00000317_input:
    type: File[]
  mProject_00000327_input:
    type: File[]
  mProject_00000328_input:
    type: File[]
  mProject_00000329_input:
    type: File[]
  mProject_00000330_input:
    type: File[]
  mProject_00000335_input:
    type: File[]
  mProject_00000346_input:
    type: File[]
  mProject_00000358_input:
    type: File[]
  mProject_00000367_input:
    type: File[]
  mProject_00000370_input:
    type: File[]
  mProject_00000373_input:
    type: File[]
  mProject_00000374_input:
    type: File[]
  mProject_00000379_input:
    type: File[]
  mProject_00000380_input:
    type: File[]
  mProject_00000407_input:
    type: File[]
  mProject_00000409_input:
    type: File[]
  mProject_00000416_input:
    type: File[]
  mProject_00000427_input:
    type: File[]
  mProject_00000440_input:
    type: File[]
  mProject_00000452_input:
    type: File[]
  mProject_00000453_input:
    type: File[]
  mProject_00000463_input:
    type: File[]
  mProject_00000464_input:
    type: File[]
  mProject_00000465_input:
    type: File[]
  mProject_00000466_input:
    type: File[]
  mProject_00000471_input:
    type: File[]
  mProject_00000480_input:
    type: File[]
  mProject_00000492_input:
    type: File[]

outputs:
  data_folder:
    type: Directory
    outputSource: compile_output_files/out
  log_folder:
    type: Directory
    outputSource: compile_log_files/out

steps:
  mProject_00000001:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000001_input
      command: {default: "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 26455026}' --input-files '[\"workflow_infile_0001\"]'"}
      step_name:
        valueFrom: "mProject_00000001"
      output_filenames: {default: ['mProject_00000001_outfile_0001']}
    out: [out, err, output_files]

  mProject_00000002:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000002_input
      command: {default: "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 26455026}' --input-files '[\"workflow_infile_0002\"]'"}
      step_name:
        valueFrom: "mProject_00000002"
      output_filenames: {default: ['mProject_00000002_outfile_0002']}
    out: [out, err, output_files]

  mProject_00000003:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000003_input
      command: {default: "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 26455026}' --input-files '[\"workflow_infile_0003\"]'"}
      step_name:
        valueFrom: "mProject_00000003"
      output_filenames: {default: ['mProject_00000003_outfile_0003']}
    out: [out, err, output_files]

  mProject_00000004:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000004_input
      command: {default: "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 26455026}' --input-files '[\"workflow_infile_0004\"]'"}
      step_name:
        valueFrom: "mProject_00000004"
      output_filenames: {default: ['mProject_00000004_outfile_0004']}
    out: [out, err, output_files]

  mProject_00000005:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000005_input
      command: {default: "wfbench --name mProject_00000005 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000005_outfile_0005\": 26455026}' --input-files '[\"workflow_infile_0005\"]'"}
      step_name:
        valueFrom: "mProject_00000005"
      output_filenames: {default: ['mProject_00000005_outfile_0005']}
    out: [out, err, output_files]

  mProject_00000006:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000006_input
      command: {default: "wfbench --name mProject_00000006 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000006_outfile_0006\": 26455026}' --input-files '[\"workflow_infile_0006\"]'"}
      step_name:
        valueFrom: "mProject_00000006"
      output_filenames: {default: ['mProject_00000006_outfile_0006']}
    out: [out, err, output_files]

  mProject_00000007:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000007_input
      command: {default: "wfbench --name mProject_00000007 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000007_outfile_0007\": 26455026}' --input-files '[\"workflow_infile_0007\"]'"}
      step_name:
        valueFrom: "mProject_00000007"
      output_filenames: {default: ['mProject_00000007_outfile_0007']}
    out: [out, err, output_files]

  mProject_00000008:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000008_input
      command: {default: "wfbench --name mProject_00000008 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000008_outfile_0008\": 26455026}' --input-files '[\"workflow_infile_0008\"]'"}
      step_name:
        valueFrom: "mProject_00000008"
      output_filenames: {default: ['mProject_00000008_outfile_0008']}
    out: [out, err, output_files]

  mProject_00000009:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000009_input
      command: {default: "wfbench --name mProject_00000009 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000009_outfile_0009\": 26455026}' --input-files '[\"workflow_infile_0009\"]'"}
      step_name:
        valueFrom: "mProject_00000009"
      output_filenames: {default: ['mProject_00000009_outfile_0009']}
    out: [out, err, output_files]

  mProject_00000060:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000060_input
      command: {default: "wfbench --name mProject_00000060 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000060_outfile_0060\": 26455026}' --input-files '[\"workflow_infile_0010\"]'"}
      step_name:
        valueFrom: "mProject_00000060"
      output_filenames: {default: ['mProject_00000060_outfile_0060']}
    out: [out, err, output_files]

  mProject_00000061:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000061_input
      command: {default: "wfbench --name mProject_00000061 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000061_outfile_0061\": 26455026}' --input-files '[\"workflow_infile_0011\"]'"}
      step_name:
        valueFrom: "mProject_00000061"
      output_filenames: {default: ['mProject_00000061_outfile_0061']}
    out: [out, err, output_files]

  mProject_00000062:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000062_input
      command: {default: "wfbench --name mProject_00000062 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000062_outfile_0062\": 26455026}' --input-files '[\"workflow_infile_0012\"]'"}
      step_name:
        valueFrom: "mProject_00000062"
      output_filenames: {default: ['mProject_00000062_outfile_0062']}
    out: [out, err, output_files]

  mProject_00000063:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000063_input
      command: {default: "wfbench --name mProject_00000063 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000063_outfile_0063\": 26455026}' --input-files '[\"workflow_infile_0013\"]'"}
      step_name:
        valueFrom: "mProject_00000063"
      output_filenames: {default: ['mProject_00000063_outfile_0063']}
    out: [out, err, output_files]

  mProject_00000064:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000064_input
      command: {default: "wfbench --name mProject_00000064 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000064_outfile_0064\": 26455026}' --input-files '[\"workflow_infile_0014\"]'"}
      step_name:
        valueFrom: "mProject_00000064"
      output_filenames: {default: ['mProject_00000064_outfile_0064']}
    out: [out, err, output_files]

  mProject_00000065:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000065_input
      command: {default: "wfbench --name mProject_00000065 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000065_outfile_0065\": 26455026}' --input-files '[\"workflow_infile_0015\"]'"}
      step_name:
        valueFrom: "mProject_00000065"
      output_filenames: {default: ['mProject_00000065_outfile_0065']}
    out: [out, err, output_files]

  mProject_00000066:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000066_input
      command: {default: "wfbench --name mProject_00000066 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000066_outfile_0066\": 26455026}' --input-files '[\"workflow_infile_0016\"]'"}
      step_name:
        valueFrom: "mProject_00000066"
      output_filenames: {default: ['mProject_00000066_outfile_0066']}
    out: [out, err, output_files]

  mProject_00000067:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000067_input
      command: {default: "wfbench --name mProject_00000067 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000067_outfile_0067\": 26455026}' --input-files '[\"workflow_infile_0017\"]'"}
      step_name:
        valueFrom: "mProject_00000067"
      output_filenames: {default: ['mProject_00000067_outfile_0067']}
    out: [out, err, output_files]

  mProject_00000068:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000068_input
      command: {default: "wfbench --name mProject_00000068 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000068_outfile_0068\": 26455026}' --input-files '[\"workflow_infile_0018\"]'"}
      step_name:
        valueFrom: "mProject_00000068"
      output_filenames: {default: ['mProject_00000068_outfile_0068']}
    out: [out, err, output_files]

  mProject_00000119:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000119_input
      command: {default: "wfbench --name mProject_00000119 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000119_outfile_0119\": 26455026}' --input-files '[\"workflow_infile_0019\"]'"}
      step_name:
        valueFrom: "mProject_00000119"
      output_filenames: {default: ['mProject_00000119_outfile_0119']}
    out: [out, err, output_files]

  mProject_00000120:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000120_input
      command: {default: "wfbench --name mProject_00000120 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000120_outfile_0120\": 26455026}' --input-files '[\"workflow_infile_0020\"]'"}
      step_name:
        valueFrom: "mProject_00000120"
      output_filenames: {default: ['mProject_00000120_outfile_0120']}
    out: [out, err, output_files]

  mProject_00000121:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000121_input
      command: {default: "wfbench --name mProject_00000121 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000121_outfile_0121\": 26455026}' --input-files '[\"workflow_infile_0021\"]'"}
      step_name:
        valueFrom: "mProject_00000121"
      output_filenames: {default: ['mProject_00000121_outfile_0121']}
    out: [out, err, output_files]

  mProject_00000122:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000122_input
      command: {default: "wfbench --name mProject_00000122 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000122_outfile_0122\": 26455026}' --input-files '[\"workflow_infile_0022\"]'"}
      step_name:
        valueFrom: "mProject_00000122"
      output_filenames: {default: ['mProject_00000122_outfile_0122']}
    out: [out, err, output_files]

  mProject_00000123:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000123_input
      command: {default: "wfbench --name mProject_00000123 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000123_outfile_0123\": 26455026}' --input-files '[\"workflow_infile_0023\"]'"}
      step_name:
        valueFrom: "mProject_00000123"
      output_filenames: {default: ['mProject_00000123_outfile_0123']}
    out: [out, err, output_files]

  mProject_00000124:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000124_input
      command: {default: "wfbench --name mProject_00000124 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000124_outfile_0124\": 26455026}' --input-files '[\"workflow_infile_0024\"]'"}
      step_name:
        valueFrom: "mProject_00000124"
      output_filenames: {default: ['mProject_00000124_outfile_0124']}
    out: [out, err, output_files]

  mProject_00000125:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000125_input
      command: {default: "wfbench --name mProject_00000125 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000125_outfile_0125\": 26455026}' --input-files '[\"workflow_infile_0025\"]'"}
      step_name:
        valueFrom: "mProject_00000125"
      output_filenames: {default: ['mProject_00000125_outfile_0125']}
    out: [out, err, output_files]

  mProject_00000126:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000126_input
      command: {default: "wfbench --name mProject_00000126 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000126_outfile_0126\": 26455026}' --input-files '[\"workflow_infile_0026\"]'"}
      step_name:
        valueFrom: "mProject_00000126"
      output_filenames: {default: ['mProject_00000126_outfile_0126']}
    out: [out, err, output_files]

  mProject_00000127:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000127_input
      command: {default: "wfbench --name mProject_00000127 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000127_outfile_0127\": 26455026}' --input-files '[\"workflow_infile_0027\"]'"}
      step_name:
        valueFrom: "mProject_00000127"
      output_filenames: {default: ['mProject_00000127_outfile_0127']}
    out: [out, err, output_files]

  mProject_00000179:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000179_input
      command: {default: "wfbench --name mProject_00000179 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000179_outfile_0179\": 26455026}' --input-files '[\"workflow_infile_0028\"]'"}
      step_name:
        valueFrom: "mProject_00000179"
      output_filenames: {default: ['mProject_00000179_outfile_0179']}
    out: [out, err, output_files]

  mProject_00000192:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000192_input
      command: {default: "wfbench --name mProject_00000192 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000192_outfile_0192\": 26455026}' --input-files '[\"workflow_infile_0029\"]'"}
      step_name:
        valueFrom: "mProject_00000192"
      output_filenames: {default: ['mProject_00000192_outfile_0192']}
    out: [out, err, output_files]

  mProject_00000197:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000197_input
      command: {default: "wfbench --name mProject_00000197 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000197_outfile_0197\": 26455026}' --input-files '[\"workflow_infile_0030\"]'"}
      step_name:
        valueFrom: "mProject_00000197"
      output_filenames: {default: ['mProject_00000197_outfile_0197']}
    out: [out, err, output_files]

  mProject_00000206:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000206_input
      command: {default: "wfbench --name mProject_00000206 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000206_outfile_0206\": 26455026}' --input-files '[\"workflow_infile_0031\"]'"}
      step_name:
        valueFrom: "mProject_00000206"
      output_filenames: {default: ['mProject_00000206_outfile_0206']}
    out: [out, err, output_files]

  mProject_00000219:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000219_input
      command: {default: "wfbench --name mProject_00000219 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000219_outfile_0219\": 26455026}' --input-files '[\"workflow_infile_0032\"]'"}
      step_name:
        valueFrom: "mProject_00000219"
      output_filenames: {default: ['mProject_00000219_outfile_0219']}
    out: [out, err, output_files]

  mProject_00000232:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000232_input
      command: {default: "wfbench --name mProject_00000232 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000232_outfile_0232\": 26455026}' --input-files '[\"workflow_infile_0033\"]'"}
      step_name:
        valueFrom: "mProject_00000232"
      output_filenames: {default: ['mProject_00000232_outfile_0232']}
    out: [out, err, output_files]

  mProject_00000245:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000245_input
      command: {default: "wfbench --name mProject_00000245 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000245_outfile_0245\": 26455026}' --input-files '[\"workflow_infile_0034\"]'"}
      step_name:
        valueFrom: "mProject_00000245"
      output_filenames: {default: ['mProject_00000245_outfile_0245']}
    out: [out, err, output_files]

  mProject_00000257:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000257_input
      command: {default: "wfbench --name mProject_00000257 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000257_outfile_0257\": 26455026}' --input-files '[\"workflow_infile_0035\"]'"}
      step_name:
        valueFrom: "mProject_00000257"
      output_filenames: {default: ['mProject_00000257_outfile_0257']}
    out: [out, err, output_files]

  mProject_00000258:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000258_input
      command: {default: "wfbench --name mProject_00000258 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000258_outfile_0258\": 26455026}' --input-files '[\"workflow_infile_0036\"]'"}
      step_name:
        valueFrom: "mProject_00000258"
      output_filenames: {default: ['mProject_00000258_outfile_0258']}
    out: [out, err, output_files]

  mProject_00000268:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000268_input
      command: {default: "wfbench --name mProject_00000268 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000268_outfile_0268\": 26455026}' --input-files '[\"workflow_infile_0037\"]'"}
      step_name:
        valueFrom: "mProject_00000268"
      output_filenames: {default: ['mProject_00000268_outfile_0268']}
    out: [out, err, output_files]

  mProject_00000269:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000269_input
      command: {default: "wfbench --name mProject_00000269 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000269_outfile_0269\": 26455026}' --input-files '[\"workflow_infile_0038\"]'"}
      step_name:
        valueFrom: "mProject_00000269"
      output_filenames: {default: ['mProject_00000269_outfile_0269']}
    out: [out, err, output_files]

  mProject_00000270:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000270_input
      command: {default: "wfbench --name mProject_00000270 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000270_outfile_0270\": 26455026}' --input-files '[\"workflow_infile_0039\"]'"}
      step_name:
        valueFrom: "mProject_00000270"
      output_filenames: {default: ['mProject_00000270_outfile_0270']}
    out: [out, err, output_files]

  mProject_00000271:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000271_input
      command: {default: "wfbench --name mProject_00000271 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000271_outfile_0271\": 26455026}' --input-files '[\"workflow_infile_0040\"]'"}
      step_name:
        valueFrom: "mProject_00000271"
      output_filenames: {default: ['mProject_00000271_outfile_0271']}
    out: [out, err, output_files]

  mProject_00000276:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000276_input
      command: {default: "wfbench --name mProject_00000276 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000276_outfile_0276\": 26455026}' --input-files '[\"workflow_infile_0041\"]'"}
      step_name:
        valueFrom: "mProject_00000276"
      output_filenames: {default: ['mProject_00000276_outfile_0276']}
    out: [out, err, output_files]

  mProject_00000291:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000291_input
      command: {default: "wfbench --name mProject_00000291 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000291_outfile_0291\": 26455026}' --input-files '[\"workflow_infile_0042\"]'"}
      step_name:
        valueFrom: "mProject_00000291"
      output_filenames: {default: ['mProject_00000291_outfile_0291']}
    out: [out, err, output_files]

  mProject_00000304:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000304_input
      command: {default: "wfbench --name mProject_00000304 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000304_outfile_0304\": 26455026}' --input-files '[\"workflow_infile_0043\"]'"}
      step_name:
        valueFrom: "mProject_00000304"
      output_filenames: {default: ['mProject_00000304_outfile_0304']}
    out: [out, err, output_files]

  mProject_00000316:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000316_input
      command: {default: "wfbench --name mProject_00000316 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000316_outfile_0316\": 26455026}' --input-files '[\"workflow_infile_0044\"]'"}
      step_name:
        valueFrom: "mProject_00000316"
      output_filenames: {default: ['mProject_00000316_outfile_0316']}
    out: [out, err, output_files]

  mProject_00000317:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000317_input
      command: {default: "wfbench --name mProject_00000317 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000317_outfile_0317\": 26455026}' --input-files '[\"workflow_infile_0045\"]'"}
      step_name:
        valueFrom: "mProject_00000317"
      output_filenames: {default: ['mProject_00000317_outfile_0317']}
    out: [out, err, output_files]

  mProject_00000327:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000327_input
      command: {default: "wfbench --name mProject_00000327 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000327_outfile_0327\": 26455026}' --input-files '[\"workflow_infile_0046\"]'"}
      step_name:
        valueFrom: "mProject_00000327"
      output_filenames: {default: ['mProject_00000327_outfile_0327']}
    out: [out, err, output_files]

  mProject_00000328:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000328_input
      command: {default: "wfbench --name mProject_00000328 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000328_outfile_0328\": 26455026}' --input-files '[\"workflow_infile_0047\"]'"}
      step_name:
        valueFrom: "mProject_00000328"
      output_filenames: {default: ['mProject_00000328_outfile_0328']}
    out: [out, err, output_files]

  mProject_00000329:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000329_input
      command: {default: "wfbench --name mProject_00000329 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000329_outfile_0329\": 26455026}' --input-files '[\"workflow_infile_0048\"]'"}
      step_name:
        valueFrom: "mProject_00000329"
      output_filenames: {default: ['mProject_00000329_outfile_0329']}
    out: [out, err, output_files]

  mProject_00000330:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000330_input
      command: {default: "wfbench --name mProject_00000330 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000330_outfile_0330\": 26455026}' --input-files '[\"workflow_infile_0049\"]'"}
      step_name:
        valueFrom: "mProject_00000330"
      output_filenames: {default: ['mProject_00000330_outfile_0330']}
    out: [out, err, output_files]

  mProject_00000335:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000335_input
      command: {default: "wfbench --name mProject_00000335 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000335_outfile_0335\": 26455026}' --input-files '[\"workflow_infile_0050\"]'"}
      step_name:
        valueFrom: "mProject_00000335"
      output_filenames: {default: ['mProject_00000335_outfile_0335']}
    out: [out, err, output_files]

  mProject_00000346:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000346_input
      command: {default: "wfbench --name mProject_00000346 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000346_outfile_0346\": 26455026}' --input-files '[\"workflow_infile_0051\"]'"}
      step_name:
        valueFrom: "mProject_00000346"
      output_filenames: {default: ['mProject_00000346_outfile_0346']}
    out: [out, err, output_files]

  mProject_00000358:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000358_input
      command: {default: "wfbench --name mProject_00000358 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000358_outfile_0358\": 26455026}' --input-files '[\"workflow_infile_0052\"]'"}
      step_name:
        valueFrom: "mProject_00000358"
      output_filenames: {default: ['mProject_00000358_outfile_0358']}
    out: [out, err, output_files]

  mProject_00000367:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000367_input
      command: {default: "wfbench --name mProject_00000367 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000367_outfile_0367\": 26455026}' --input-files '[\"workflow_infile_0053\"]'"}
      step_name:
        valueFrom: "mProject_00000367"
      output_filenames: {default: ['mProject_00000367_outfile_0367']}
    out: [out, err, output_files]

  mProject_00000370:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000370_input
      command: {default: "wfbench --name mProject_00000370 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000370_outfile_0370\": 26455026}' --input-files '[\"workflow_infile_0054\"]'"}
      step_name:
        valueFrom: "mProject_00000370"
      output_filenames: {default: ['mProject_00000370_outfile_0370']}
    out: [out, err, output_files]

  mProject_00000373:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000373_input
      command: {default: "wfbench --name mProject_00000373 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000373_outfile_0373\": 26455026}' --input-files '[\"workflow_infile_0055\"]'"}
      step_name:
        valueFrom: "mProject_00000373"
      output_filenames: {default: ['mProject_00000373_outfile_0373']}
    out: [out, err, output_files]

  mProject_00000374:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000374_input
      command: {default: "wfbench --name mProject_00000374 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000374_outfile_0374\": 26455026}' --input-files '[\"workflow_infile_0056\"]'"}
      step_name:
        valueFrom: "mProject_00000374"
      output_filenames: {default: ['mProject_00000374_outfile_0374']}
    out: [out, err, output_files]

  mProject_00000379:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000379_input
      command: {default: "wfbench --name mProject_00000379 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000379_outfile_0379\": 26455026}' --input-files '[\"workflow_infile_0057\"]'"}
      step_name:
        valueFrom: "mProject_00000379"
      output_filenames: {default: ['mProject_00000379_outfile_0379']}
    out: [out, err, output_files]

  mProject_00000380:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000380_input
      command: {default: "wfbench --name mProject_00000380 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000380_outfile_0380\": 26455026}' --input-files '[\"workflow_infile_0058\"]'"}
      step_name:
        valueFrom: "mProject_00000380"
      output_filenames: {default: ['mProject_00000380_outfile_0380']}
    out: [out, err, output_files]

  mProject_00000407:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000407_input
      command: {default: "wfbench --name mProject_00000407 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000407_outfile_0407\": 26455026}' --input-files '[\"workflow_infile_0059\"]'"}
      step_name:
        valueFrom: "mProject_00000407"
      output_filenames: {default: ['mProject_00000407_outfile_0407']}
    out: [out, err, output_files]

  mProject_00000409:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000409_input
      command: {default: "wfbench --name mProject_00000409 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000409_outfile_0409\": 26455026}' --input-files '[\"workflow_infile_0060\"]'"}
      step_name:
        valueFrom: "mProject_00000409"
      output_filenames: {default: ['mProject_00000409_outfile_0409']}
    out: [out, err, output_files]

  mProject_00000416:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000416_input
      command: {default: "wfbench --name mProject_00000416 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000416_outfile_0416\": 26455026}' --input-files '[\"workflow_infile_0061\"]'"}
      step_name:
        valueFrom: "mProject_00000416"
      output_filenames: {default: ['mProject_00000416_outfile_0416']}
    out: [out, err, output_files]

  mProject_00000427:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000427_input
      command: {default: "wfbench --name mProject_00000427 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000427_outfile_0427\": 26455026}' --input-files '[\"workflow_infile_0062\"]'"}
      step_name:
        valueFrom: "mProject_00000427"
      output_filenames: {default: ['mProject_00000427_outfile_0427']}
    out: [out, err, output_files]

  mProject_00000440:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000440_input
      command: {default: "wfbench --name mProject_00000440 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000440_outfile_0440\": 26455026}' --input-files '[\"workflow_infile_0063\"]'"}
      step_name:
        valueFrom: "mProject_00000440"
      output_filenames: {default: ['mProject_00000440_outfile_0440']}
    out: [out, err, output_files]

  mProject_00000452:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000452_input
      command: {default: "wfbench --name mProject_00000452 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000452_outfile_0452\": 26455026}' --input-files '[\"workflow_infile_0064\"]'"}
      step_name:
        valueFrom: "mProject_00000452"
      output_filenames: {default: ['mProject_00000452_outfile_0452']}
    out: [out, err, output_files]

  mProject_00000453:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000453_input
      command: {default: "wfbench --name mProject_00000453 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000453_outfile_0453\": 26455026}' --input-files '[\"workflow_infile_0065\"]'"}
      step_name:
        valueFrom: "mProject_00000453"
      output_filenames: {default: ['mProject_00000453_outfile_0453']}
    out: [out, err, output_files]

  mProject_00000463:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000463_input
      command: {default: "wfbench --name mProject_00000463 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000463_outfile_0463\": 26455026}' --input-files '[\"workflow_infile_0066\"]'"}
      step_name:
        valueFrom: "mProject_00000463"
      output_filenames: {default: ['mProject_00000463_outfile_0463']}
    out: [out, err, output_files]

  mProject_00000464:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000464_input
      command: {default: "wfbench --name mProject_00000464 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000464_outfile_0464\": 26455026}' --input-files '[\"workflow_infile_0067\"]'"}
      step_name:
        valueFrom: "mProject_00000464"
      output_filenames: {default: ['mProject_00000464_outfile_0464']}
    out: [out, err, output_files]

  mProject_00000465:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000465_input
      command: {default: "wfbench --name mProject_00000465 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000465_outfile_0465\": 26455026}' --input-files '[\"workflow_infile_0068\"]'"}
      step_name:
        valueFrom: "mProject_00000465"
      output_filenames: {default: ['mProject_00000465_outfile_0465']}
    out: [out, err, output_files]

  mProject_00000466:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000466_input
      command: {default: "wfbench --name mProject_00000466 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000466_outfile_0466\": 26455026}' --input-files '[\"workflow_infile_0069\"]'"}
      step_name:
        valueFrom: "mProject_00000466"
      output_filenames: {default: ['mProject_00000466_outfile_0466']}
    out: [out, err, output_files]

  mProject_00000471:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000471_input
      command: {default: "wfbench --name mProject_00000471 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000471_outfile_0471\": 26455026}' --input-files '[\"workflow_infile_0070\"]'"}
      step_name:
        valueFrom: "mProject_00000471"
      output_filenames: {default: ['mProject_00000471_outfile_0471']}
    out: [out, err, output_files]

  mProject_00000480:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000480_input
      command: {default: "wfbench --name mProject_00000480 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000480_outfile_0480\": 26455026}' --input-files '[\"workflow_infile_0071\"]'"}
      step_name:
        valueFrom: "mProject_00000480"
      output_filenames: {default: ['mProject_00000480_outfile_0480']}
    out: [out, err, output_files]

  mProject_00000492:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000492_input
      command: {default: "wfbench --name mProject_00000492 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000492_outfile_0492\": 26455026}' --input-files '[\"workflow_infile_0072\"]'"}
      step_name:
        valueFrom: "mProject_00000492"
      output_filenames: {default: ['mProject_00000492_outfile_0492']}
    out: [out, err, output_files]

  mDiffFit_00000010:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000002/output_files
      command: {default: "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000010"
      output_filenames: {default: ['mDiffFit_00000010_outfile_0010']}
    out: [out, err, output_files]

  mDiffFit_00000011:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000011 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000011_outfile_0011\": 26455026}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000011"
      output_filenames: {default: ['mDiffFit_00000011_outfile_0011']}
    out: [out, err, output_files]

  mDiffFit_00000012:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000012 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000012_outfile_0012\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000012"
      output_filenames: {default: ['mDiffFit_00000012_outfile_0012']}
    out: [out, err, output_files]

  mDiffFit_00000013:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000013 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000013_outfile_0013\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000013"
      output_filenames: {default: ['mDiffFit_00000013_outfile_0013']}
    out: [out, err, output_files]

  mDiffFit_00000014:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000014 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000014_outfile_0014\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000014"
      output_filenames: {default: ['mDiffFit_00000014_outfile_0014']}
    out: [out, err, output_files]

  mDiffFit_00000015:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000015 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000015_outfile_0015\": 26455026}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000015"
      output_filenames: {default: ['mDiffFit_00000015_outfile_0015']}
    out: [out, err, output_files]

  mDiffFit_00000016:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000016 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000016_outfile_0016\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000016"
      output_filenames: {default: ['mDiffFit_00000016_outfile_0016']}
    out: [out, err, output_files]

  mDiffFit_00000017:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000009/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000017 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000017_outfile_0017\": 26455026}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000001_outfile_0001\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000017"
      output_filenames: {default: ['mDiffFit_00000017_outfile_0017']}
    out: [out, err, output_files]

  mDiffFit_00000191:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000192/output_files
          - mProject_00000373/output_files
      command: {default: "wfbench --name mDiffFit_00000191 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000191_outfile_0191\": 26455026}' --input-files '[\"mProject_00000192_outfile_0192\", \"mProject_00000001_outfile_0001\", \"mProject_00000373_outfile_0373\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000191"
      output_filenames: {default: ['mDiffFit_00000191_outfile_0191']}
    out: [out, err, output_files]

  mDiffFit_00000491:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000491 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000491_outfile_0491\": 26455026}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000491"
      output_filenames: {default: ['mDiffFit_00000491_outfile_0491']}
    out: [out, err, output_files]

  mDiffFit_00000018:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000018 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000018_outfile_0018\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000018"
      output_filenames: {default: ['mDiffFit_00000018_outfile_0018']}
    out: [out, err, output_files]

  mDiffFit_00000019:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000019 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000019_outfile_0019\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000019"
      output_filenames: {default: ['mDiffFit_00000019_outfile_0019']}
    out: [out, err, output_files]

  mDiffFit_00000020:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000020 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000020_outfile_0020\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000020"
      output_filenames: {default: ['mDiffFit_00000020_outfile_0020']}
    out: [out, err, output_files]

  mDiffFit_00000021:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000021 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000021_outfile_0021\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000021"
      output_filenames: {default: ['mDiffFit_00000021_outfile_0021']}
    out: [out, err, output_files]

  mDiffFit_00000022:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000022 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000022_outfile_0022\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000022"
      output_filenames: {default: ['mDiffFit_00000022_outfile_0022']}
    out: [out, err, output_files]

  mDiffFit_00000023:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000023 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000023_outfile_0023\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000008_outfile_0008\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000023"
      output_filenames: {default: ['mDiffFit_00000023_outfile_0023']}
    out: [out, err, output_files]

  mDiffFit_00000024:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000024 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000024_outfile_0024\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000024"
      output_filenames: {default: ['mDiffFit_00000024_outfile_0024']}
    out: [out, err, output_files]

  mDiffFit_00000195:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000192/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000195 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000195_outfile_0195\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000192_outfile_0192\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000195"
      output_filenames: {default: ['mDiffFit_00000195_outfile_0195']}
    out: [out, err, output_files]

  mDiffFit_00000411:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000411 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000411_outfile_0411\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000411"
      output_filenames: {default: ['mDiffFit_00000411_outfile_0411']}
    out: [out, err, output_files]

  mDiffFit_00000495:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000495 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000495_outfile_0495\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000495"
      output_filenames: {default: ['mDiffFit_00000495_outfile_0495']}
    out: [out, err, output_files]

  mDiffFit_00000025:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000025 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000025_outfile_0025\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000025"
      output_filenames: {default: ['mDiffFit_00000025_outfile_0025']}
    out: [out, err, output_files]

  mDiffFit_00000026:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000026 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000026_outfile_0026\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000026"
      output_filenames: {default: ['mDiffFit_00000026_outfile_0026']}
    out: [out, err, output_files]

  mDiffFit_00000027:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000027 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000027_outfile_0027\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000027"
      output_filenames: {default: ['mDiffFit_00000027_outfile_0027']}
    out: [out, err, output_files]

  mDiffFit_00000028:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000028 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000028_outfile_0028\": 26455026}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000028"
      output_filenames: {default: ['mDiffFit_00000028_outfile_0028']}
    out: [out, err, output_files]

  mDiffFit_00000029:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000029 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000029_outfile_0029\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000029"
      output_filenames: {default: ['mDiffFit_00000029_outfile_0029']}
    out: [out, err, output_files]

  mDiffFit_00000030:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000030 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000030_outfile_0030\": 26455026}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000030"
      output_filenames: {default: ['mDiffFit_00000030_outfile_0030']}
    out: [out, err, output_files]

  mDiffFit_00000189:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000192/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000189 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000189_outfile_0189\": 26455026}' --input-files '[\"mProject_00000192_outfile_0192\", \"mProject_00000003_outfile_0003\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000189"
      output_filenames: {default: ['mDiffFit_00000189_outfile_0189']}
    out: [out, err, output_files]

  mDiffFit_00000414:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000414 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000414_outfile_0414\": 26455026}' --input-files '[\"mProject_00000416_outfile_0416\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000414"
      output_filenames: {default: ['mDiffFit_00000414_outfile_0414']}
    out: [out, err, output_files]

  mDiffFit_00000488:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000488 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000488_outfile_0488\": 26455026}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000488"
      output_filenames: {default: ['mDiffFit_00000488_outfile_0488']}
    out: [out, err, output_files]

  mDiffFit_00000031:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000031 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000031_outfile_0031\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000031"
      output_filenames: {default: ['mDiffFit_00000031_outfile_0031']}
    out: [out, err, output_files]

  mDiffFit_00000032:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000032 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000032_outfile_0032\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000032"
      output_filenames: {default: ['mDiffFit_00000032_outfile_0032']}
    out: [out, err, output_files]

  mDiffFit_00000033:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000033 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000033_outfile_0033\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000033"
      output_filenames: {default: ['mDiffFit_00000033_outfile_0033']}
    out: [out, err, output_files]

  mDiffFit_00000034:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000034 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000034_outfile_0034\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000008_outfile_0008\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000034"
      output_filenames: {default: ['mDiffFit_00000034_outfile_0034']}
    out: [out, err, output_files]

  mDiffFit_00000035:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000035 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000035_outfile_0035\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000035"
      output_filenames: {default: ['mDiffFit_00000035_outfile_0035']}
    out: [out, err, output_files]

  mDiffFit_00000194:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000192/output_files
          - mProject_00000367/output_files
      command: {default: "wfbench --name mDiffFit_00000194 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000194_outfile_0194\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000192_outfile_0192\", \"mProject_00000367_outfile_0367\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000194"
      output_filenames: {default: ['mDiffFit_00000194_outfile_0194']}
    out: [out, err, output_files]

  mDiffFit_00000410:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000410 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000410_outfile_0410\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000410"
      output_filenames: {default: ['mDiffFit_00000410_outfile_0410']}
    out: [out, err, output_files]

  mDiffFit_00000494:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000494 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000494_outfile_0494\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000494"
      output_filenames: {default: ['mDiffFit_00000494_outfile_0494']}
    out: [out, err, output_files]

  mDiffFit_00000036:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000036 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000036_outfile_0036\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000006_outfile_0006\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000036"
      output_filenames: {default: ['mDiffFit_00000036_outfile_0036']}
    out: [out, err, output_files]

  mDiffFit_00000037:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000037 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000037_outfile_0037\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000037"
      output_filenames: {default: ['mDiffFit_00000037_outfile_0037']}
    out: [out, err, output_files]

  mDiffFit_00000038:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000008/output_files
          - mProject_00000192/output_files
      command: {default: "wfbench --name mDiffFit_00000038 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000038_outfile_0038\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000008_outfile_0008\", \"mProject_00000192_outfile_0192\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000038"
      output_filenames: {default: ['mDiffFit_00000038_outfile_0038']}
    out: [out, err, output_files]

  mDiffFit_00000039:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000009/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000039 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000039_outfile_0039\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000009_outfile_0009\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000039"
      output_filenames: {default: ['mDiffFit_00000039_outfile_0039']}
    out: [out, err, output_files]

  mDiffFit_00000417:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000416/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000417 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000417_outfile_0417\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000416_outfile_0416\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000417"
      output_filenames: {default: ['mDiffFit_00000417_outfile_0417']}
    out: [out, err, output_files]

  mDiffFit_00000040:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000040 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000040_outfile_0040\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000040"
      output_filenames: {default: ['mDiffFit_00000040_outfile_0040']}
    out: [out, err, output_files]

  mDiffFit_00000041:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000041 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000041_outfile_0041\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000008_outfile_0008\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000041"
      output_filenames: {default: ['mDiffFit_00000041_outfile_0041']}
    out: [out, err, output_files]

  mDiffFit_00000042:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000042 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000042_outfile_0042\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000042"
      output_filenames: {default: ['mDiffFit_00000042_outfile_0042']}
    out: [out, err, output_files]

  mDiffFit_00000190:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000192/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mDiffFit_00000190 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000190_outfile_0190\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000192_outfile_0192\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000190"
      output_filenames: {default: ['mDiffFit_00000190_outfile_0190']}
    out: [out, err, output_files]

  mDiffFit_00000415:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000415 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000415_outfile_0415\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000415"
      output_filenames: {default: ['mDiffFit_00000415_outfile_0415']}
    out: [out, err, output_files]

  mDiffFit_00000489:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000489 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000489_outfile_0489\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000489"
      output_filenames: {default: ['mDiffFit_00000489_outfile_0489']}
    out: [out, err, output_files]

  mDiffFit_00000043:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000043"
      output_filenames: {default: ['mDiffFit_00000043_outfile_0043']}
    out: [out, err, output_files]

  mDiffFit_00000044:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 26455026}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000044"
      output_filenames: {default: ['mDiffFit_00000044_outfile_0044']}
    out: [out, err, output_files]

  mDiffFit_00000188:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000192/output_files
          - mProject_00000370/output_files
      command: {default: "wfbench --name mDiffFit_00000188 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000188_outfile_0188\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000007_outfile_0007\", \"mProject_00000192_outfile_0192\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000188"
      output_filenames: {default: ['mDiffFit_00000188_outfile_0188']}
    out: [out, err, output_files]

  mDiffFit_00000413:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000413 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000413_outfile_0413\": 26455026}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000413"
      output_filenames: {default: ['mDiffFit_00000413_outfile_0413']}
    out: [out, err, output_files]

  mDiffFit_00000487:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000487 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000487_outfile_0487\": 26455026}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000487"
      output_filenames: {default: ['mDiffFit_00000487_outfile_0487']}
    out: [out, err, output_files]

  mDiffFit_00000045:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000045"
      output_filenames: {default: ['mDiffFit_00000045_outfile_0045']}
    out: [out, err, output_files]

  mDiffFit_00000412:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000412 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000412_outfile_0412\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000412"
      output_filenames: {default: ['mDiffFit_00000412_outfile_0412']}
    out: [out, err, output_files]

  mDiffFit_00000490:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000192/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mDiffFit_00000490 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000490_outfile_0490\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000192_outfile_0192\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000490"
      output_filenames: {default: ['mDiffFit_00000490_outfile_0490']}
    out: [out, err, output_files]

  mDiffFit_00000196:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000009/output_files
          - mProject_00000192/output_files
          - mProject_00000409/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mDiffFit_00000196 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000196_outfile_0196\": 26455026}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000192_outfile_0192\", \"mProject_00000416_outfile_0416\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000196"
      output_filenames: {default: ['mDiffFit_00000196_outfile_0196']}
    out: [out, err, output_files]

  mDiffFit_00000069:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000061/output_files
      command: {default: "wfbench --name mDiffFit_00000069 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000069_outfile_0069\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000069"
      output_filenames: {default: ['mDiffFit_00000069_outfile_0069']}
    out: [out, err, output_files]

  mDiffFit_00000070:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000062/output_files
      command: {default: "wfbench --name mDiffFit_00000070 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000070_outfile_0070\": 26455026}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000070"
      output_filenames: {default: ['mDiffFit_00000070_outfile_0070']}
    out: [out, err, output_files]

  mDiffFit_00000071:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000063/output_files
      command: {default: "wfbench --name mDiffFit_00000071 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000071_outfile_0071\": 26455026}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000071"
      output_filenames: {default: ['mDiffFit_00000071_outfile_0071']}
    out: [out, err, output_files]

  mDiffFit_00000072:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000064/output_files
      command: {default: "wfbench --name mDiffFit_00000072 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000072_outfile_0072\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000072"
      output_filenames: {default: ['mDiffFit_00000072_outfile_0072']}
    out: [out, err, output_files]

  mDiffFit_00000073:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000073 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000073_outfile_0073\": 26455026}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000073"
      output_filenames: {default: ['mDiffFit_00000073_outfile_0073']}
    out: [out, err, output_files]

  mDiffFit_00000074:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000066/output_files
          - mProject_00000179/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000074 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000074_outfile_0074\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000206_outfile_0206\", \"mProject_00000066_outfile_0066\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000074"
      output_filenames: {default: ['mDiffFit_00000074_outfile_0074']}
    out: [out, err, output_files]

  mDiffFit_00000075:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000075 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000075_outfile_0075\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000075"
      output_filenames: {default: ['mDiffFit_00000075_outfile_0075']}
    out: [out, err, output_files]

  mDiffFit_00000076:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000076 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000076_outfile_0076\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000076"
      output_filenames: {default: ['mDiffFit_00000076_outfile_0076']}
    out: [out, err, output_files]

  mDiffFit_00000077:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000062/output_files
      command: {default: "wfbench --name mDiffFit_00000077 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000077_outfile_0077\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000077"
      output_filenames: {default: ['mDiffFit_00000077_outfile_0077']}
    out: [out, err, output_files]

  mDiffFit_00000078:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000063/output_files
      command: {default: "wfbench --name mDiffFit_00000078 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000078_outfile_0078\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000078"
      output_filenames: {default: ['mDiffFit_00000078_outfile_0078']}
    out: [out, err, output_files]

  mDiffFit_00000079:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000064/output_files
      command: {default: "wfbench --name mDiffFit_00000079 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000079_outfile_0079\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000079"
      output_filenames: {default: ['mDiffFit_00000079_outfile_0079']}
    out: [out, err, output_files]

  mDiffFit_00000080:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000080 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000080_outfile_0080\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000080"
      output_filenames: {default: ['mDiffFit_00000080_outfile_0080']}
    out: [out, err, output_files]

  mDiffFit_00000081:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000081 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000081_outfile_0081\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000081"
      output_filenames: {default: ['mDiffFit_00000081_outfile_0081']}
    out: [out, err, output_files]

  mDiffFit_00000082:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000082 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000082_outfile_0082\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000082"
      output_filenames: {default: ['mDiffFit_00000082_outfile_0082']}
    out: [out, err, output_files]

  mDiffFit_00000083:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000083 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000083_outfile_0083\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000083"
      output_filenames: {default: ['mDiffFit_00000083_outfile_0083']}
    out: [out, err, output_files]

  mDiffFit_00000185:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000185 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000185_outfile_0185\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000179_outfile_0179\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000185"
      output_filenames: {default: ['mDiffFit_00000185_outfile_0185']}
    out: [out, err, output_files]

  mDiffFit_00000212:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000212 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000212_outfile_0212\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000212"
      output_filenames: {default: ['mDiffFit_00000212_outfile_0212']}
    out: [out, err, output_files]

  mDiffFit_00000084:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000063/output_files
      command: {default: "wfbench --name mDiffFit_00000084 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000084_outfile_0084\": 26455026}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000084"
      output_filenames: {default: ['mDiffFit_00000084_outfile_0084']}
    out: [out, err, output_files]

  mDiffFit_00000085:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000064/output_files
      command: {default: "wfbench --name mDiffFit_00000085 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000085_outfile_0085\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000085"
      output_filenames: {default: ['mDiffFit_00000085_outfile_0085']}
    out: [out, err, output_files]

  mDiffFit_00000086:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000086 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000086_outfile_0086\": 26455026}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000086"
      output_filenames: {default: ['mDiffFit_00000086_outfile_0086']}
    out: [out, err, output_files]

  mDiffFit_00000087:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000087 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000087_outfile_0087\": 26455026}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000087"
      output_filenames: {default: ['mDiffFit_00000087_outfile_0087']}
    out: [out, err, output_files]

  mDiffFit_00000088:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000088 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000088_outfile_0088\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000088"
      output_filenames: {default: ['mDiffFit_00000088_outfile_0088']}
    out: [out, err, output_files]

  mDiffFit_00000089:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000089 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000089_outfile_0089\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000089"
      output_filenames: {default: ['mDiffFit_00000089_outfile_0089']}
    out: [out, err, output_files]

  mDiffFit_00000180:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000180 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000180_outfile_0180\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000180"
      output_filenames: {default: ['mDiffFit_00000180_outfile_0180']}
    out: [out, err, output_files]

  mDiffFit_00000207:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000207 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000207_outfile_0207\": 26455026}' --input-files '[\"mProject_00000206_outfile_0206\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000207"
      output_filenames: {default: ['mDiffFit_00000207_outfile_0207']}
    out: [out, err, output_files]

  mDiffFit_00000090:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000064/output_files
      command: {default: "wfbench --name mDiffFit_00000090 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000090_outfile_0090\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000090"
      output_filenames: {default: ['mDiffFit_00000090_outfile_0090']}
    out: [out, err, output_files]

  mDiffFit_00000091:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000091 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000091_outfile_0091\": 26455026}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000091"
      output_filenames: {default: ['mDiffFit_00000091_outfile_0091']}
    out: [out, err, output_files]

  mDiffFit_00000092:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000092 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000092_outfile_0092\": 26455026}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000092"
      output_filenames: {default: ['mDiffFit_00000092_outfile_0092']}
    out: [out, err, output_files]

  mDiffFit_00000093:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000093 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000093_outfile_0093\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000093"
      output_filenames: {default: ['mDiffFit_00000093_outfile_0093']}
    out: [out, err, output_files]

  mDiffFit_00000094:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000094 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000094_outfile_0094\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000094"
      output_filenames: {default: ['mDiffFit_00000094_outfile_0094']}
    out: [out, err, output_files]

  mDiffFit_00000187:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000187 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000187_outfile_0187\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000187"
      output_filenames: {default: ['mDiffFit_00000187_outfile_0187']}
    out: [out, err, output_files]

  mDiffFit_00000214:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000214 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000214_outfile_0214\": 26455026}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000214"
      output_filenames: {default: ['mDiffFit_00000214_outfile_0214']}
    out: [out, err, output_files]

  mDiffFit_00000095:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000095 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000095_outfile_0095\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000095"
      output_filenames: {default: ['mDiffFit_00000095_outfile_0095']}
    out: [out, err, output_files]

  mDiffFit_00000096:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000096 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000096_outfile_0096\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000096"
      output_filenames: {default: ['mDiffFit_00000096_outfile_0096']}
    out: [out, err, output_files]

  mDiffFit_00000097:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000097 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000097_outfile_0097\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000097"
      output_filenames: {default: ['mDiffFit_00000097_outfile_0097']}
    out: [out, err, output_files]

  mDiffFit_00000098:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000098 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000098_outfile_0098\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000098"
      output_filenames: {default: ['mDiffFit_00000098_outfile_0098']}
    out: [out, err, output_files]

  mDiffFit_00000182:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000182 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000182_outfile_0182\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000182"
      output_filenames: {default: ['mDiffFit_00000182_outfile_0182']}
    out: [out, err, output_files]

  mDiffFit_00000209:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000209 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000209_outfile_0209\": 26455026}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000209"
      output_filenames: {default: ['mDiffFit_00000209_outfile_0209']}
    out: [out, err, output_files]

  mDiffFit_00000099:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000099 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000099_outfile_0099\": 26455026}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000099"
      output_filenames: {default: ['mDiffFit_00000099_outfile_0099']}
    out: [out, err, output_files]

  mDiffFit_00000100:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000100 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000100_outfile_0100\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000100"
      output_filenames: {default: ['mDiffFit_00000100_outfile_0100']}
    out: [out, err, output_files]

  mDiffFit_00000101:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000101 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000101_outfile_0101\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000101"
      output_filenames: {default: ['mDiffFit_00000101_outfile_0101']}
    out: [out, err, output_files]

  mDiffFit_00000183:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000183 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000183_outfile_0183\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000183"
      output_filenames: {default: ['mDiffFit_00000183_outfile_0183']}
    out: [out, err, output_files]

  mDiffFit_00000210:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000210 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000210_outfile_0210\": 26455026}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000210"
      output_filenames: {default: ['mDiffFit_00000210_outfile_0210']}
    out: [out, err, output_files]

  mDiffFit_00000102:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000102 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000102_outfile_0102\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000102"
      output_filenames: {default: ['mDiffFit_00000102_outfile_0102']}
    out: [out, err, output_files]

  mDiffFit_00000103:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000103 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000103_outfile_0103\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000103"
      output_filenames: {default: ['mDiffFit_00000103_outfile_0103']}
    out: [out, err, output_files]

  mDiffFit_00000104:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000104 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000104_outfile_0104\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000104"
      output_filenames: {default: ['mDiffFit_00000104_outfile_0104']}
    out: [out, err, output_files]

  mDiffFit_00000181:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000181 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000181_outfile_0181\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000181"
      output_filenames: {default: ['mDiffFit_00000181_outfile_0181']}
    out: [out, err, output_files]

  mDiffFit_00000208:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000208 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000208_outfile_0208\": 26455026}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000208"
      output_filenames: {default: ['mDiffFit_00000208_outfile_0208']}
    out: [out, err, output_files]

  mDiffFit_00000184:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000068/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000184 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000184_outfile_0184\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000184"
      output_filenames: {default: ['mDiffFit_00000184_outfile_0184']}
    out: [out, err, output_files]

  mDiffFit_00000211:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000068/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mDiffFit_00000211 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000211_outfile_0211\": 26455026}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000211"
      output_filenames: {default: ['mDiffFit_00000211_outfile_0211']}
    out: [out, err, output_files]

  mDiffFit_00000128:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000120/output_files
      command: {default: "wfbench --name mDiffFit_00000128 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000128_outfile_0128\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000128"
      output_filenames: {default: ['mDiffFit_00000128_outfile_0128']}
    out: [out, err, output_files]

  mDiffFit_00000129:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000121/output_files
      command: {default: "wfbench --name mDiffFit_00000129 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000129_outfile_0129\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000129"
      output_filenames: {default: ['mDiffFit_00000129_outfile_0129']}
    out: [out, err, output_files]

  mDiffFit_00000130:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000122/output_files
      command: {default: "wfbench --name mDiffFit_00000130 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000130_outfile_0130\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000130"
      output_filenames: {default: ['mDiffFit_00000130_outfile_0130']}
    out: [out, err, output_files]

  mDiffFit_00000131:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000123/output_files
      command: {default: "wfbench --name mDiffFit_00000131 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000131_outfile_0131\": 26455026}' --input-files '[\"mProject_00000123_outfile_0123\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000131"
      output_filenames: {default: ['mDiffFit_00000131_outfile_0131']}
    out: [out, err, output_files]

  mDiffFit_00000132:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000132 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000132_outfile_0132\": 26455026}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000132"
      output_filenames: {default: ['mDiffFit_00000132_outfile_0132']}
    out: [out, err, output_files]

  mDiffFit_00000133:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000133 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000133_outfile_0133\": 26455026}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000133"
      output_filenames: {default: ['mDiffFit_00000133_outfile_0133']}
    out: [out, err, output_files]

  mDiffFit_00000134:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000134 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000134_outfile_0134\": 26455026}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000134"
      output_filenames: {default: ['mDiffFit_00000134_outfile_0134']}
    out: [out, err, output_files]

  mDiffFit_00000135:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000135 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000135_outfile_0135\": 26455026}' --input-files '[\"mProject_00000127_outfile_0127\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000135"
      output_filenames: {default: ['mDiffFit_00000135_outfile_0135']}
    out: [out, err, output_files]

  mDiffFit_00000202:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000197/output_files
          - mProject_00000276/output_files
          - mProject_00000335/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000202 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000202_outfile_0202\": 26455026}' --input-files '[\"mProject_00000197_outfile_0197\", \"mProject_00000119_outfile_0119\", \"mProject_00000471_outfile_0471\", \"mProject_00000335_outfile_0335\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000202"
      output_filenames: {default: ['mDiffFit_00000202_outfile_0202']}
    out: [out, err, output_files]

  mDiffFit_00000221:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000219/output_files
          - mProject_00000276/output_files
          - mProject_00000335/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000221 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000221_outfile_0221\": 26455026}' --input-files '[\"mProject_00000119_outfile_0119\", \"mProject_00000471_outfile_0471\", \"mProject_00000335_outfile_0335\", \"mProject_00000219_outfile_0219\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000221"
      output_filenames: {default: ['mDiffFit_00000221_outfile_0221']}
    out: [out, err, output_files]

  mDiffFit_00000348:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000346/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000348 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000348_outfile_0348\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000471_outfile_0471\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000348"
      output_filenames: {default: ['mDiffFit_00000348_outfile_0348']}
    out: [out, err, output_files]

  mDiffFit_00000484:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000484 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000484_outfile_0484\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000484"
      output_filenames: {default: ['mDiffFit_00000484_outfile_0484']}
    out: [out, err, output_files]

  mDiffFit_00000136:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000121/output_files
      command: {default: "wfbench --name mDiffFit_00000136 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000136_outfile_0136\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000136"
      output_filenames: {default: ['mDiffFit_00000136_outfile_0136']}
    out: [out, err, output_files]

  mDiffFit_00000137:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000122/output_files
      command: {default: "wfbench --name mDiffFit_00000137 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000137_outfile_0137\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000122_outfile_0122\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000137"
      output_filenames: {default: ['mDiffFit_00000137_outfile_0137']}
    out: [out, err, output_files]

  mDiffFit_00000138:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000123/output_files
      command: {default: "wfbench --name mDiffFit_00000138 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000138_outfile_0138\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000138"
      output_filenames: {default: ['mDiffFit_00000138_outfile_0138']}
    out: [out, err, output_files]

  mDiffFit_00000139:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000139 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000139_outfile_0139\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000139"
      output_filenames: {default: ['mDiffFit_00000139_outfile_0139']}
    out: [out, err, output_files]

  mDiffFit_00000140:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000140 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000140_outfile_0140\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000140"
      output_filenames: {default: ['mDiffFit_00000140_outfile_0140']}
    out: [out, err, output_files]

  mDiffFit_00000141:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000141 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000141_outfile_0141\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000126_outfile_0126\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000141"
      output_filenames: {default: ['mDiffFit_00000141_outfile_0141']}
    out: [out, err, output_files]

  mDiffFit_00000142:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000142 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000142_outfile_0142\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000142"
      output_filenames: {default: ['mDiffFit_00000142_outfile_0142']}
    out: [out, err, output_files]

  mDiffFit_00000201:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000197/output_files
          - mProject_00000258/output_files
          - mProject_00000317/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000201 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000201_outfile_0201\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000197_outfile_0197\", \"mProject_00000453_outfile_0453\", \"mProject_00000258_outfile_0258\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000201"
      output_filenames: {default: ['mDiffFit_00000201_outfile_0201']}
    out: [out, err, output_files]

  mDiffFit_00000217:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000219/output_files
          - mProject_00000258/output_files
          - mProject_00000317/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000217 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000217_outfile_0217\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000453_outfile_0453\", \"mProject_00000258_outfile_0258\", \"mProject_00000219_outfile_0219\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000217"
      output_filenames: {default: ['mDiffFit_00000217_outfile_0217']}
    out: [out, err, output_files]

  mDiffFit_00000344:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000346/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000344 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000344_outfile_0344\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000120_outfile_0120\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000344"
      output_filenames: {default: ['mDiffFit_00000344_outfile_0344']}
    out: [out, err, output_files]

  mDiffFit_00000479:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000479 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000479_outfile_0479\": 26455026}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000480_outfile_0480\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000479"
      output_filenames: {default: ['mDiffFit_00000479_outfile_0479']}
    out: [out, err, output_files]

  mDiffFit_00000143:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000122/output_files
      command: {default: "wfbench --name mDiffFit_00000143 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000143_outfile_0143\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000143"
      output_filenames: {default: ['mDiffFit_00000143_outfile_0143']}
    out: [out, err, output_files]

  mDiffFit_00000144:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000123/output_files
      command: {default: "wfbench --name mDiffFit_00000144 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000144_outfile_0144\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000144"
      output_filenames: {default: ['mDiffFit_00000144_outfile_0144']}
    out: [out, err, output_files]

  mDiffFit_00000145:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000145 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000145_outfile_0145\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000145"
      output_filenames: {default: ['mDiffFit_00000145_outfile_0145']}
    out: [out, err, output_files]

  mDiffFit_00000146:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000146 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000146_outfile_0146\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000146"
      output_filenames: {default: ['mDiffFit_00000146_outfile_0146']}
    out: [out, err, output_files]

  mDiffFit_00000147:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000147 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000147_outfile_0147\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000126_outfile_0126\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000147"
      output_filenames: {default: ['mDiffFit_00000147_outfile_0147']}
    out: [out, err, output_files]

  mDiffFit_00000148:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000127/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000148 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000148_outfile_0148\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000121_outfile_0121\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000148"
      output_filenames: {default: ['mDiffFit_00000148_outfile_0148']}
    out: [out, err, output_files]

  mDiffFit_00000200:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000197/output_files
          - mProject_00000257/output_files
          - mProject_00000316/output_files
          - mProject_00000452/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000200 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000200_outfile_0200\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000197_outfile_0197\", \"mProject_00000257_outfile_0257\", \"mProject_00000480_outfile_0480\", \"mProject_00000316_outfile_0316\", \"mProject_00000452_outfile_0452\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000200"
      output_filenames: {default: ['mDiffFit_00000200_outfile_0200']}
    out: [out, err, output_files]

  mDiffFit_00000215:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000219/output_files
          - mProject_00000257/output_files
          - mProject_00000316/output_files
          - mProject_00000452/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000215 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000215_outfile_0215\": 26455026}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000257_outfile_0257\", \"mProject_00000480_outfile_0480\", \"mProject_00000316_outfile_0316\", \"mProject_00000452_outfile_0452\", \"mProject_00000219_outfile_0219\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000215"
      output_filenames: {default: ['mDiffFit_00000215_outfile_0215']}
    out: [out, err, output_files]

  mDiffFit_00000342:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000346/output_files
          - mProject_00000452/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000342 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000342_outfile_0342\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000346_outfile_0346\", \"mProject_00000480_outfile_0480\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000342"
      output_filenames: {default: ['mDiffFit_00000342_outfile_0342']}
    out: [out, err, output_files]

  mDiffFit_00000149:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000123/output_files
      command: {default: "wfbench --name mDiffFit_00000149 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000149_outfile_0149\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000149"
      output_filenames: {default: ['mDiffFit_00000149_outfile_0149']}
    out: [out, err, output_files]

  mDiffFit_00000150:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000150 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000150_outfile_0150\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000150"
      output_filenames: {default: ['mDiffFit_00000150_outfile_0150']}
    out: [out, err, output_files]

  mDiffFit_00000151:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000151 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000151_outfile_0151\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000151"
      output_filenames: {default: ['mDiffFit_00000151_outfile_0151']}
    out: [out, err, output_files]

  mDiffFit_00000152:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000126/output_files
          - mProject_00000197/output_files
      command: {default: "wfbench --name mDiffFit_00000152 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000152_outfile_0152\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000126_outfile_0126\", \"mProject_00000197_outfile_0197\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000152"
      output_filenames: {default: ['mDiffFit_00000152_outfile_0152']}
    out: [out, err, output_files]

  mDiffFit_00000153:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000153 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000153_outfile_0153\": 26455026}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000153"
      output_filenames: {default: ['mDiffFit_00000153_outfile_0153']}
    out: [out, err, output_files]

  mDiffFit_00000222:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000219/output_files
          - mProject_00000270/output_files
          - mProject_00000329/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000222 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000222_outfile_0222\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000122_outfile_0122\", \"mProject_00000465_outfile_0465\", \"mProject_00000329_outfile_0329\", \"mProject_00000219_outfile_0219\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000222"
      output_filenames: {default: ['mDiffFit_00000222_outfile_0222']}
    out: [out, err, output_files]

  mDiffFit_00000349:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000346/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000349 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000349_outfile_0349\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000465_outfile_0465\", \"mProject_00000122_outfile_0122\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000349"
      output_filenames: {default: ['mDiffFit_00000349_outfile_0349']}
    out: [out, err, output_files]

  mDiffFit_00000483:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000483 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000483_outfile_0483\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000122_outfile_0122\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000483"
      output_filenames: {default: ['mDiffFit_00000483_outfile_0483']}
    out: [out, err, output_files]

  mDiffFit_00000154:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000154 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000154_outfile_0154\": 26455026}' --input-files '[\"mProject_00000123_outfile_0123\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000154"
      output_filenames: {default: ['mDiffFit_00000154_outfile_0154']}
    out: [out, err, output_files]

  mDiffFit_00000155:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000125/output_files
          - mProject_00000219/output_files
          - mProject_00000346/output_files
      command: {default: "wfbench --name mDiffFit_00000155 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000155_outfile_0155\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000219_outfile_0219\", \"mProject_00000123_outfile_0123\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000155"
      output_filenames: {default: ['mDiffFit_00000155_outfile_0155']}
    out: [out, err, output_files]

  mDiffFit_00000156:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000156 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000156_outfile_0156\": 26455026}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000156"
      output_filenames: {default: ['mDiffFit_00000156_outfile_0156']}
    out: [out, err, output_files]

  mDiffFit_00000157:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000157 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000157_outfile_0157\": 26455026}' --input-files '[\"mProject_00000123_outfile_0123\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000157"
      output_filenames: {default: ['mDiffFit_00000157_outfile_0157']}
    out: [out, err, output_files]

  mDiffFit_00000204:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000197/output_files
          - mProject_00000219/output_files
          - mProject_00000245/output_files
          - mProject_00000304/output_files
          - mProject_00000346/output_files
          - mProject_00000440/output_files
      command: {default: "wfbench --name mDiffFit_00000204 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000204_outfile_0204\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000197_outfile_0197\", \"mProject_00000123_outfile_0123\", \"mProject_00000346_outfile_0346\", \"mProject_00000440_outfile_0440\", \"mProject_00000245_outfile_0245\", \"mProject_00000219_outfile_0219\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000204"
      output_filenames: {default: ['mDiffFit_00000204_outfile_0204']}
    out: [out, err, output_files]

  mDiffFit_00000478:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000478 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000478_outfile_0478\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000478"
      output_filenames: {default: ['mDiffFit_00000478_outfile_0478']}
    out: [out, err, output_files]

  mDiffFit_00000158:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000158 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000158_outfile_0158\": 26455026}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000158"
      output_filenames: {default: ['mDiffFit_00000158_outfile_0158']}
    out: [out, err, output_files]

  mDiffFit_00000159:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000159 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000159_outfile_0159\": 26455026}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000159"
      output_filenames: {default: ['mDiffFit_00000159_outfile_0159']}
    out: [out, err, output_files]

  mDiffFit_00000160:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000160 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000160_outfile_0160\": 26455026}' --input-files '[\"mProject_00000127_outfile_0127\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000160"
      output_filenames: {default: ['mDiffFit_00000160_outfile_0160']}
    out: [out, err, output_files]

  mDiffFit_00000203:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000197/output_files
          - mProject_00000232/output_files
          - mProject_00000291/output_files
          - mProject_00000427/output_files
      command: {default: "wfbench --name mDiffFit_00000203 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000203_outfile_0203\": 26455026}' --input-files '[\"mProject_00000197_outfile_0197\", \"mProject_00000124_outfile_0124\", \"mProject_00000291_outfile_0291\", \"mProject_00000427_outfile_0427\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000203"
      output_filenames: {default: ['mDiffFit_00000203_outfile_0203']}
    out: [out, err, output_files]

  mDiffFit_00000223:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000219/output_files
          - mProject_00000232/output_files
          - mProject_00000291/output_files
          - mProject_00000427/output_files
      command: {default: "wfbench --name mDiffFit_00000223 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000223_outfile_0223\": 26455026}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000291_outfile_0291\", \"mProject_00000219_outfile_0219\", \"mProject_00000427_outfile_0427\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000223"
      output_filenames: {default: ['mDiffFit_00000223_outfile_0223']}
    out: [out, err, output_files]

  mDiffFit_00000350:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000346/output_files
          - mProject_00000427/output_files
      command: {default: "wfbench --name mDiffFit_00000350 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000350_outfile_0350\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000427_outfile_0427\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000350"
      output_filenames: {default: ['mDiffFit_00000350_outfile_0350']}
    out: [out, err, output_files]

  mDiffFit_00000485:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000485 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000485_outfile_0485\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000485"
      output_filenames: {default: ['mDiffFit_00000485_outfile_0485']}
    out: [out, err, output_files]

  mDiffFit_00000161:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000161 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000161_outfile_0161\": 26455026}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000161"
      output_filenames: {default: ['mDiffFit_00000161_outfile_0161']}
    out: [out, err, output_files]

  mDiffFit_00000162:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000162 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000162_outfile_0162\": 26455026}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000162"
      output_filenames: {default: ['mDiffFit_00000162_outfile_0162']}
    out: [out, err, output_files]

  mDiffFit_00000205:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000197/output_files
          - mProject_00000268/output_files
          - mProject_00000327/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mDiffFit_00000205 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000205_outfile_0205\": 26455026}' --input-files '[\"mProject_00000197_outfile_0197\", \"mProject_00000268_outfile_0268\", \"mProject_00000125_outfile_0125\", \"mProject_00000327_outfile_0327\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000205"
      output_filenames: {default: ['mDiffFit_00000205_outfile_0205']}
    out: [out, err, output_files]

  mDiffFit_00000481:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000481 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000481_outfile_0481\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000481"
      output_filenames: {default: ['mDiffFit_00000481_outfile_0481']}
    out: [out, err, output_files]

  mDiffFit_00000163:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000163 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000163_outfile_0163\": 26455026}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000163"
      output_filenames: {default: ['mDiffFit_00000163_outfile_0163']}
    out: [out, err, output_files]

  mDiffFit_00000220:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mProject_00000219/output_files
          - mProject_00000271/output_files
          - mProject_00000330/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000220 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000220_outfile_0220\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000330_outfile_0330\", \"mProject_00000219_outfile_0219\", \"mProject_00000126_outfile_0126\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000220"
      output_filenames: {default: ['mDiffFit_00000220_outfile_0220']}
    out: [out, err, output_files]

  mDiffFit_00000347:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mProject_00000346/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000347 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000347_outfile_0347\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000126_outfile_0126\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000347"
      output_filenames: {default: ['mDiffFit_00000347_outfile_0347']}
    out: [out, err, output_files]

  mDiffFit_00000482:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mDiffFit_00000482 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000482_outfile_0482\": 26455026}' --input-files '[\"mProject_00000480_outfile_0480\", \"mProject_00000126_outfile_0126\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000482"
      output_filenames: {default: ['mDiffFit_00000482_outfile_0482']}
    out: [out, err, output_files]

  mDiffFit_00000199:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000127/output_files
          - mProject_00000197/output_files
          - mProject_00000269/output_files
          - mProject_00000328/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000199 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000199_outfile_0199\": 26455026}' --input-files '[\"mProject_00000197_outfile_0197\", \"mProject_00000269_outfile_0269\", \"mProject_00000464_outfile_0464\", \"mProject_00000328_outfile_0328\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000199"
      output_filenames: {default: ['mDiffFit_00000199_outfile_0199']}
    out: [out, err, output_files]

  mDiffFit_00000216:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000127/output_files
          - mProject_00000219/output_files
          - mProject_00000269/output_files
          - mProject_00000328/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000216 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000216_outfile_0216\": 26455026}' --input-files '[\"mProject_00000269_outfile_0269\", \"mProject_00000464_outfile_0464\", \"mProject_00000219_outfile_0219\", \"mProject_00000328_outfile_0328\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000216"
      output_filenames: {default: ['mDiffFit_00000216_outfile_0216']}
    out: [out, err, output_files]

  mDiffFit_00000343:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000127/output_files
          - mProject_00000346/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000343 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000343_outfile_0343\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000346_outfile_0346\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000343"
      output_filenames: {default: ['mDiffFit_00000343_outfile_0343']}
    out: [out, err, output_files]

  mDiffFit_00000399:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000192/output_files
          - mProject_00000358/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000399 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000399_outfile_0399\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000192_outfile_0192\", \"mProject_00000358_outfile_0358\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000399"
      output_filenames: {default: ['mDiffFit_00000399_outfile_0399']}
    out: [out, err, output_files]

  mDiffFit_00000275:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000197/output_files
          - mProject_00000270/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000275 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000275_outfile_0275\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000270_outfile_0270\", \"mProject_00000197_outfile_0197\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000275"
      output_filenames: {default: ['mDiffFit_00000275_outfile_0275']}
    out: [out, err, output_files]

  mDiffFit_00000334:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000197/output_files
          - mProject_00000329/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000334 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000334_outfile_0334\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000197_outfile_0197\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000334"
      output_filenames: {default: ['mDiffFit_00000334_outfile_0334']}
    out: [out, err, output_files]

  mDiffFit_00000470:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000197/output_files
          - mProject_00000465/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000470 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000470_outfile_0470\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000197_outfile_0197\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000470"
      output_filenames: {default: ['mDiffFit_00000470_outfile_0470']}
    out: [out, err, output_files]

  mDiffFit_00000247:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000219/output_files
          - mProject_00000245/output_files
          - mProject_00000268/output_files
      command: {default: "wfbench --name mDiffFit_00000247 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000247_outfile_0247\": 26455026}' --input-files '[\"mProject_00000268_outfile_0268\", \"mProject_00000219_outfile_0219\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000247"
      output_filenames: {default: ['mDiffFit_00000247_outfile_0247']}
    out: [out, err, output_files]

  mDiffFit_00000306:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000219/output_files
          - mProject_00000304/output_files
          - mProject_00000327/output_files
      command: {default: "wfbench --name mDiffFit_00000306 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000306_outfile_0306\": 26455026}' --input-files '[\"mProject_00000219_outfile_0219\", \"mProject_00000327_outfile_0327\", \"mProject_00000304_outfile_0304\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000306"
      output_filenames: {default: ['mDiffFit_00000306_outfile_0306']}
    out: [out, err, output_files]

  mDiffFit_00000442:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000219/output_files
          - mProject_00000346/output_files
          - mProject_00000440/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mDiffFit_00000442 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000442_outfile_0442\": 26455026}' --input-files '[\"mProject_00000346_outfile_0346\", \"mProject_00000219_outfile_0219\", \"mProject_00000463_outfile_0463\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000442"
      output_filenames: {default: ['mDiffFit_00000442_outfile_0442']}
    out: [out, err, output_files]

  mDiffFit_00000230:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000268/output_files
      command: {default: "wfbench --name mDiffFit_00000230 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000230_outfile_0230\": 26455026}' --input-files '[\"mProject_00000232_outfile_0232\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000230"
      output_filenames: {default: ['mDiffFit_00000230_outfile_0230']}
    out: [out, err, output_files]

  mDiffFit_00000256:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000256 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000256_outfile_0256\": 26455026}' --input-files '[\"mProject_00000276_outfile_0276\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000256"
      output_filenames: {default: ['mDiffFit_00000256_outfile_0256']}
    out: [out, err, output_files]

  mDiffFit_00000248:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000258/output_files
      command: {default: "wfbench --name mDiffFit_00000248 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000248_outfile_0248\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000248"
      output_filenames: {default: ['mDiffFit_00000248_outfile_0248']}
    out: [out, err, output_files]

  mDiffFit_00000234:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000257/output_files
      command: {default: "wfbench --name mDiffFit_00000234 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000234_outfile_0234\": 26455026}' --input-files '[\"mProject_00000232_outfile_0232\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000234"
      output_filenames: {default: ['mDiffFit_00000234_outfile_0234']}
    out: [out, err, output_files]

  mDiffFit_00000253:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000253 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000253_outfile_0253\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000253"
      output_filenames: {default: ['mDiffFit_00000253_outfile_0253']}
    out: [out, err, output_files]

  mDiffFit_00000280:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000245/output_files
      command: {default: "wfbench --name mDiffFit_00000280 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000280_outfile_0280\": 26455026}' --input-files '[\"mProject_00000232_outfile_0232\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000280"
      output_filenames: {default: ['mDiffFit_00000280_outfile_0280']}
    out: [out, err, output_files]

  mDiffFit_00000252:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000252 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000252_outfile_0252\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000252"
      output_filenames: {default: ['mDiffFit_00000252_outfile_0252']}
    out: [out, err, output_files]

  mDiffFit_00000281:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mDiffFit_00000281 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000281_outfile_0281\": 26455026}' --input-files '[\"mProject_00000232_outfile_0232\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000281"
      output_filenames: {default: ['mDiffFit_00000281_outfile_0281']}
    out: [out, err, output_files]

  mDiffFit_00000224:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000257/output_files
      command: {default: "wfbench --name mDiffFit_00000224 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000224_outfile_0224\": 26455026}' --input-files '[\"mProject_00000257_outfile_0257\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000224"
      output_filenames: {default: ['mDiffFit_00000224_outfile_0224']}
    out: [out, err, output_files]

  mDiffFit_00000227:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000227 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000227_outfile_0227\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000227"
      output_filenames: {default: ['mDiffFit_00000227_outfile_0227']}
    out: [out, err, output_files]

  mDiffFit_00000242:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000258/output_files
      command: {default: "wfbench --name mDiffFit_00000242 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000242_outfile_0242\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000242"
      output_filenames: {default: ['mDiffFit_00000242_outfile_0242']}
    out: [out, err, output_files]

  mDiffFit_00000265:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000265 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000265_outfile_0265\": 26455026}' --input-files '[\"mProject_00000276_outfile_0276\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000265"
      output_filenames: {default: ['mDiffFit_00000265_outfile_0265']}
    out: [out, err, output_files]

  mDiffFit_00000264:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000264 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000264_outfile_0264\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000264"
      output_filenames: {default: ['mDiffFit_00000264_outfile_0264']}
    out: [out, err, output_files]

  mDiffFit_00000255:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mDiffFit_00000255 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000255_outfile_0255\": 26455026}' --input-files '[\"mProject_00000269_outfile_0269\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000255"
      output_filenames: {default: ['mDiffFit_00000255_outfile_0255']}
    out: [out, err, output_files]

  mDiffFit_00000231:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000231 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000231_outfile_0231\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000231"
      output_filenames: {default: ['mDiffFit_00000231_outfile_0231']}
    out: [out, err, output_files]

  mDiffFit_00000238:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000258/output_files
      command: {default: "wfbench --name mDiffFit_00000238 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000238_outfile_0238\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000238"
      output_filenames: {default: ['mDiffFit_00000238_outfile_0238']}
    out: [out, err, output_files]

  mDiffFit_00000240:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000268/output_files
      command: {default: "wfbench --name mDiffFit_00000240 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000240_outfile_0240\": 26455026}' --input-files '[\"mProject_00000268_outfile_0268\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000240"
      output_filenames: {default: ['mDiffFit_00000240_outfile_0240']}
    out: [out, err, output_files]

  mDiffFit_00000243:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000243 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000243_outfile_0243\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000243"
      output_filenames: {default: ['mDiffFit_00000243_outfile_0243']}
    out: [out, err, output_files]

  mDiffFit_00000261:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000261 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000261_outfile_0261\": 26455026}' --input-files '[\"mProject_00000276_outfile_0276\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000261"
      output_filenames: {default: ['mDiffFit_00000261_outfile_0261']}
    out: [out, err, output_files]

  mDiffFit_00000278:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000257/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mDiffFit_00000278 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000278_outfile_0278\": 26455026}' --input-files '[\"mProject_00000269_outfile_0269\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000278"
      output_filenames: {default: ['mDiffFit_00000278_outfile_0278']}
    out: [out, err, output_files]

  mDiffFit_00000233:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000258/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mDiffFit_00000233 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000233_outfile_0233\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000233"
      output_filenames: {default: ['mDiffFit_00000233_outfile_0233']}
    out: [out, err, output_files]

  mDiffFit_00000241:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000258/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000241 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000241_outfile_0241\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000258_outfile_0258\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000241"
      output_filenames: {default: ['mDiffFit_00000241_outfile_0241']}
    out: [out, err, output_files]

  mDiffFit_00000262:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000258/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000262 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000262_outfile_0262\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000262"
      output_filenames: {default: ['mDiffFit_00000262_outfile_0262']}
    out: [out, err, output_files]

  mDiffFit_00000267:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000258/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000267 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000267_outfile_0267\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000258_outfile_0258\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000267"
      output_filenames: {default: ['mDiffFit_00000267_outfile_0267']}
    out: [out, err, output_files]

  mDiffFit_00000277:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000258/output_files
          - mProject_00000268/output_files
      command: {default: "wfbench --name mDiffFit_00000277 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000277_outfile_0277\": 26455026}' --input-files '[\"mProject_00000258_outfile_0258\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000277"
      output_filenames: {default: ['mDiffFit_00000277_outfile_0277']}
    out: [out, err, output_files]

  mDiffFit_00000226:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000268/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000226 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000226_outfile_0226\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000226"
      output_filenames: {default: ['mDiffFit_00000226_outfile_0226']}
    out: [out, err, output_files]

  mDiffFit_00000228:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000268/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000228 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000228_outfile_0228\": 26455026}' --input-files '[\"mProject_00000276_outfile_0276\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000228"
      output_filenames: {default: ['mDiffFit_00000228_outfile_0228']}
    out: [out, err, output_files]

  mDiffFit_00000236:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000268/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000236 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000236_outfile_0236\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000236"
      output_filenames: {default: ['mDiffFit_00000236_outfile_0236']}
    out: [out, err, output_files]

  mDiffFit_00000263:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000268/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mDiffFit_00000263 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000263_outfile_0263\": 26455026}' --input-files '[\"mProject_00000269_outfile_0269\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000263"
      output_filenames: {default: ['mDiffFit_00000263_outfile_0263']}
    out: [out, err, output_files]

  mDiffFit_00000237:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000269/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000237 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000237_outfile_0237\": 26455026}' --input-files '[\"mProject_00000276_outfile_0276\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000237"
      output_filenames: {default: ['mDiffFit_00000237_outfile_0237']}
    out: [out, err, output_files]

  mDiffFit_00000260:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000269/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mDiffFit_00000260 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000260_outfile_0260\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000260"
      output_filenames: {default: ['mDiffFit_00000260_outfile_0260']}
    out: [out, err, output_files]

  mDiffFit_00000273:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000269/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mDiffFit_00000273 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000273_outfile_0273\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000273"
      output_filenames: {default: ['mDiffFit_00000273_outfile_0273']}
    out: [out, err, output_files]

  mDiffFit_00000272:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000270/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000272 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000272_outfile_0272\": 26455026}' --input-files '[\"mProject_00000270_outfile_0270\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000272"
      output_filenames: {default: ['mDiffFit_00000272_outfile_0272']}
    out: [out, err, output_files]

  mDiffFit_00000244:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000271/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mDiffFit_00000244 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000244_outfile_0244\": 26455026}' --input-files '[\"mProject_00000271_outfile_0271\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000244"
      output_filenames: {default: ['mDiffFit_00000244_outfile_0244']}
    out: [out, err, output_files]

  mDiffFit_00000289:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000327/output_files
      command: {default: "wfbench --name mDiffFit_00000289 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000289_outfile_0289\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000289"
      output_filenames: {default: ['mDiffFit_00000289_outfile_0289']}
    out: [out, err, output_files]

  mDiffFit_00000315:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000315 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000315_outfile_0315\": 26455026}' --input-files '[\"mProject_00000335_outfile_0335\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000315"
      output_filenames: {default: ['mDiffFit_00000315_outfile_0315']}
    out: [out, err, output_files]

  mDiffFit_00000307:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000317/output_files
      command: {default: "wfbench --name mDiffFit_00000307 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000307_outfile_0307\": 26455026}' --input-files '[\"mProject_00000317_outfile_0317\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000307"
      output_filenames: {default: ['mDiffFit_00000307_outfile_0307']}
    out: [out, err, output_files]

  mDiffFit_00000293:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000316/output_files
      command: {default: "wfbench --name mDiffFit_00000293 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000293_outfile_0293\": 26455026}' --input-files '[\"mProject_00000316_outfile_0316\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000293"
      output_filenames: {default: ['mDiffFit_00000293_outfile_0293']}
    out: [out, err, output_files]

  mDiffFit_00000312:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000312 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000312_outfile_0312\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000312"
      output_filenames: {default: ['mDiffFit_00000312_outfile_0312']}
    out: [out, err, output_files]

  mDiffFit_00000339:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000304/output_files
      command: {default: "wfbench --name mDiffFit_00000339 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000339_outfile_0339\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000339"
      output_filenames: {default: ['mDiffFit_00000339_outfile_0339']}
    out: [out, err, output_files]

  mDiffFit_00000311:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000311 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000311_outfile_0311\": 26455026}' --input-files '[\"mProject_00000330_outfile_0330\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000311"
      output_filenames: {default: ['mDiffFit_00000311_outfile_0311']}
    out: [out, err, output_files]

  mDiffFit_00000340:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mDiffFit_00000340 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000340_outfile_0340\": 26455026}' --input-files '[\"mProject_00000328_outfile_0328\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000340"
      output_filenames: {default: ['mDiffFit_00000340_outfile_0340']}
    out: [out, err, output_files]

  mDiffFit_00000283:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000316/output_files
      command: {default: "wfbench --name mDiffFit_00000283 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000283_outfile_0283\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000316_outfile_0316\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000283"
      output_filenames: {default: ['mDiffFit_00000283_outfile_0283']}
    out: [out, err, output_files]

  mDiffFit_00000286:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000286 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000286_outfile_0286\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000304_outfile_0304\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000286"
      output_filenames: {default: ['mDiffFit_00000286_outfile_0286']}
    out: [out, err, output_files]

  mDiffFit_00000301:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000317/output_files
      command: {default: "wfbench --name mDiffFit_00000301 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000301_outfile_0301\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000301"
      output_filenames: {default: ['mDiffFit_00000301_outfile_0301']}
    out: [out, err, output_files]

  mDiffFit_00000324:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000324 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000324_outfile_0324\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000324"
      output_filenames: {default: ['mDiffFit_00000324_outfile_0324']}
    out: [out, err, output_files]

  mDiffFit_00000323:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000323 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000323_outfile_0323\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000323"
      output_filenames: {default: ['mDiffFit_00000323_outfile_0323']}
    out: [out, err, output_files]

  mDiffFit_00000314:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mDiffFit_00000314 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000314_outfile_0314\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mProject_00000328_outfile_0328\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000314"
      output_filenames: {default: ['mDiffFit_00000314_outfile_0314']}
    out: [out, err, output_files]

  mDiffFit_00000290:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000290 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000290_outfile_0290\": 26455026}' --input-files '[\"mProject_00000316_outfile_0316\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000290"
      output_filenames: {default: ['mDiffFit_00000290_outfile_0290']}
    out: [out, err, output_files]

  mDiffFit_00000297:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000317/output_files
      command: {default: "wfbench --name mDiffFit_00000297 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000297_outfile_0297\": 26455026}' --input-files '[\"mProject_00000316_outfile_0316\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000297"
      output_filenames: {default: ['mDiffFit_00000297_outfile_0297']}
    out: [out, err, output_files]

  mDiffFit_00000299:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000327/output_files
      command: {default: "wfbench --name mDiffFit_00000299 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000299_outfile_0299\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000316_outfile_0316\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000299"
      output_filenames: {default: ['mDiffFit_00000299_outfile_0299']}
    out: [out, err, output_files]

  mDiffFit_00000302:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000302 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000302_outfile_0302\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000316_outfile_0316\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000302"
      output_filenames: {default: ['mDiffFit_00000302_outfile_0302']}
    out: [out, err, output_files]

  mDiffFit_00000320:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000320 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000320_outfile_0320\": 26455026}' --input-files '[\"mProject_00000316_outfile_0316\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000320"
      output_filenames: {default: ['mDiffFit_00000320_outfile_0320']}
    out: [out, err, output_files]

  mDiffFit_00000337:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000316/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mDiffFit_00000337 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000337_outfile_0337\": 26455026}' --input-files '[\"mProject_00000316_outfile_0316\", \"mProject_00000328_outfile_0328\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000337"
      output_filenames: {default: ['mDiffFit_00000337_outfile_0337']}
    out: [out, err, output_files]

  mDiffFit_00000292:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000317/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mDiffFit_00000292 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000292_outfile_0292\": 26455026}' --input-files '[\"mProject_00000328_outfile_0328\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000292"
      output_filenames: {default: ['mDiffFit_00000292_outfile_0292']}
    out: [out, err, output_files]

  mDiffFit_00000300:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000317/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000300 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000300_outfile_0300\": 26455026}' --input-files '[\"mProject_00000330_outfile_0330\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000300"
      output_filenames: {default: ['mDiffFit_00000300_outfile_0300']}
    out: [out, err, output_files]

  mDiffFit_00000321:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000317/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000321 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000321_outfile_0321\": 26455026}' --input-files '[\"mProject_00000335_outfile_0335\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000321"
      output_filenames: {default: ['mDiffFit_00000321_outfile_0321']}
    out: [out, err, output_files]

  mDiffFit_00000326:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000317/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000326 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000326_outfile_0326\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000326"
      output_filenames: {default: ['mDiffFit_00000326_outfile_0326']}
    out: [out, err, output_files]

  mDiffFit_00000336:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000317/output_files
          - mProject_00000327/output_files
      command: {default: "wfbench --name mDiffFit_00000336 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000336_outfile_0336\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000336"
      output_filenames: {default: ['mDiffFit_00000336_outfile_0336']}
    out: [out, err, output_files]

  mDiffFit_00000285:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000327/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000285 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000285_outfile_0285\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000327_outfile_0327\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000285"
      output_filenames: {default: ['mDiffFit_00000285_outfile_0285']}
    out: [out, err, output_files]

  mDiffFit_00000287:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000327/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000287 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000287_outfile_0287\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000287"
      output_filenames: {default: ['mDiffFit_00000287_outfile_0287']}
    out: [out, err, output_files]

  mDiffFit_00000295:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000327/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000295 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000295_outfile_0295\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000295"
      output_filenames: {default: ['mDiffFit_00000295_outfile_0295']}
    out: [out, err, output_files]

  mDiffFit_00000322:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000327/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mDiffFit_00000322 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000322_outfile_0322\": 26455026}' --input-files '[\"mProject_00000327_outfile_0327\", \"mProject_00000328_outfile_0328\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000322"
      output_filenames: {default: ['mDiffFit_00000322_outfile_0322']}
    out: [out, err, output_files]

  mDiffFit_00000296:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000328/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000296 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000296_outfile_0296\": 26455026}' --input-files '[\"mProject_00000328_outfile_0328\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000296"
      output_filenames: {default: ['mDiffFit_00000296_outfile_0296']}
    out: [out, err, output_files]

  mDiffFit_00000319:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000328/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mDiffFit_00000319 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000319_outfile_0319\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000328_outfile_0328\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000319"
      output_filenames: {default: ['mDiffFit_00000319_outfile_0319']}
    out: [out, err, output_files]

  mDiffFit_00000332:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000328/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mDiffFit_00000332 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000332_outfile_0332\": 26455026}' --input-files '[\"mProject_00000328_outfile_0328\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000332"
      output_filenames: {default: ['mDiffFit_00000332_outfile_0332']}
    out: [out, err, output_files]

  mDiffFit_00000331:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000329/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000331 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000331_outfile_0331\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000331"
      output_filenames: {default: ['mDiffFit_00000331_outfile_0331']}
    out: [out, err, output_files]

  mDiffFit_00000303:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000330/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mDiffFit_00000303 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000303_outfile_0303\": 26455026}' --input-files '[\"mProject_00000330_outfile_0330\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000303"
      output_filenames: {default: ['mDiffFit_00000303_outfile_0303']}
    out: [out, err, output_files]

  mDiffFit_00000354:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000370/output_files
      command: {default: "wfbench --name mDiffFit_00000354 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000354_outfile_0354\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000358_outfile_0358\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000354"
      output_filenames: {default: ['mDiffFit_00000354_outfile_0354']}
    out: [out, err, output_files]

  mDiffFit_00000355:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mDiffFit_00000355 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000355_outfile_0355\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000355"
      output_filenames: {default: ['mDiffFit_00000355_outfile_0355']}
    out: [out, err, output_files]

  mDiffFit_00000386:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000373/output_files
      command: {default: "wfbench --name mDiffFit_00000386 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000386_outfile_0386\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mProject_00000373_outfile_0373\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000386"
      output_filenames: {default: ['mDiffFit_00000386_outfile_0386']}
    out: [out, err, output_files]

  mDiffFit_00000365:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000365 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000365_outfile_0365\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000365"
      output_filenames: {default: ['mDiffFit_00000365_outfile_0365']}
    out: [out, err, output_files]

  mDiffFit_00000382:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000382 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000382_outfile_0382\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000382"
      output_filenames: {default: ['mDiffFit_00000382_outfile_0382']}
    out: [out, err, output_files]

  mDiffFit_00000392:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000367/output_files
      command: {default: "wfbench --name mDiffFit_00000392 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000392_outfile_0392\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000358_outfile_0358\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000392"
      output_filenames: {default: ['mDiffFit_00000392_outfile_0392']}
    out: [out, err, output_files]

  mDiffFit_00000378:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000358/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000378 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000378_outfile_0378\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000378"
      output_filenames: {default: ['mDiffFit_00000378_outfile_0378']}
    out: [out, err, output_files]

  mDiffFit_00000353:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000353 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000353_outfile_0353\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000353"
      output_filenames: {default: ['mDiffFit_00000353_outfile_0353']}
    out: [out, err, output_files]

  mDiffFit_00000394:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000373/output_files
      command: {default: "wfbench --name mDiffFit_00000394 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000394_outfile_0394\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000373_outfile_0373\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000394"
      output_filenames: {default: ['mDiffFit_00000394_outfile_0394']}
    out: [out, err, output_files]

  mDiffFit_00000384:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000384 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000384_outfile_0384\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000384"
      output_filenames: {default: ['mDiffFit_00000384_outfile_0384']}
    out: [out, err, output_files]

  mDiffFit_00000387:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000387 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000387_outfile_0387\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000387"
      output_filenames: {default: ['mDiffFit_00000387_outfile_0387']}
    out: [out, err, output_files]

  mDiffFit_00000385:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mDiffFit_00000385 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000385_outfile_0385\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000385"
      output_filenames: {default: ['mDiffFit_00000385_outfile_0385']}
    out: [out, err, output_files]

  mDiffFit_00000402:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000370/output_files
      command: {default: "wfbench --name mDiffFit_00000402 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000402_outfile_0402\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000367_outfile_0367\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000402"
      output_filenames: {default: ['mDiffFit_00000402_outfile_0402']}
    out: [out, err, output_files]

  mDiffFit_00000375:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000367/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000375 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000375_outfile_0375\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000367_outfile_0367\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000375"
      output_filenames: {default: ['mDiffFit_00000375_outfile_0375']}
    out: [out, err, output_files]

  mDiffFit_00000356:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000373/output_files
      command: {default: "wfbench --name mDiffFit_00000356 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000356_outfile_0356\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000373_outfile_0373\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000356"
      output_filenames: {default: ['mDiffFit_00000356_outfile_0356']}
    out: [out, err, output_files]

  mDiffFit_00000357:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000357 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000357_outfile_0357\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000357"
      output_filenames: {default: ['mDiffFit_00000357_outfile_0357']}
    out: [out, err, output_files]

  mDiffFit_00000359:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000359 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000359_outfile_0359\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000359"
      output_filenames: {default: ['mDiffFit_00000359_outfile_0359']}
    out: [out, err, output_files]

  mDiffFit_00000406:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000406 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000406_outfile_0406\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000406"
      output_filenames: {default: ['mDiffFit_00000406_outfile_0406']}
    out: [out, err, output_files]

  mDiffFit_00000393:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mDiffFit_00000393 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000393_outfile_0393\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000393"
      output_filenames: {default: ['mDiffFit_00000393_outfile_0393']}
    out: [out, err, output_files]

  mDiffFit_00000383:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000370/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000383 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000383_outfile_0383\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mProject_00000407_outfile_0407\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000383"
      output_filenames: {default: ['mDiffFit_00000383_outfile_0383']}
    out: [out, err, output_files]

  mDiffFit_00000360:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000373/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000360 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000360_outfile_0360\": 26455026}' --input-files '[\"mProject_00000373_outfile_0373\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000360"
      output_filenames: {default: ['mDiffFit_00000360_outfile_0360']}
    out: [out, err, output_files]

  mDiffFit_00000368:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000373/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000368 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000368_outfile_0368\": 26455026}' --input-files '[\"mProject_00000373_outfile_0373\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000368"
      output_filenames: {default: ['mDiffFit_00000368_outfile_0368']}
    out: [out, err, output_files]

  mDiffFit_00000400:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000373/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mDiffFit_00000400 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000400_outfile_0400\": 26455026}' --input-files '[\"mProject_00000373_outfile_0373\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000400"
      output_filenames: {default: ['mDiffFit_00000400_outfile_0400']}
    out: [out, err, output_files]

  mDiffFit_00000403:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000373/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000403 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000403_outfile_0403\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000373_outfile_0373\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000403"
      output_filenames: {default: ['mDiffFit_00000403_outfile_0403']}
    out: [out, err, output_files]

  mDiffFit_00000398:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000373/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000398 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000398_outfile_0398\": 26455026}' --input-files '[\"mProject_00000373_outfile_0373\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000398"
      output_filenames: {default: ['mDiffFit_00000398_outfile_0398']}
    out: [out, err, output_files]

  mDiffFit_00000369:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000374/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000369 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000369_outfile_0369\": 26455026}' --input-files '[\"mProject_00000409_outfile_0409\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000369"
      output_filenames: {default: ['mDiffFit_00000369_outfile_0369']}
    out: [out, err, output_files]

  mDiffFit_00000408:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000374/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mDiffFit_00000408 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000408_outfile_0408\": 26455026}' --input-files '[\"mProject_00000379_outfile_0379\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000408"
      output_filenames: {default: ['mDiffFit_00000408_outfile_0408']}
    out: [out, err, output_files]

  mDiffFit_00000388:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000374/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000388 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000388_outfile_0388\": 26455026}' --input-files '[\"mProject_00000380_outfile_0380\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000388"
      output_filenames: {default: ['mDiffFit_00000388_outfile_0388']}
    out: [out, err, output_files]

  mDiffFit_00000381:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000374/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000381 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000381_outfile_0381\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000374_outfile_0374\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000381"
      output_filenames: {default: ['mDiffFit_00000381_outfile_0381']}
    out: [out, err, output_files]

  mDiffFit_00000362:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000379/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000362 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000362_outfile_0362\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000362"
      output_filenames: {default: ['mDiffFit_00000362_outfile_0362']}
    out: [out, err, output_files]

  mDiffFit_00000397:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000379/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mDiffFit_00000397 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000397_outfile_0397\": 26455026}' --input-files '[\"mProject_00000379_outfile_0379\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000397"
      output_filenames: {default: ['mDiffFit_00000397_outfile_0397']}
    out: [out, err, output_files]

  mDiffFit_00000401:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000379/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000401 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000401_outfile_0401\": 26455026}' --input-files '[\"mProject_00000409_outfile_0409\", \"mProject_00000379_outfile_0379\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000401"
      output_filenames: {default: ['mDiffFit_00000401_outfile_0401']}
    out: [out, err, output_files]

  mDiffFit_00000390:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000380/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mDiffFit_00000390 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000390_outfile_0390\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000390"
      output_filenames: {default: ['mDiffFit_00000390_outfile_0390']}
    out: [out, err, output_files]

  mDiffFit_00000404:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000380/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000404 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000404_outfile_0404\": 26455026}' --input-files '[\"mProject_00000409_outfile_0409\", \"mProject_00000380_outfile_0380\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000404"
      output_filenames: {default: ['mDiffFit_00000404_outfile_0404']}
    out: [out, err, output_files]

  mDiffFit_00000376:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000407/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mDiffFit_00000376 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000376_outfile_0376\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mProject_00000409_outfile_0409\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000376"
      output_filenames: {default: ['mDiffFit_00000376_outfile_0376']}
    out: [out, err, output_files]

  mDiffFit_00000425:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mDiffFit_00000425 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000425_outfile_0425\": 26455026}' --input-files '[\"mProject_00000427_outfile_0427\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000425"
      output_filenames: {default: ['mDiffFit_00000425_outfile_0425']}
    out: [out, err, output_files]

  mDiffFit_00000451:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000451 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000451_outfile_0451\": 26455026}' --input-files '[\"mProject_00000427_outfile_0427\", \"mProject_00000471_outfile_0471\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000451"
      output_filenames: {default: ['mDiffFit_00000451_outfile_0451']}
    out: [out, err, output_files]

  mDiffFit_00000443:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000443 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000443_outfile_0443\": 26455026}' --input-files '[\"mProject_00000427_outfile_0427\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000443"
      output_filenames: {default: ['mDiffFit_00000443_outfile_0443']}
    out: [out, err, output_files]

  mDiffFit_00000429:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000452/output_files
      command: {default: "wfbench --name mDiffFit_00000429 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000429_outfile_0429\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000427_outfile_0427\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000429"
      output_filenames: {default: ['mDiffFit_00000429_outfile_0429']}
    out: [out, err, output_files]

  mDiffFit_00000448:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000448 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000448_outfile_0448\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000427_outfile_0427\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000448"
      output_filenames: {default: ['mDiffFit_00000448_outfile_0448']}
    out: [out, err, output_files]

  mDiffFit_00000475:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000440/output_files
      command: {default: "wfbench --name mDiffFit_00000475 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000475_outfile_0475\": 26455026}' --input-files '[\"mProject_00000427_outfile_0427\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000475"
      output_filenames: {default: ['mDiffFit_00000475_outfile_0475']}
    out: [out, err, output_files]

  mDiffFit_00000447:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000447 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000447_outfile_0447\": 26455026}' --input-files '[\"mProject_00000427_outfile_0427\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000447"
      output_filenames: {default: ['mDiffFit_00000447_outfile_0447']}
    out: [out, err, output_files]

  mDiffFit_00000476:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000476 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000476_outfile_0476\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000427_outfile_0427\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000476"
      output_filenames: {default: ['mDiffFit_00000476_outfile_0476']}
    out: [out, err, output_files]

  mDiffFit_00000419:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000452/output_files
      command: {default: "wfbench --name mDiffFit_00000419 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000419_outfile_0419\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000419"
      output_filenames: {default: ['mDiffFit_00000419_outfile_0419']}
    out: [out, err, output_files]

  mDiffFit_00000422:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000422 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000422_outfile_0422\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000422"
      output_filenames: {default: ['mDiffFit_00000422_outfile_0422']}
    out: [out, err, output_files]

  mDiffFit_00000437:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000437 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000437_outfile_0437\": 26455026}' --input-files '[\"mProject_00000440_outfile_0440\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000437"
      output_filenames: {default: ['mDiffFit_00000437_outfile_0437']}
    out: [out, err, output_files]

  mDiffFit_00000460:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000460 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000460_outfile_0460\": 26455026}' --input-files '[\"mProject_00000471_outfile_0471\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000460"
      output_filenames: {default: ['mDiffFit_00000460_outfile_0460']}
    out: [out, err, output_files]

  mDiffFit_00000459:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000459 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000459_outfile_0459\": 26455026}' --input-files '[\"mProject_00000466_outfile_0466\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000459"
      output_filenames: {default: ['mDiffFit_00000459_outfile_0459']}
    out: [out, err, output_files]

  mDiffFit_00000450:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000450 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000450_outfile_0450\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000450"
      output_filenames: {default: ['mDiffFit_00000450_outfile_0450']}
    out: [out, err, output_files]

  mDiffFit_00000426:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000426 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000426_outfile_0426\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000426"
      output_filenames: {default: ['mDiffFit_00000426_outfile_0426']}
    out: [out, err, output_files]

  mDiffFit_00000433:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mDiffFit_00000433 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000433_outfile_0433\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000433"
      output_filenames: {default: ['mDiffFit_00000433_outfile_0433']}
    out: [out, err, output_files]

  mDiffFit_00000435:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mDiffFit_00000435 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000435_outfile_0435\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000435"
      output_filenames: {default: ['mDiffFit_00000435_outfile_0435']}
    out: [out, err, output_files]

  mDiffFit_00000438:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000438 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000438_outfile_0438\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000465_outfile_0465\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000438"
      output_filenames: {default: ['mDiffFit_00000438_outfile_0438']}
    out: [out, err, output_files]

  mDiffFit_00000456:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000456 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000456_outfile_0456\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000471_outfile_0471\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000456"
      output_filenames: {default: ['mDiffFit_00000456_outfile_0456']}
    out: [out, err, output_files]

  mDiffFit_00000473:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000452/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000473 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000473_outfile_0473\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mProject_00000464_outfile_0464\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000473"
      output_filenames: {default: ['mDiffFit_00000473_outfile_0473']}
    out: [out, err, output_files]

  mDiffFit_00000428:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000453/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000428 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000428_outfile_0428\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000428"
      output_filenames: {default: ['mDiffFit_00000428_outfile_0428']}
    out: [out, err, output_files]

  mDiffFit_00000436:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000453/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000436 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000436_outfile_0436\": 26455026}' --input-files '[\"mProject_00000466_outfile_0466\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000436"
      output_filenames: {default: ['mDiffFit_00000436_outfile_0436']}
    out: [out, err, output_files]

  mDiffFit_00000457:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000453/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000457 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000457_outfile_0457\": 26455026}' --input-files '[\"mProject_00000471_outfile_0471\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000457"
      output_filenames: {default: ['mDiffFit_00000457_outfile_0457']}
    out: [out, err, output_files]

  mDiffFit_00000462:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000453/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000462 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000462_outfile_0462\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000462"
      output_filenames: {default: ['mDiffFit_00000462_outfile_0462']}
    out: [out, err, output_files]

  mDiffFit_00000472:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000453/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mDiffFit_00000472 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000472_outfile_0472\": 26455026}' --input-files '[\"mProject_00000463_outfile_0463\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000472"
      output_filenames: {default: ['mDiffFit_00000472_outfile_0472']}
    out: [out, err, output_files]

  mDiffFit_00000421:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000463/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000421 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000421_outfile_0421\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000421"
      output_filenames: {default: ['mDiffFit_00000421_outfile_0421']}
    out: [out, err, output_files]

  mDiffFit_00000423:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000463/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000423 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000423_outfile_0423\": 26455026}' --input-files '[\"mProject_00000471_outfile_0471\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000423"
      output_filenames: {default: ['mDiffFit_00000423_outfile_0423']}
    out: [out, err, output_files]

  mDiffFit_00000431:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000463/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000431 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000431_outfile_0431\": 26455026}' --input-files '[\"mProject_00000463_outfile_0463\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000431"
      output_filenames: {default: ['mDiffFit_00000431_outfile_0431']}
    out: [out, err, output_files]

  mDiffFit_00000458:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000463/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mDiffFit_00000458 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000458_outfile_0458\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000458"
      output_filenames: {default: ['mDiffFit_00000458_outfile_0458']}
    out: [out, err, output_files]

  mDiffFit_00000432:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000464/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000432 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000432_outfile_0432\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000471_outfile_0471\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000432"
      output_filenames: {default: ['mDiffFit_00000432_outfile_0432']}
    out: [out, err, output_files]

  mDiffFit_00000455:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000464/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mDiffFit_00000455 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000455_outfile_0455\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000465_outfile_0465\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000455"
      output_filenames: {default: ['mDiffFit_00000455_outfile_0455']}
    out: [out, err, output_files]

  mDiffFit_00000468:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000464/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mDiffFit_00000468 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000468_outfile_0468\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000468"
      output_filenames: {default: ['mDiffFit_00000468_outfile_0468']}
    out: [out, err, output_files]

  mDiffFit_00000467:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000465/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000467 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000467_outfile_0467\": 26455026}' --input-files '[\"mProject_00000465_outfile_0465\", \"mProject_00000471_outfile_0471\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000467"
      output_filenames: {default: ['mDiffFit_00000467_outfile_0467']}
    out: [out, err, output_files]

  mDiffFit_00000439:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000466/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mDiffFit_00000439 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000439_outfile_0439\": 26455026}' --input-files '[\"mProject_00000471_outfile_0471\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000439"
      output_filenames: {default: ['mDiffFit_00000439_outfile_0439']}
    out: [out, err, output_files]

  mConcatFit_00000046:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000010/output_files
          - mDiffFit_00000011/output_files
          - mDiffFit_00000012/output_files
          - mDiffFit_00000013/output_files
          - mDiffFit_00000014/output_files
          - mDiffFit_00000015/output_files
          - mDiffFit_00000016/output_files
          - mDiffFit_00000017/output_files
          - mDiffFit_00000018/output_files
          - mDiffFit_00000019/output_files
          - mDiffFit_00000020/output_files
          - mDiffFit_00000021/output_files
          - mDiffFit_00000022/output_files
          - mDiffFit_00000023/output_files
          - mDiffFit_00000024/output_files
          - mDiffFit_00000025/output_files
          - mDiffFit_00000026/output_files
          - mDiffFit_00000027/output_files
          - mDiffFit_00000028/output_files
          - mDiffFit_00000029/output_files
          - mDiffFit_00000030/output_files
          - mDiffFit_00000031/output_files
          - mDiffFit_00000032/output_files
          - mDiffFit_00000033/output_files
          - mDiffFit_00000034/output_files
          - mDiffFit_00000035/output_files
          - mDiffFit_00000036/output_files
          - mDiffFit_00000037/output_files
          - mDiffFit_00000038/output_files
          - mDiffFit_00000039/output_files
          - mDiffFit_00000040/output_files
          - mDiffFit_00000041/output_files
          - mDiffFit_00000042/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000188/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000190/output_files
          - mDiffFit_00000191/output_files
          - mDiffFit_00000194/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000196/output_files
          - mDiffFit_00000410/output_files
          - mDiffFit_00000411/output_files
          - mDiffFit_00000412/output_files
          - mDiffFit_00000413/output_files
          - mDiffFit_00000414/output_files
          - mDiffFit_00000415/output_files
          - mDiffFit_00000417/output_files
          - mDiffFit_00000487/output_files
          - mDiffFit_00000488/output_files
          - mDiffFit_00000489/output_files
          - mDiffFit_00000490/output_files
          - mDiffFit_00000491/output_files
          - mDiffFit_00000494/output_files
          - mDiffFit_00000495/output_files
      command: {default: "wfbench --name mConcatFit_00000046 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000046_outfile_0046\": 26455026}' --input-files '[\"mDiffFit_00000026_outfile_0026\", \"mDiffFit_00000041_outfile_0041\", \"mDiffFit_00000038_outfile_0038\", \"mDiffFit_00000194_outfile_0194\", \"mDiffFit_00000490_outfile_0490\", \"mDiffFit_00000039_outfile_0039\", \"mDiffFit_00000017_outfile_0017\", \"mDiffFit_00000415_outfile_0415\", \"mDiffFit_00000025_outfile_0025\", \"mDiffFit_00000014_outfile_0014\", \"mDiffFit_00000491_outfile_0491\", \"mDiffFit_00000012_outfile_0012\", \"mDiffFit_00000011_outfile_0011\", \"mDiffFit_00000032_outfile_0032\", \"mDiffFit_00000188_outfile_0188\", \"mDiffFit_00000189_outfile_0189\", \"mDiffFit_00000020_outfile_0020\", \"mDiffFit_00000029_outfile_0029\", \"mDiffFit_00000030_outfile_0030\", \"mDiffFit_00000036_outfile_0036\", \"mDiffFit_00000023_outfile_0023\", \"mDiffFit_00000195_outfile_0195\", \"mDiffFit_00000413_outfile_0413\", \"mDiffFit_00000487_outfile_0487\", \"mDiffFit_00000411_outfile_0411\", \"mDiffFit_00000042_outfile_0042\", \"mDiffFit_00000037_outfile_0037\", \"mDiffFit_00000024_outfile_0024\", \"mDiffFit_00000034_outfile_0034\", \"mDiffFit_00000040_outfile_0040\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000013_outfile_0013\", \"mDiffFit_00000010_outfile_0010\", \"mDiffFit_00000021_outfile_0021\", \"mDiffFit_00000414_outfile_0414\", \"mDiffFit_00000495_outfile_0495\", \"mDiffFit_00000031_outfile_0031\", \"mDiffFit_00000027_outfile_0027\", \"mDiffFit_00000019_outfile_0019\", \"mDiffFit_00000022_outfile_0022\", \"mDiffFit_00000045_outfile_0045\", \"mDiffFit_00000018_outfile_0018\", \"mDiffFit_00000190_outfile_0190\", \"mDiffFit_00000191_outfile_0191\", \"mDiffFit_00000196_outfile_0196\", \"mDiffFit_00000417_outfile_0417\", \"mDiffFit_00000033_outfile_0033\", \"mDiffFit_00000035_outfile_0035\", \"mDiffFit_00000489_outfile_0489\", \"mDiffFit_00000494_outfile_0494\", \"mDiffFit_00000410_outfile_0410\", \"mDiffFit_00000043_outfile_0043\", \"mDiffFit_00000488_outfile_0488\", \"mDiffFit_00000028_outfile_0028\", \"mDiffFit_00000412_outfile_0412\", \"mDiffFit_00000016_outfile_0016\", \"mDiffFit_00000015_outfile_0015\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000046"
      output_filenames: {default: ['mConcatFit_00000046_outfile_0046']}
    out: [out, err, output_files]

  mImgtbl_00000057:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000048/output_files
          - mBackground_00000049/output_files
          - mBackground_00000050/output_files
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mBackground_00000055/output_files
          - mBackground_00000056/output_files
          - mBackground_00000193/output_files
          - mBackground_00000418/output_files
          - mBackground_00000493/output_files
      command: {default: "wfbench --name mImgtbl_00000057 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000057_outfile_0057\": 26455026}' --input-files '[\"mBackground_00000049_outfile_0049\", \"mBackground_00000050_outfile_0050\", \"mBackground_00000048_outfile_0048\", \"mBackground_00000056_outfile_0056\", \"mBackground_00000418_outfile_0418\", \"mBackground_00000493_outfile_0493\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000193_outfile_0193\", \"mBackground_00000055_outfile_0055\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000051_outfile_0051\", \"mBackground_00000052_outfile_0052\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000057"
      output_filenames: {default: ['mImgtbl_00000057_outfile_0057']}
    out: [out, err, output_files]

  mConcatFit_00000361:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000188/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000190/output_files
          - mDiffFit_00000191/output_files
          - mDiffFit_00000194/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000196/output_files
          - mDiffFit_00000353/output_files
          - mDiffFit_00000354/output_files
          - mDiffFit_00000355/output_files
          - mDiffFit_00000356/output_files
          - mDiffFit_00000357/output_files
          - mDiffFit_00000359/output_files
          - mDiffFit_00000360/output_files
          - mDiffFit_00000362/output_files
          - mDiffFit_00000365/output_files
          - mDiffFit_00000368/output_files
          - mDiffFit_00000369/output_files
          - mDiffFit_00000375/output_files
          - mDiffFit_00000376/output_files
          - mDiffFit_00000378/output_files
          - mDiffFit_00000381/output_files
          - mDiffFit_00000382/output_files
          - mDiffFit_00000383/output_files
          - mDiffFit_00000384/output_files
          - mDiffFit_00000385/output_files
          - mDiffFit_00000386/output_files
          - mDiffFit_00000387/output_files
          - mDiffFit_00000388/output_files
          - mDiffFit_00000390/output_files
          - mDiffFit_00000392/output_files
          - mDiffFit_00000393/output_files
          - mDiffFit_00000394/output_files
          - mDiffFit_00000397/output_files
          - mDiffFit_00000398/output_files
          - mDiffFit_00000399/output_files
          - mDiffFit_00000400/output_files
          - mDiffFit_00000401/output_files
          - mDiffFit_00000402/output_files
          - mDiffFit_00000403/output_files
          - mDiffFit_00000404/output_files
          - mDiffFit_00000406/output_files
          - mDiffFit_00000408/output_files
      command: {default: "wfbench --name mConcatFit_00000361 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000361_outfile_0361\": 26455026}' --input-files '[\"mDiffFit_00000408_outfile_0408\", \"mDiffFit_00000368_outfile_0368\", \"mDiffFit_00000384_outfile_0384\", \"mDiffFit_00000398_outfile_0398\", \"mDiffFit_00000355_outfile_0355\", \"mDiffFit_00000194_outfile_0194\", \"mDiffFit_00000356_outfile_0356\", \"mDiffFit_00000382_outfile_0382\", \"mDiffFit_00000393_outfile_0393\", \"mDiffFit_00000188_outfile_0188\", \"mDiffFit_00000189_outfile_0189\", \"mDiffFit_00000360_outfile_0360\", \"mDiffFit_00000397_outfile_0397\", \"mDiffFit_00000353_outfile_0353\", \"mDiffFit_00000386_outfile_0386\", \"mDiffFit_00000392_outfile_0392\", \"mDiffFit_00000406_outfile_0406\", \"mDiffFit_00000385_outfile_0385\", \"mDiffFit_00000387_outfile_0387\", \"mDiffFit_00000390_outfile_0390\", \"mDiffFit_00000195_outfile_0195\", \"mDiffFit_00000378_outfile_0378\", \"mDiffFit_00000376_outfile_0376\", \"mDiffFit_00000369_outfile_0369\", \"mDiffFit_00000375_outfile_0375\", \"mDiffFit_00000359_outfile_0359\", \"mDiffFit_00000362_outfile_0362\", \"mDiffFit_00000383_outfile_0383\", \"mDiffFit_00000357_outfile_0357\", \"mDiffFit_00000399_outfile_0399\", \"mDiffFit_00000404_outfile_0404\", \"mDiffFit_00000365_outfile_0365\", \"mDiffFit_00000191_outfile_0191\", \"mDiffFit_00000190_outfile_0190\", \"mDiffFit_00000196_outfile_0196\", \"mDiffFit_00000394_outfile_0394\", \"mDiffFit_00000388_outfile_0388\", \"mDiffFit_00000401_outfile_0401\", \"mDiffFit_00000381_outfile_0381\", \"mDiffFit_00000354_outfile_0354\", \"mDiffFit_00000400_outfile_0400\", \"mDiffFit_00000402_outfile_0402\", \"mDiffFit_00000403_outfile_0403\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000361"
      output_filenames: {default: ['mConcatFit_00000361_outfile_0361']}
    out: [out, err, output_files]

  mConcatFit_00000105:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000069/output_files
          - mDiffFit_00000070/output_files
          - mDiffFit_00000071/output_files
          - mDiffFit_00000072/output_files
          - mDiffFit_00000073/output_files
          - mDiffFit_00000074/output_files
          - mDiffFit_00000075/output_files
          - mDiffFit_00000076/output_files
          - mDiffFit_00000077/output_files
          - mDiffFit_00000078/output_files
          - mDiffFit_00000079/output_files
          - mDiffFit_00000080/output_files
          - mDiffFit_00000081/output_files
          - mDiffFit_00000082/output_files
          - mDiffFit_00000083/output_files
          - mDiffFit_00000084/output_files
          - mDiffFit_00000085/output_files
          - mDiffFit_00000086/output_files
          - mDiffFit_00000087/output_files
          - mDiffFit_00000088/output_files
          - mDiffFit_00000089/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000091/output_files
          - mDiffFit_00000092/output_files
          - mDiffFit_00000093/output_files
          - mDiffFit_00000094/output_files
          - mDiffFit_00000095/output_files
          - mDiffFit_00000096/output_files
          - mDiffFit_00000097/output_files
          - mDiffFit_00000098/output_files
          - mDiffFit_00000099/output_files
          - mDiffFit_00000100/output_files
          - mDiffFit_00000101/output_files
          - mDiffFit_00000102/output_files
          - mDiffFit_00000103/output_files
          - mDiffFit_00000104/output_files
          - mDiffFit_00000180/output_files
          - mDiffFit_00000181/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000183/output_files
          - mDiffFit_00000184/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000187/output_files
          - mDiffFit_00000207/output_files
          - mDiffFit_00000208/output_files
          - mDiffFit_00000209/output_files
          - mDiffFit_00000210/output_files
          - mDiffFit_00000211/output_files
          - mDiffFit_00000212/output_files
          - mDiffFit_00000214/output_files
      command: {default: "wfbench --name mConcatFit_00000105 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000105_outfile_0105\": 26455026}' --input-files '[\"mDiffFit_00000095_outfile_0095\", \"mDiffFit_00000090_outfile_0090\", \"mDiffFit_00000073_outfile_0073\", \"mDiffFit_00000210_outfile_0210\", \"mDiffFit_00000076_outfile_0076\", \"mDiffFit_00000093_outfile_0093\", \"mDiffFit_00000103_outfile_0103\", \"mDiffFit_00000079_outfile_0079\", \"mDiffFit_00000094_outfile_0094\", \"mDiffFit_00000212_outfile_0212\", \"mDiffFit_00000087_outfile_0087\", \"mDiffFit_00000084_outfile_0084\", \"mDiffFit_00000083_outfile_0083\", \"mDiffFit_00000081_outfile_0081\", \"mDiffFit_00000181_outfile_0181\", \"mDiffFit_00000104_outfile_0104\", \"mDiffFit_00000099_outfile_0099\", \"mDiffFit_00000208_outfile_0208\", \"mDiffFit_00000102_outfile_0102\", \"mDiffFit_00000097_outfile_0097\", \"mDiffFit_00000092_outfile_0092\", \"mDiffFit_00000187_outfile_0187\", \"mDiffFit_00000072_outfile_0072\", \"mDiffFit_00000100_outfile_0100\", \"mDiffFit_00000085_outfile_0085\", \"mDiffFit_00000082_outfile_0082\", \"mDiffFit_00000069_outfile_0069\", \"mDiffFit_00000185_outfile_0185\", \"mDiffFit_00000183_outfile_0183\", \"mDiffFit_00000101_outfile_0101\", \"mDiffFit_00000182_outfile_0182\", \"mDiffFit_00000077_outfile_0077\", \"mDiffFit_00000075_outfile_0075\", \"mDiffFit_00000086_outfile_0086\", \"mDiffFit_00000089_outfile_0089\", \"mDiffFit_00000074_outfile_0074\", \"mDiffFit_00000070_outfile_0070\", \"mDiffFit_00000096_outfile_0096\", \"mDiffFit_00000209_outfile_0209\", \"mDiffFit_00000080_outfile_0080\", \"mDiffFit_00000078_outfile_0078\", \"mDiffFit_00000207_outfile_0207\", \"mDiffFit_00000211_outfile_0211\", \"mDiffFit_00000214_outfile_0214\", \"mDiffFit_00000180_outfile_0180\", \"mDiffFit_00000184_outfile_0184\", \"mDiffFit_00000088_outfile_0088\", \"mDiffFit_00000098_outfile_0098\", \"mDiffFit_00000071_outfile_0071\", \"mDiffFit_00000091_outfile_0091\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000105"
      output_filenames: {default: ['mConcatFit_00000105_outfile_0105']}
    out: [out, err, output_files]

  mImgtbl_00000116:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000107/output_files
          - mBackground_00000108/output_files
          - mBackground_00000109/output_files
          - mBackground_00000110/output_files
          - mBackground_00000111/output_files
          - mBackground_00000112/output_files
          - mBackground_00000113/output_files
          - mBackground_00000114/output_files
          - mBackground_00000115/output_files
          - mBackground_00000186/output_files
          - mBackground_00000213/output_files
      command: {default: "wfbench --name mImgtbl_00000116 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000116_outfile_0116\": 26455026}' --input-files '[\"mBackground_00000107_outfile_0107\", \"mBackground_00000113_outfile_0113\", \"mBackground_00000186_outfile_0186\", \"mBackground_00000108_outfile_0108\", \"mBackground_00000111_outfile_0111\", \"mBackground_00000112_outfile_0112\", \"mBackground_00000115_outfile_0115\", \"mBackground_00000213_outfile_0213\", \"mBackground_00000110_outfile_0110\", \"mBackground_00000114_outfile_0114\", \"mBackground_00000109_outfile_0109\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000116"
      output_filenames: {default: ['mImgtbl_00000116_outfile_0116']}
    out: [out, err, output_files]

  mConcatFit_00000164:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000128/output_files
          - mDiffFit_00000129/output_files
          - mDiffFit_00000130/output_files
          - mDiffFit_00000131/output_files
          - mDiffFit_00000132/output_files
          - mDiffFit_00000133/output_files
          - mDiffFit_00000134/output_files
          - mDiffFit_00000135/output_files
          - mDiffFit_00000136/output_files
          - mDiffFit_00000137/output_files
          - mDiffFit_00000138/output_files
          - mDiffFit_00000139/output_files
          - mDiffFit_00000140/output_files
          - mDiffFit_00000141/output_files
          - mDiffFit_00000142/output_files
          - mDiffFit_00000143/output_files
          - mDiffFit_00000144/output_files
          - mDiffFit_00000145/output_files
          - mDiffFit_00000146/output_files
          - mDiffFit_00000147/output_files
          - mDiffFit_00000148/output_files
          - mDiffFit_00000149/output_files
          - mDiffFit_00000150/output_files
          - mDiffFit_00000151/output_files
          - mDiffFit_00000152/output_files
          - mDiffFit_00000153/output_files
          - mDiffFit_00000154/output_files
          - mDiffFit_00000155/output_files
          - mDiffFit_00000156/output_files
          - mDiffFit_00000157/output_files
          - mDiffFit_00000158/output_files
          - mDiffFit_00000159/output_files
          - mDiffFit_00000160/output_files
          - mDiffFit_00000161/output_files
          - mDiffFit_00000162/output_files
          - mDiffFit_00000163/output_files
          - mDiffFit_00000199/output_files
          - mDiffFit_00000200/output_files
          - mDiffFit_00000201/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000204/output_files
          - mDiffFit_00000205/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000221/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000223/output_files
          - mDiffFit_00000342/output_files
          - mDiffFit_00000343/output_files
          - mDiffFit_00000344/output_files
          - mDiffFit_00000347/output_files
          - mDiffFit_00000348/output_files
          - mDiffFit_00000349/output_files
          - mDiffFit_00000350/output_files
          - mDiffFit_00000478/output_files
          - mDiffFit_00000479/output_files
          - mDiffFit_00000481/output_files
          - mDiffFit_00000482/output_files
          - mDiffFit_00000483/output_files
          - mDiffFit_00000484/output_files
          - mDiffFit_00000485/output_files
      command: {default: "wfbench --name mConcatFit_00000164 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000164_outfile_0164\": 26455026}' --input-files '[\"mDiffFit_00000159_outfile_0159\", \"mDiffFit_00000142_outfile_0142\", \"mDiffFit_00000205_outfile_0205\", \"mDiffFit_00000144_outfile_0144\", \"mDiffFit_00000217_outfile_0217\", \"mDiffFit_00000141_outfile_0141\", \"mDiffFit_00000220_outfile_0220\", \"mDiffFit_00000157_outfile_0157\", \"mDiffFit_00000343_outfile_0343\", \"mDiffFit_00000153_outfile_0153\", \"mDiffFit_00000156_outfile_0156\", \"mDiffFit_00000136_outfile_0136\", \"mDiffFit_00000350_outfile_0350\", \"mDiffFit_00000484_outfile_0484\", \"mDiffFit_00000135_outfile_0135\", \"mDiffFit_00000222_outfile_0222\", \"mDiffFit_00000134_outfile_0134\", \"mDiffFit_00000150_outfile_0150\", \"mDiffFit_00000158_outfile_0158\", \"mDiffFit_00000143_outfile_0143\", \"mDiffFit_00000163_outfile_0163\", \"mDiffFit_00000204_outfile_0204\", \"mDiffFit_00000215_outfile_0215\", \"mDiffFit_00000154_outfile_0154\", \"mDiffFit_00000481_outfile_0481\", \"mDiffFit_00000131_outfile_0131\", \"mDiffFit_00000200_outfile_0200\", \"mDiffFit_00000162_outfile_0162\", \"mDiffFit_00000203_outfile_0203\", \"mDiffFit_00000349_outfile_0349\", \"mDiffFit_00000342_outfile_0342\", \"mDiffFit_00000138_outfile_0138\", \"mDiffFit_00000128_outfile_0128\", \"mDiffFit_00000223_outfile_0223\", \"mDiffFit_00000482_outfile_0482\", \"mDiffFit_00000347_outfile_0347\", \"mDiffFit_00000149_outfile_0149\", \"mDiffFit_00000146_outfile_0146\", \"mDiffFit_00000199_outfile_0199\", \"mDiffFit_00000485_outfile_0485\", \"mDiffFit_00000137_outfile_0137\", \"mDiffFit_00000161_outfile_0161\", \"mDiffFit_00000160_outfile_0160\", \"mDiffFit_00000130_outfile_0130\", \"mDiffFit_00000201_outfile_0201\", \"mDiffFit_00000133_outfile_0133\", \"mDiffFit_00000202_outfile_0202\", \"mDiffFit_00000147_outfile_0147\", \"mDiffFit_00000478_outfile_0478\", \"mDiffFit_00000155_outfile_0155\", \"mDiffFit_00000152_outfile_0152\", \"mDiffFit_00000148_outfile_0148\", \"mDiffFit_00000483_outfile_0483\", \"mDiffFit_00000479_outfile_0479\", \"mDiffFit_00000140_outfile_0140\", \"mDiffFit_00000145_outfile_0145\", \"mDiffFit_00000221_outfile_0221\", \"mDiffFit_00000348_outfile_0348\", \"mDiffFit_00000344_outfile_0344\", \"mDiffFit_00000151_outfile_0151\", \"mDiffFit_00000132_outfile_0132\", \"mDiffFit_00000129_outfile_0129\", \"mDiffFit_00000216_outfile_0216\", \"mDiffFit_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000164"
      output_filenames: {default: ['mConcatFit_00000164_outfile_0164']}
    out: [out, err, output_files]

  mImgtbl_00000175:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000166/output_files
          - mBackground_00000167/output_files
          - mBackground_00000168/output_files
          - mBackground_00000169/output_files
          - mBackground_00000170/output_files
          - mBackground_00000171/output_files
          - mBackground_00000172/output_files
          - mBackground_00000173/output_files
          - mBackground_00000174/output_files
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000345/output_files
          - mBackground_00000486/output_files
      command: {default: "wfbench --name mImgtbl_00000175 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000175_outfile_0175\": 26455026}' --input-files '[\"mBackground_00000174_outfile_0174\", \"mBackground_00000167_outfile_0167\", \"mBackground_00000166_outfile_0166\", \"mBackground_00000486_outfile_0486\", \"mBackground_00000173_outfile_0173\", \"mBackground_00000172_outfile_0172\", \"mBackground_00000345_outfile_0345\", \"mBackground_00000170_outfile_0170\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000168_outfile_0168\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000171_outfile_0171\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000175"
      output_filenames: {default: ['mImgtbl_00000175_outfile_0175']}
    out: [out, err, output_files]

  mConcatFit_00000259:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000199/output_files
          - mDiffFit_00000200/output_files
          - mDiffFit_00000201/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000204/output_files
          - mDiffFit_00000205/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000221/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000223/output_files
          - mDiffFit_00000224/output_files
          - mDiffFit_00000226/output_files
          - mDiffFit_00000227/output_files
          - mDiffFit_00000228/output_files
          - mDiffFit_00000230/output_files
          - mDiffFit_00000231/output_files
          - mDiffFit_00000233/output_files
          - mDiffFit_00000234/output_files
          - mDiffFit_00000236/output_files
          - mDiffFit_00000237/output_files
          - mDiffFit_00000238/output_files
          - mDiffFit_00000240/output_files
          - mDiffFit_00000241/output_files
          - mDiffFit_00000242/output_files
          - mDiffFit_00000243/output_files
          - mDiffFit_00000244/output_files
          - mDiffFit_00000247/output_files
          - mDiffFit_00000248/output_files
          - mDiffFit_00000252/output_files
          - mDiffFit_00000253/output_files
          - mDiffFit_00000255/output_files
          - mDiffFit_00000256/output_files
          - mDiffFit_00000260/output_files
          - mDiffFit_00000261/output_files
          - mDiffFit_00000262/output_files
          - mDiffFit_00000263/output_files
          - mDiffFit_00000264/output_files
          - mDiffFit_00000265/output_files
          - mDiffFit_00000267/output_files
          - mDiffFit_00000272/output_files
          - mDiffFit_00000273/output_files
          - mDiffFit_00000275/output_files
          - mDiffFit_00000277/output_files
          - mDiffFit_00000278/output_files
          - mDiffFit_00000280/output_files
          - mDiffFit_00000281/output_files
      command: {default: "wfbench --name mConcatFit_00000259 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000259_outfile_0259\": 26455026}' --input-files '[\"mDiffFit_00000247_outfile_0247\", \"mDiffFit_00000205_outfile_0205\", \"mDiffFit_00000217_outfile_0217\", \"mDiffFit_00000220_outfile_0220\", \"mDiffFit_00000227_outfile_0227\", \"mDiffFit_00000275_outfile_0275\", \"mDiffFit_00000248_outfile_0248\", \"mDiffFit_00000230_outfile_0230\", \"mDiffFit_00000236_outfile_0236\", \"mDiffFit_00000278_outfile_0278\", \"mDiffFit_00000243_outfile_0243\", \"mDiffFit_00000222_outfile_0222\", \"mDiffFit_00000261_outfile_0261\", \"mDiffFit_00000215_outfile_0215\", \"mDiffFit_00000204_outfile_0204\", \"mDiffFit_00000253_outfile_0253\", \"mDiffFit_00000228_outfile_0228\", \"mDiffFit_00000241_outfile_0241\", \"mDiffFit_00000264_outfile_0264\", \"mDiffFit_00000203_outfile_0203\", \"mDiffFit_00000200_outfile_0200\", \"mDiffFit_00000277_outfile_0277\", \"mDiffFit_00000267_outfile_0267\", \"mDiffFit_00000233_outfile_0233\", \"mDiffFit_00000223_outfile_0223\", \"mDiffFit_00000265_outfile_0265\", \"mDiffFit_00000262_outfile_0262\", \"mDiffFit_00000252_outfile_0252\", \"mDiffFit_00000226_outfile_0226\", \"mDiffFit_00000234_outfile_0234\", \"mDiffFit_00000242_outfile_0242\", \"mDiffFit_00000199_outfile_0199\", \"mDiffFit_00000281_outfile_0281\", \"mDiffFit_00000263_outfile_0263\", \"mDiffFit_00000201_outfile_0201\", \"mDiffFit_00000272_outfile_0272\", \"mDiffFit_00000237_outfile_0237\", \"mDiffFit_00000202_outfile_0202\", \"mDiffFit_00000260_outfile_0260\", \"mDiffFit_00000231_outfile_0231\", \"mDiffFit_00000244_outfile_0244\", \"mDiffFit_00000256_outfile_0256\", \"mDiffFit_00000255_outfile_0255\", \"mDiffFit_00000224_outfile_0224\", \"mDiffFit_00000273_outfile_0273\", \"mDiffFit_00000280_outfile_0280\", \"mDiffFit_00000238_outfile_0238\", \"mDiffFit_00000221_outfile_0221\", \"mDiffFit_00000240_outfile_0240\", \"mDiffFit_00000216_outfile_0216\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000259"
      output_filenames: {default: ['mConcatFit_00000259_outfile_0259']}
    out: [out, err, output_files]

  mConcatFit_00000318:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000199/output_files
          - mDiffFit_00000200/output_files
          - mDiffFit_00000201/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000204/output_files
          - mDiffFit_00000205/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000221/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000223/output_files
          - mDiffFit_00000283/output_files
          - mDiffFit_00000285/output_files
          - mDiffFit_00000286/output_files
          - mDiffFit_00000287/output_files
          - mDiffFit_00000289/output_files
          - mDiffFit_00000290/output_files
          - mDiffFit_00000292/output_files
          - mDiffFit_00000293/output_files
          - mDiffFit_00000295/output_files
          - mDiffFit_00000296/output_files
          - mDiffFit_00000297/output_files
          - mDiffFit_00000299/output_files
          - mDiffFit_00000300/output_files
          - mDiffFit_00000301/output_files
          - mDiffFit_00000302/output_files
          - mDiffFit_00000303/output_files
          - mDiffFit_00000306/output_files
          - mDiffFit_00000307/output_files
          - mDiffFit_00000311/output_files
          - mDiffFit_00000312/output_files
          - mDiffFit_00000314/output_files
          - mDiffFit_00000315/output_files
          - mDiffFit_00000319/output_files
          - mDiffFit_00000320/output_files
          - mDiffFit_00000321/output_files
          - mDiffFit_00000322/output_files
          - mDiffFit_00000323/output_files
          - mDiffFit_00000324/output_files
          - mDiffFit_00000326/output_files
          - mDiffFit_00000331/output_files
          - mDiffFit_00000332/output_files
          - mDiffFit_00000334/output_files
          - mDiffFit_00000336/output_files
          - mDiffFit_00000337/output_files
          - mDiffFit_00000339/output_files
          - mDiffFit_00000340/output_files
      command: {default: "wfbench --name mConcatFit_00000318 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000318_outfile_0318\": 26455026}' --input-files '[\"mDiffFit_00000205_outfile_0205\", \"mDiffFit_00000217_outfile_0217\", \"mDiffFit_00000220_outfile_0220\", \"mDiffFit_00000321_outfile_0321\", \"mDiffFit_00000306_outfile_0306\", \"mDiffFit_00000320_outfile_0320\", \"mDiffFit_00000299_outfile_0299\", \"mDiffFit_00000307_outfile_0307\", \"mDiffFit_00000334_outfile_0334\", \"mDiffFit_00000222_outfile_0222\", \"mDiffFit_00000292_outfile_0292\", \"mDiffFit_00000314_outfile_0314\", \"mDiffFit_00000215_outfile_0215\", \"mDiffFit_00000204_outfile_0204\", \"mDiffFit_00000295_outfile_0295\", \"mDiffFit_00000331_outfile_0331\", \"mDiffFit_00000290_outfile_0290\", \"mDiffFit_00000339_outfile_0339\", \"mDiffFit_00000203_outfile_0203\", \"mDiffFit_00000200_outfile_0200\", \"mDiffFit_00000340_outfile_0340\", \"mDiffFit_00000322_outfile_0322\", \"mDiffFit_00000296_outfile_0296\", \"mDiffFit_00000311_outfile_0311\", \"mDiffFit_00000223_outfile_0223\", \"mDiffFit_00000293_outfile_0293\", \"mDiffFit_00000326_outfile_0326\", \"mDiffFit_00000199_outfile_0199\", \"mDiffFit_00000323_outfile_0323\", \"mDiffFit_00000312_outfile_0312\", \"mDiffFit_00000201_outfile_0201\", \"mDiffFit_00000302_outfile_0302\", \"mDiffFit_00000202_outfile_0202\", \"mDiffFit_00000283_outfile_0283\", \"mDiffFit_00000286_outfile_0286\", \"mDiffFit_00000289_outfile_0289\", \"mDiffFit_00000285_outfile_0285\", \"mDiffFit_00000303_outfile_0303\", \"mDiffFit_00000337_outfile_0337\", \"mDiffFit_00000332_outfile_0332\", \"mDiffFit_00000324_outfile_0324\", \"mDiffFit_00000336_outfile_0336\", \"mDiffFit_00000315_outfile_0315\", \"mDiffFit_00000300_outfile_0300\", \"mDiffFit_00000301_outfile_0301\", \"mDiffFit_00000221_outfile_0221\", \"mDiffFit_00000216_outfile_0216\", \"mDiffFit_00000319_outfile_0319\", \"mDiffFit_00000297_outfile_0297\", \"mDiffFit_00000287_outfile_0287\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000318"
      output_filenames: {default: ['mConcatFit_00000318_outfile_0318']}
    out: [out, err, output_files]

  mConcatFit_00000454:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000199/output_files
          - mDiffFit_00000200/output_files
          - mDiffFit_00000201/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000204/output_files
          - mDiffFit_00000205/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000221/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000223/output_files
          - mDiffFit_00000342/output_files
          - mDiffFit_00000343/output_files
          - mDiffFit_00000344/output_files
          - mDiffFit_00000347/output_files
          - mDiffFit_00000348/output_files
          - mDiffFit_00000349/output_files
          - mDiffFit_00000350/output_files
          - mDiffFit_00000419/output_files
          - mDiffFit_00000421/output_files
          - mDiffFit_00000422/output_files
          - mDiffFit_00000423/output_files
          - mDiffFit_00000425/output_files
          - mDiffFit_00000426/output_files
          - mDiffFit_00000428/output_files
          - mDiffFit_00000429/output_files
          - mDiffFit_00000431/output_files
          - mDiffFit_00000432/output_files
          - mDiffFit_00000433/output_files
          - mDiffFit_00000435/output_files
          - mDiffFit_00000436/output_files
          - mDiffFit_00000437/output_files
          - mDiffFit_00000438/output_files
          - mDiffFit_00000439/output_files
          - mDiffFit_00000442/output_files
          - mDiffFit_00000443/output_files
          - mDiffFit_00000447/output_files
          - mDiffFit_00000448/output_files
          - mDiffFit_00000450/output_files
          - mDiffFit_00000451/output_files
          - mDiffFit_00000455/output_files
          - mDiffFit_00000456/output_files
          - mDiffFit_00000457/output_files
          - mDiffFit_00000458/output_files
          - mDiffFit_00000459/output_files
          - mDiffFit_00000460/output_files
          - mDiffFit_00000462/output_files
          - mDiffFit_00000467/output_files
          - mDiffFit_00000468/output_files
          - mDiffFit_00000470/output_files
          - mDiffFit_00000472/output_files
          - mDiffFit_00000473/output_files
          - mDiffFit_00000475/output_files
          - mDiffFit_00000476/output_files
      command: {default: "wfbench --name mConcatFit_00000454 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000454_outfile_0454\": 26455026}' --input-files '[\"mDiffFit_00000448_outfile_0448\", \"mDiffFit_00000205_outfile_0205\", \"mDiffFit_00000217_outfile_0217\", \"mDiffFit_00000220_outfile_0220\", \"mDiffFit_00000343_outfile_0343\", \"mDiffFit_00000436_outfile_0436\", \"mDiffFit_00000457_outfile_0457\", \"mDiffFit_00000468_outfile_0468\", \"mDiffFit_00000470_outfile_0470\", \"mDiffFit_00000422_outfile_0422\", \"mDiffFit_00000456_outfile_0456\", \"mDiffFit_00000350_outfile_0350\", \"mDiffFit_00000458_outfile_0458\", \"mDiffFit_00000222_outfile_0222\", \"mDiffFit_00000433_outfile_0433\", \"mDiffFit_00000460_outfile_0460\", \"mDiffFit_00000215_outfile_0215\", \"mDiffFit_00000204_outfile_0204\", \"mDiffFit_00000429_outfile_0429\", \"mDiffFit_00000432_outfile_0432\", \"mDiffFit_00000472_outfile_0472\", \"mDiffFit_00000459_outfile_0459\", \"mDiffFit_00000203_outfile_0203\", \"mDiffFit_00000200_outfile_0200\", \"mDiffFit_00000439_outfile_0439\", \"mDiffFit_00000349_outfile_0349\", \"mDiffFit_00000451_outfile_0451\", \"mDiffFit_00000342_outfile_0342\", \"mDiffFit_00000428_outfile_0428\", \"mDiffFit_00000223_outfile_0223\", \"mDiffFit_00000423_outfile_0423\", \"mDiffFit_00000435_outfile_0435\", \"mDiffFit_00000347_outfile_0347\", \"mDiffFit_00000426_outfile_0426\", \"mDiffFit_00000425_outfile_0425\", \"mDiffFit_00000438_outfile_0438\", \"mDiffFit_00000199_outfile_0199\", \"mDiffFit_00000443_outfile_0443\", \"mDiffFit_00000455_outfile_0455\", \"mDiffFit_00000201_outfile_0201\", \"mDiffFit_00000476_outfile_0476\", \"mDiffFit_00000202_outfile_0202\", \"mDiffFit_00000447_outfile_0447\", \"mDiffFit_00000450_outfile_0450\", \"mDiffFit_00000419_outfile_0419\", \"mDiffFit_00000421_outfile_0421\", \"mDiffFit_00000442_outfile_0442\", \"mDiffFit_00000467_outfile_0467\", \"mDiffFit_00000437_outfile_0437\", \"mDiffFit_00000431_outfile_0431\", \"mDiffFit_00000475_outfile_0475\", \"mDiffFit_00000221_outfile_0221\", \"mDiffFit_00000473_outfile_0473\", \"mDiffFit_00000348_outfile_0348\", \"mDiffFit_00000344_outfile_0344\", \"mDiffFit_00000216_outfile_0216\", \"mDiffFit_00000462_outfile_0462\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000454"
      output_filenames: {default: ['mConcatFit_00000454_outfile_0454']}
    out: [out, err, output_files]

  mImgtbl_00000351:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000193/output_files
          - mBackground_00000363/output_files
          - mBackground_00000364/output_files
          - mBackground_00000366/output_files
          - mBackground_00000371/output_files
          - mBackground_00000372/output_files
          - mBackground_00000377/output_files
          - mBackground_00000389/output_files
          - mBackground_00000395/output_files
          - mBackground_00000396/output_files
      command: {default: "wfbench --name mImgtbl_00000351 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000351_outfile_0351\": 26455026}' --input-files '[\"mBackground_00000366_outfile_0366\", \"mBackground_00000363_outfile_0363\", \"mBackground_00000377_outfile_0377\", \"mBackground_00000395_outfile_0395\", \"mBackground_00000364_outfile_0364\", \"mBackground_00000389_outfile_0389\", \"mBackground_00000372_outfile_0372\", \"mBackground_00000371_outfile_0371\", \"mBackground_00000193_outfile_0193\", \"mBackground_00000396_outfile_0396\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000351"
      output_filenames: {default: ['mImgtbl_00000351_outfile_0351']}
    out: [out, err, output_files]

  mImgtbl_00000249:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000225/output_files
          - mBackground_00000229/output_files
          - mBackground_00000235/output_files
          - mBackground_00000246/output_files
          - mBackground_00000250/output_files
          - mBackground_00000254/output_files
          - mBackground_00000266/output_files
          - mBackground_00000274/output_files
          - mBackground_00000279/output_files
      command: {default: "wfbench --name mImgtbl_00000249 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000249_outfile_0249\": 26455026}' --input-files '[\"mBackground_00000225_outfile_0225\", \"mBackground_00000250_outfile_0250\", \"mBackground_00000254_outfile_0254\", \"mBackground_00000229_outfile_0229\", \"mBackground_00000235_outfile_0235\", \"mBackground_00000246_outfile_0246\", \"mBackground_00000279_outfile_0279\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000266_outfile_0266\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000274_outfile_0274\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000249"
      output_filenames: {default: ['mImgtbl_00000249_outfile_0249']}
    out: [out, err, output_files]

  mImgtbl_00000308:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000284/output_files
          - mBackground_00000288/output_files
          - mBackground_00000294/output_files
          - mBackground_00000305/output_files
          - mBackground_00000309/output_files
          - mBackground_00000313/output_files
          - mBackground_00000325/output_files
          - mBackground_00000333/output_files
          - mBackground_00000338/output_files
      command: {default: "wfbench --name mImgtbl_00000308 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000308_outfile_0308\": 26455026}' --input-files '[\"mBackground_00000338_outfile_0338\", \"mBackground_00000288_outfile_0288\", \"mBackground_00000309_outfile_0309\", \"mBackground_00000313_outfile_0313\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000305_outfile_0305\", \"mBackground_00000333_outfile_0333\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000284_outfile_0284\", \"mBackground_00000294_outfile_0294\", \"mBackground_00000325_outfile_0325\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000308"
      output_filenames: {default: ['mImgtbl_00000308_outfile_0308']}
    out: [out, err, output_files]

  mImgtbl_00000444:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000345/output_files
          - mBackground_00000420/output_files
          - mBackground_00000424/output_files
          - mBackground_00000430/output_files
          - mBackground_00000441/output_files
          - mBackground_00000445/output_files
          - mBackground_00000449/output_files
          - mBackground_00000461/output_files
          - mBackground_00000469/output_files
          - mBackground_00000474/output_files
      command: {default: "wfbench --name mImgtbl_00000444 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000444_outfile_0444\": 26455026}' --input-files '[\"mBackground_00000445_outfile_0445\", \"mBackground_00000424_outfile_0424\", \"mBackground_00000441_outfile_0441\", \"mBackground_00000420_outfile_0420\", \"mBackground_00000461_outfile_0461\", \"mBackground_00000345_outfile_0345\", \"mBackground_00000469_outfile_0469\", \"mBackground_00000449_outfile_0449\", \"mBackground_00000474_outfile_0474\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000430_outfile_0430\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000444"
      output_filenames: {default: ['mImgtbl_00000444_outfile_0444']}
    out: [out, err, output_files]

  mAdd_00000058:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000048/output_files
          - mBackground_00000049/output_files
          - mBackground_00000050/output_files
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mBackground_00000055/output_files
          - mBackground_00000056/output_files
          - mImgtbl_00000057/output_files
          - mBackground_00000193/output_files
          - mBackground_00000418/output_files
          - mBackground_00000493/output_files
      command: {default: "wfbench --name mAdd_00000058 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000058_outfile_0058\": 26455026}' --input-files '[\"mImgtbl_00000057_outfile_0057\", \"mBackground_00000049_outfile_0049\", \"mBackground_00000050_outfile_0050\", \"mBackground_00000048_outfile_0048\", \"mBackground_00000056_outfile_0056\", \"mBackground_00000418_outfile_0418\", \"mBackground_00000493_outfile_0493\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000193_outfile_0193\", \"mBackground_00000055_outfile_0055\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000051_outfile_0051\", \"mBackground_00000052_outfile_0052\"]'"}
      step_name:
        valueFrom: "mAdd_00000058"
      output_filenames: {default: ['mAdd_00000058_outfile_0058']}
    out: [out, err, output_files]

  mAdd_00000117:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000107/output_files
          - mBackground_00000108/output_files
          - mBackground_00000109/output_files
          - mBackground_00000110/output_files
          - mBackground_00000111/output_files
          - mBackground_00000112/output_files
          - mBackground_00000113/output_files
          - mBackground_00000114/output_files
          - mBackground_00000115/output_files
          - mImgtbl_00000116/output_files
          - mBackground_00000186/output_files
          - mBackground_00000213/output_files
      command: {default: "wfbench --name mAdd_00000117 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000117_outfile_0117\": 26455026}' --input-files '[\"mBackground_00000107_outfile_0107\", \"mBackground_00000113_outfile_0113\", \"mImgtbl_00000116_outfile_0116\", \"mBackground_00000186_outfile_0186\", \"mBackground_00000108_outfile_0108\", \"mBackground_00000111_outfile_0111\", \"mBackground_00000112_outfile_0112\", \"mBackground_00000115_outfile_0115\", \"mBackground_00000213_outfile_0213\", \"mBackground_00000110_outfile_0110\", \"mBackground_00000114_outfile_0114\", \"mBackground_00000109_outfile_0109\"]'"}
      step_name:
        valueFrom: "mAdd_00000117"
      output_filenames: {default: ['mAdd_00000117_outfile_0117']}
    out: [out, err, output_files]

  mAdd_00000176:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000166/output_files
          - mBackground_00000167/output_files
          - mBackground_00000168/output_files
          - mBackground_00000169/output_files
          - mBackground_00000170/output_files
          - mBackground_00000171/output_files
          - mBackground_00000172/output_files
          - mBackground_00000173/output_files
          - mBackground_00000174/output_files
          - mImgtbl_00000175/output_files
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000345/output_files
          - mBackground_00000486/output_files
      command: {default: "wfbench --name mAdd_00000176 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000176_outfile_0176\": 26455026}' --input-files '[\"mBackground_00000174_outfile_0174\", \"mBackground_00000167_outfile_0167\", \"mBackground_00000166_outfile_0166\", \"mImgtbl_00000175_outfile_0175\", \"mBackground_00000173_outfile_0173\", \"mBackground_00000172_outfile_0172\", \"mBackground_00000345_outfile_0345\", \"mBackground_00000486_outfile_0486\", \"mBackground_00000170_outfile_0170\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000168_outfile_0168\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000171_outfile_0171\"]'"}
      step_name:
        valueFrom: "mAdd_00000176"
      output_filenames: {default: ['mAdd_00000176_outfile_0176']}
    out: [out, err, output_files]

  mAdd_00000405:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000193/output_files
          - mImgtbl_00000351/output_files
          - mBackground_00000363/output_files
          - mBackground_00000364/output_files
          - mBackground_00000366/output_files
          - mBackground_00000371/output_files
          - mBackground_00000372/output_files
          - mBackground_00000377/output_files
          - mBackground_00000389/output_files
          - mBackground_00000395/output_files
          - mBackground_00000396/output_files
      command: {default: "wfbench --name mAdd_00000405 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000405_outfile_0405\": 26455026}' --input-files '[\"mBackground_00000366_outfile_0366\", \"mBackground_00000396_outfile_0396\", \"mBackground_00000363_outfile_0363\", \"mBackground_00000377_outfile_0377\", \"mBackground_00000395_outfile_0395\", \"mBackground_00000364_outfile_0364\", \"mBackground_00000389_outfile_0389\", \"mBackground_00000372_outfile_0372\", \"mBackground_00000371_outfile_0371\", \"mBackground_00000193_outfile_0193\", \"mImgtbl_00000351_outfile_0351\"]'"}
      step_name:
        valueFrom: "mAdd_00000405"
      output_filenames: {default: ['mAdd_00000405_outfile_0405']}
    out: [out, err, output_files]

  mAdd_00000282:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000225/output_files
          - mBackground_00000229/output_files
          - mBackground_00000235/output_files
          - mBackground_00000246/output_files
          - mImgtbl_00000249/output_files
          - mBackground_00000250/output_files
          - mBackground_00000254/output_files
          - mBackground_00000266/output_files
          - mBackground_00000274/output_files
          - mBackground_00000279/output_files
      command: {default: "wfbench --name mAdd_00000282 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000282_outfile_0282\": 26455026}' --input-files '[\"mBackground_00000225_outfile_0225\", \"mBackground_00000250_outfile_0250\", \"mBackground_00000254_outfile_0254\", \"mBackground_00000229_outfile_0229\", \"mImgtbl_00000249_outfile_0249\", \"mBackground_00000235_outfile_0235\", \"mBackground_00000246_outfile_0246\", \"mBackground_00000279_outfile_0279\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000266_outfile_0266\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000274_outfile_0274\"]'"}
      step_name:
        valueFrom: "mAdd_00000282"
      output_filenames: {default: ['mAdd_00000282_outfile_0282']}
    out: [out, err, output_files]

  mAdd_00000341:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000284/output_files
          - mBackground_00000288/output_files
          - mBackground_00000294/output_files
          - mBackground_00000305/output_files
          - mImgtbl_00000308/output_files
          - mBackground_00000309/output_files
          - mBackground_00000313/output_files
          - mBackground_00000325/output_files
          - mBackground_00000333/output_files
          - mBackground_00000338/output_files
      command: {default: "wfbench --name mAdd_00000341 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000341_outfile_0341\": 26455026}' --input-files '[\"mBackground_00000338_outfile_0338\", \"mImgtbl_00000308_outfile_0308\", \"mBackground_00000288_outfile_0288\", \"mBackground_00000309_outfile_0309\", \"mBackground_00000313_outfile_0313\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000305_outfile_0305\", \"mBackground_00000333_outfile_0333\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000284_outfile_0284\", \"mBackground_00000294_outfile_0294\", \"mBackground_00000325_outfile_0325\"]'"}
      step_name:
        valueFrom: "mAdd_00000341"
      output_filenames: {default: ['mAdd_00000341_outfile_0341']}
    out: [out, err, output_files]

  mAdd_00000477:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000198/output_files
          - mBackground_00000218/output_files
          - mBackground_00000345/output_files
          - mBackground_00000420/output_files
          - mBackground_00000424/output_files
          - mBackground_00000430/output_files
          - mBackground_00000441/output_files
          - mImgtbl_00000444/output_files
          - mBackground_00000445/output_files
          - mBackground_00000449/output_files
          - mBackground_00000461/output_files
          - mBackground_00000469/output_files
          - mBackground_00000474/output_files
      command: {default: "wfbench --name mAdd_00000477 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000477_outfile_0477\": 26455026}' --input-files '[\"mBackground_00000445_outfile_0445\", \"mBackground_00000424_outfile_0424\", \"mBackground_00000441_outfile_0441\", \"mImgtbl_00000444_outfile_0444\", \"mBackground_00000420_outfile_0420\", \"mBackground_00000461_outfile_0461\", \"mBackground_00000345_outfile_0345\", \"mBackground_00000469_outfile_0469\", \"mBackground_00000449_outfile_0449\", \"mBackground_00000474_outfile_0474\", \"mBackground_00000218_outfile_0218\", \"mBackground_00000198_outfile_0198\", \"mBackground_00000430_outfile_0430\"]'"}
      step_name:
        valueFrom: "mAdd_00000477"
      output_filenames: {default: ['mAdd_00000477_outfile_0477']}
    out: [out, err, output_files]

  mBgModel_00000047:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000046/output_files
      command: {default: "wfbench --name mBgModel_00000047 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000047_outfile_0047\": 26455026}' --input-files '[\"mConcatFit_00000046_outfile_0046\"]'"}
      step_name:
        valueFrom: "mBgModel_00000047"
      output_filenames: {default: ['mBgModel_00000047_outfile_0047']}
    out: [out, err, output_files]

  mBgModel_00000352:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000361/output_files
      command: {default: "wfbench --name mBgModel_00000352 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000352_outfile_0352\": 26455026}' --input-files '[\"mConcatFit_00000361_outfile_0361\"]'"}
      step_name:
        valueFrom: "mBgModel_00000352"
      output_filenames: {default: ['mBgModel_00000352_outfile_0352']}
    out: [out, err, output_files]

  mBgModel_00000106:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000105/output_files
      command: {default: "wfbench --name mBgModel_00000106 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000106_outfile_0106\": 26455026}' --input-files '[\"mConcatFit_00000105_outfile_0105\"]'"}
      step_name:
        valueFrom: "mBgModel_00000106"
      output_filenames: {default: ['mBgModel_00000106_outfile_0106']}
    out: [out, err, output_files]

  mBgModel_00000165:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000164/output_files
      command: {default: "wfbench --name mBgModel_00000165 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000165_outfile_0165\": 26455026}' --input-files '[\"mConcatFit_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mBgModel_00000165"
      output_filenames: {default: ['mBgModel_00000165_outfile_0165']}
    out: [out, err, output_files]

  mBgModel_00000251:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000259/output_files
      command: {default: "wfbench --name mBgModel_00000251 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000251_outfile_0251\": 26455026}' --input-files '[\"mConcatFit_00000259_outfile_0259\"]'"}
      step_name:
        valueFrom: "mBgModel_00000251"
      output_filenames: {default: ['mBgModel_00000251_outfile_0251']}
    out: [out, err, output_files]

  mBgModel_00000310:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000318/output_files
      command: {default: "wfbench --name mBgModel_00000310 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000310_outfile_0310\": 26455026}' --input-files '[\"mConcatFit_00000318_outfile_0318\"]'"}
      step_name:
        valueFrom: "mBgModel_00000310"
      output_filenames: {default: ['mBgModel_00000310_outfile_0310']}
    out: [out, err, output_files]

  mBgModel_00000446:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000454/output_files
      command: {default: "wfbench --name mBgModel_00000446 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000446_outfile_0446\": 26455026}' --input-files '[\"mConcatFit_00000454_outfile_0454\"]'"}
      step_name:
        valueFrom: "mBgModel_00000446"
      output_filenames: {default: ['mBgModel_00000446_outfile_0446']}
    out: [out, err, output_files]

  mBackground_00000048:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000048 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000048_outfile_0048\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mBackground_00000048"
      output_filenames: {default: ['mBackground_00000048_outfile_0048']}
    out: [out, err, output_files]

  mBackground_00000049:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000049 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000049_outfile_0049\": 26455026}' --input-files '[\"mProject_00000002_outfile_0002\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000049"
      output_filenames: {default: ['mBackground_00000049_outfile_0049']}
    out: [out, err, output_files]

  mBackground_00000050:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000050 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000050_outfile_0050\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mBackground_00000050"
      output_filenames: {default: ['mBackground_00000050_outfile_0050']}
    out: [out, err, output_files]

  mBackground_00000051:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000051 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000051_outfile_0051\": 26455026}' --input-files '[\"mProject_00000004_outfile_0004\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000051"
      output_filenames: {default: ['mBackground_00000051_outfile_0051']}
    out: [out, err, output_files]

  mBackground_00000052:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000052 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000052_outfile_0052\": 26455026}' --input-files '[\"mProject_00000005_outfile_0005\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000052"
      output_filenames: {default: ['mBackground_00000052_outfile_0052']}
    out: [out, err, output_files]

  mBackground_00000053:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000053 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000053_outfile_0053\": 26455026}' --input-files '[\"mProject_00000006_outfile_0006\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000053"
      output_filenames: {default: ['mBackground_00000053_outfile_0053']}
    out: [out, err, output_files]

  mBackground_00000054:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000054 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000054_outfile_0054\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mBackground_00000054"
      output_filenames: {default: ['mBackground_00000054_outfile_0054']}
    out: [out, err, output_files]

  mBackground_00000055:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000055 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000055_outfile_0055\": 26455026}' --input-files '[\"mProject_00000008_outfile_0008\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000055"
      output_filenames: {default: ['mBackground_00000055_outfile_0055']}
    out: [out, err, output_files]

  mBackground_00000056:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000009/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000056 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000056_outfile_0056\": 26455026}' --input-files '[\"mProject_00000009_outfile_0009\", \"mBgModel_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mBackground_00000056"
      output_filenames: {default: ['mBackground_00000056_outfile_0056']}
    out: [out, err, output_files]

  mBackground_00000107:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000107 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000107_outfile_0107\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mBackground_00000107"
      output_filenames: {default: ['mBackground_00000107_outfile_0107']}
    out: [out, err, output_files]

  mBackground_00000108:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000108 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000108_outfile_0108\": 26455026}' --input-files '[\"mProject_00000061_outfile_0061\", \"mBgModel_00000106_outfile_0106\"]'"}
      step_name:
        valueFrom: "mBackground_00000108"
      output_filenames: {default: ['mBackground_00000108_outfile_0108']}
    out: [out, err, output_files]

  mBackground_00000109:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000109 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000109_outfile_0109\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mBackground_00000109"
      output_filenames: {default: ['mBackground_00000109_outfile_0109']}
    out: [out, err, output_files]

  mBackground_00000110:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000110 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000110_outfile_0110\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000063_outfile_0063\"]'"}
      step_name:
        valueFrom: "mBackground_00000110"
      output_filenames: {default: ['mBackground_00000110_outfile_0110']}
    out: [out, err, output_files]

  mBackground_00000111:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000111 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000111_outfile_0111\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mBackground_00000111"
      output_filenames: {default: ['mBackground_00000111_outfile_0111']}
    out: [out, err, output_files]

  mBackground_00000112:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000112 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000112_outfile_0112\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mBackground_00000112"
      output_filenames: {default: ['mBackground_00000112_outfile_0112']}
    out: [out, err, output_files]

  mBackground_00000113:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000113 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000113_outfile_0113\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mBackground_00000113"
      output_filenames: {default: ['mBackground_00000113_outfile_0113']}
    out: [out, err, output_files]

  mBackground_00000114:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000114 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000114_outfile_0114\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mBackground_00000114"
      output_filenames: {default: ['mBackground_00000114_outfile_0114']}
    out: [out, err, output_files]

  mBackground_00000115:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000068/output_files
          - mBgModel_00000106/output_files
      command: {default: "wfbench --name mBackground_00000115 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000115_outfile_0115\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mBackground_00000115"
      output_filenames: {default: ['mBackground_00000115_outfile_0115']}
    out: [out, err, output_files]

  mBackground_00000166:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000166 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000166_outfile_0166\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000119_outfile_0119\"]'"}
      step_name:
        valueFrom: "mBackground_00000166"
      output_filenames: {default: ['mBackground_00000166_outfile_0166']}
    out: [out, err, output_files]

  mBackground_00000167:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000167 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000167_outfile_0167\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000120_outfile_0120\"]'"}
      step_name:
        valueFrom: "mBackground_00000167"
      output_filenames: {default: ['mBackground_00000167_outfile_0167']}
    out: [out, err, output_files]

  mBackground_00000168:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000168 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000168_outfile_0168\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mBackground_00000168"
      output_filenames: {default: ['mBackground_00000168_outfile_0168']}
    out: [out, err, output_files]

  mBackground_00000169:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000169 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000169_outfile_0169\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000122_outfile_0122\"]'"}
      step_name:
        valueFrom: "mBackground_00000169"
      output_filenames: {default: ['mBackground_00000169_outfile_0169']}
    out: [out, err, output_files]

  mBackground_00000170:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000170 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000170_outfile_0170\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mBackground_00000170"
      output_filenames: {default: ['mBackground_00000170_outfile_0170']}
    out: [out, err, output_files]

  mBackground_00000171:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000171 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000171_outfile_0171\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mBackground_00000171"
      output_filenames: {default: ['mBackground_00000171_outfile_0171']}
    out: [out, err, output_files]

  mBackground_00000172:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000172 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000172_outfile_0172\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000125_outfile_0125\"]'"}
      step_name:
        valueFrom: "mBackground_00000172"
      output_filenames: {default: ['mBackground_00000172_outfile_0172']}
    out: [out, err, output_files]

  mBackground_00000173:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000173 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000173_outfile_0173\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000126_outfile_0126\"]'"}
      step_name:
        valueFrom: "mBackground_00000173"
      output_filenames: {default: ['mBackground_00000173_outfile_0173']}
    out: [out, err, output_files]

  mBackground_00000174:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000127/output_files
          - mBgModel_00000165/output_files
      command: {default: "wfbench --name mBackground_00000174 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000174_outfile_0174\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mBackground_00000174"
      output_filenames: {default: ['mBackground_00000174_outfile_0174']}
    out: [out, err, output_files]

  mBackground_00000186:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000106/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mBackground_00000186 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000186_outfile_0186\": 26455026}' --input-files '[\"mProject_00000179_outfile_0179\", \"mBgModel_00000106_outfile_0106\"]'"}
      step_name:
        valueFrom: "mBackground_00000186"
      output_filenames: {default: ['mBackground_00000186_outfile_0186']}
    out: [out, err, output_files]

  mBackground_00000193:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000192/output_files
          - mBgModel_00000352/output_files
      command: {default: "wfbench --name mBackground_00000193 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000193_outfile_0193\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000192_outfile_0192\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000193"
      output_filenames: {default: ['mBackground_00000193_outfile_0193']}
    out: [out, err, output_files]

  mBackground_00000198:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000165/output_files
          - mProject_00000197/output_files
          - mBgModel_00000251/output_files
          - mBgModel_00000310/output_files
          - mBgModel_00000446/output_files
      command: {default: "wfbench --name mBackground_00000198 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000198_outfile_0198\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mBgModel_00000165_outfile_0165\", \"mProject_00000197_outfile_0197\", \"mBgModel_00000310_outfile_0310\", \"mBgModel_00000446_outfile_0446\"]'"}
      step_name:
        valueFrom: "mBackground_00000198"
      output_filenames: {default: ['mBackground_00000198_outfile_0198']}
    out: [out, err, output_files]

  mBackground_00000213:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000106/output_files
          - mProject_00000206/output_files
      command: {default: "wfbench --name mBackground_00000213 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000213_outfile_0213\": 26455026}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000213"
      output_filenames: {default: ['mBackground_00000213_outfile_0213']}
    out: [out, err, output_files]

  mBackground_00000218:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000165/output_files
          - mProject_00000219/output_files
          - mBgModel_00000251/output_files
          - mBgModel_00000310/output_files
          - mBgModel_00000446/output_files
      command: {default: "wfbench --name mBackground_00000218 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000218_outfile_0218\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mBgModel_00000165_outfile_0165\", \"mBgModel_00000310_outfile_0310\", \"mBgModel_00000446_outfile_0446\", \"mProject_00000219_outfile_0219\"]'"}
      step_name:
        valueFrom: "mBackground_00000218"
      output_filenames: {default: ['mBackground_00000218_outfile_0218']}
    out: [out, err, output_files]

  mBackground_00000254:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000232/output_files
          - mBgModel_00000251/output_files
      command: {default: "wfbench --name mBackground_00000254 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000254_outfile_0254\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000232_outfile_0232\"]'"}
      step_name:
        valueFrom: "mBackground_00000254"
      output_filenames: {default: ['mBackground_00000254_outfile_0254']}
    out: [out, err, output_files]

  mBackground_00000246:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000245/output_files
          - mBgModel_00000251/output_files
      command: {default: "wfbench --name mBackground_00000246 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000246_outfile_0246\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000245_outfile_0245\"]'"}
      step_name:
        valueFrom: "mBackground_00000246"
      output_filenames: {default: ['mBackground_00000246_outfile_0246']}
    out: [out, err, output_files]

  mBackground_00000250:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000257/output_files
      command: {default: "wfbench --name mBackground_00000250 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000250_outfile_0250\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000257_outfile_0257\"]'"}
      step_name:
        valueFrom: "mBackground_00000250"
      output_filenames: {default: ['mBackground_00000250_outfile_0250']}
    out: [out, err, output_files]

  mBackground_00000235:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000258/output_files
      command: {default: "wfbench --name mBackground_00000235 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000235_outfile_0235\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000258_outfile_0258\"]'"}
      step_name:
        valueFrom: "mBackground_00000235"
      output_filenames: {default: ['mBackground_00000235_outfile_0235']}
    out: [out, err, output_files]

  mBackground_00000229:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000268/output_files
      command: {default: "wfbench --name mBackground_00000229 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000229_outfile_0229\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000268_outfile_0268\"]'"}
      step_name:
        valueFrom: "mBackground_00000229"
      output_filenames: {default: ['mBackground_00000229_outfile_0229']}
    out: [out, err, output_files]

  mBackground_00000279:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000269/output_files
      command: {default: "wfbench --name mBackground_00000279 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000279_outfile_0279\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000269_outfile_0269\"]'"}
      step_name:
        valueFrom: "mBackground_00000279"
      output_filenames: {default: ['mBackground_00000279_outfile_0279']}
    out: [out, err, output_files]

  mBackground_00000274:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000270/output_files
      command: {default: "wfbench --name mBackground_00000274 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000274_outfile_0274\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000270_outfile_0270\"]'"}
      step_name:
        valueFrom: "mBackground_00000274"
      output_filenames: {default: ['mBackground_00000274_outfile_0274']}
    out: [out, err, output_files]

  mBackground_00000225:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000271/output_files
      command: {default: "wfbench --name mBackground_00000225 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000225_outfile_0225\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000271_outfile_0271\"]'"}
      step_name:
        valueFrom: "mBackground_00000225"
      output_filenames: {default: ['mBackground_00000225_outfile_0225']}
    out: [out, err, output_files]

  mBackground_00000266:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000251/output_files
          - mProject_00000276/output_files
      command: {default: "wfbench --name mBackground_00000266 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000266_outfile_0266\": 26455026}' --input-files '[\"mBgModel_00000251_outfile_0251\", \"mProject_00000276_outfile_0276\"]'"}
      step_name:
        valueFrom: "mBackground_00000266"
      output_filenames: {default: ['mBackground_00000266_outfile_0266']}
    out: [out, err, output_files]

  mBackground_00000313:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000291/output_files
          - mBgModel_00000310/output_files
      command: {default: "wfbench --name mBackground_00000313 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000313_outfile_0313\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mBackground_00000313"
      output_filenames: {default: ['mBackground_00000313_outfile_0313']}
    out: [out, err, output_files]

  mBackground_00000305:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000304/output_files
          - mBgModel_00000310/output_files
      command: {default: "wfbench --name mBackground_00000305 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000305_outfile_0305\": 26455026}' --input-files '[\"mProject_00000304_outfile_0304\", \"mBgModel_00000310_outfile_0310\"]'"}
      step_name:
        valueFrom: "mBackground_00000305"
      output_filenames: {default: ['mBackground_00000305_outfile_0305']}
    out: [out, err, output_files]

  mBackground_00000309:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000316/output_files
      command: {default: "wfbench --name mBackground_00000309 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000309_outfile_0309\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000316_outfile_0316\"]'"}
      step_name:
        valueFrom: "mBackground_00000309"
      output_filenames: {default: ['mBackground_00000309_outfile_0309']}
    out: [out, err, output_files]

  mBackground_00000294:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000317/output_files
      command: {default: "wfbench --name mBackground_00000294 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000294_outfile_0294\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000317_outfile_0317\"]'"}
      step_name:
        valueFrom: "mBackground_00000294"
      output_filenames: {default: ['mBackground_00000294_outfile_0294']}
    out: [out, err, output_files]

  mBackground_00000288:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000327/output_files
      command: {default: "wfbench --name mBackground_00000288 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000288_outfile_0288\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000327_outfile_0327\"]'"}
      step_name:
        valueFrom: "mBackground_00000288"
      output_filenames: {default: ['mBackground_00000288_outfile_0288']}
    out: [out, err, output_files]

  mBackground_00000338:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000328/output_files
      command: {default: "wfbench --name mBackground_00000338 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000338_outfile_0338\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000328_outfile_0328\"]'"}
      step_name:
        valueFrom: "mBackground_00000338"
      output_filenames: {default: ['mBackground_00000338_outfile_0338']}
    out: [out, err, output_files]

  mBackground_00000333:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000329/output_files
      command: {default: "wfbench --name mBackground_00000333 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000333_outfile_0333\": 26455026}' --input-files '[\"mProject_00000329_outfile_0329\", \"mBgModel_00000310_outfile_0310\"]'"}
      step_name:
        valueFrom: "mBackground_00000333"
      output_filenames: {default: ['mBackground_00000333_outfile_0333']}
    out: [out, err, output_files]

  mBackground_00000284:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000330/output_files
      command: {default: "wfbench --name mBackground_00000284 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000284_outfile_0284\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000330_outfile_0330\"]'"}
      step_name:
        valueFrom: "mBackground_00000284"
      output_filenames: {default: ['mBackground_00000284_outfile_0284']}
    out: [out, err, output_files]

  mBackground_00000325:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000310/output_files
          - mProject_00000335/output_files
      command: {default: "wfbench --name mBackground_00000325 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000325_outfile_0325\": 26455026}' --input-files '[\"mBgModel_00000310_outfile_0310\", \"mProject_00000335_outfile_0335\"]'"}
      step_name:
        valueFrom: "mBackground_00000325"
      output_filenames: {default: ['mBackground_00000325_outfile_0325']}
    out: [out, err, output_files]

  mBackground_00000345:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000165/output_files
          - mProject_00000346/output_files
          - mBgModel_00000446/output_files
      command: {default: "wfbench --name mBackground_00000345 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000345_outfile_0345\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mBgModel_00000446_outfile_0446\", \"mProject_00000346_outfile_0346\"]'"}
      step_name:
        valueFrom: "mBackground_00000345"
      output_filenames: {default: ['mBackground_00000345_outfile_0345']}
    out: [out, err, output_files]

  mBackground_00000377:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000358/output_files
      command: {default: "wfbench --name mBackground_00000377 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000377_outfile_0377\": 26455026}' --input-files '[\"mProject_00000358_outfile_0358\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000377"
      output_filenames: {default: ['mBackground_00000377_outfile_0377']}
    out: [out, err, output_files]

  mBackground_00000396:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000367/output_files
      command: {default: "wfbench --name mBackground_00000396 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000396_outfile_0396\": 26455026}' --input-files '[\"mProject_00000367_outfile_0367\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000396"
      output_filenames: {default: ['mBackground_00000396_outfile_0396']}
    out: [out, err, output_files]

  mBackground_00000363:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000370/output_files
      command: {default: "wfbench --name mBackground_00000363 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000363_outfile_0363\": 26455026}' --input-files '[\"mProject_00000370_outfile_0370\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000363"
      output_filenames: {default: ['mBackground_00000363_outfile_0363']}
    out: [out, err, output_files]

  mBackground_00000364:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000373/output_files
      command: {default: "wfbench --name mBackground_00000364 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000364_outfile_0364\": 26455026}' --input-files '[\"mProject_00000373_outfile_0373\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000364"
      output_filenames: {default: ['mBackground_00000364_outfile_0364']}
    out: [out, err, output_files]

  mBackground_00000372:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000374/output_files
      command: {default: "wfbench --name mBackground_00000372 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000372_outfile_0372\": 26455026}' --input-files '[\"mProject_00000374_outfile_0374\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000372"
      output_filenames: {default: ['mBackground_00000372_outfile_0372']}
    out: [out, err, output_files]

  mBackground_00000366:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000379/output_files
      command: {default: "wfbench --name mBackground_00000366 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000366_outfile_0366\": 26455026}' --input-files '[\"mProject_00000379_outfile_0379\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000366"
      output_filenames: {default: ['mBackground_00000366_outfile_0366']}
    out: [out, err, output_files]

  mBackground_00000395:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000380/output_files
      command: {default: "wfbench --name mBackground_00000395 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000395_outfile_0395\": 26455026}' --input-files '[\"mProject_00000380_outfile_0380\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000395"
      output_filenames: {default: ['mBackground_00000395_outfile_0395']}
    out: [out, err, output_files]

  mBackground_00000389:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000407/output_files
      command: {default: "wfbench --name mBackground_00000389 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000389_outfile_0389\": 26455026}' --input-files '[\"mProject_00000407_outfile_0407\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000389"
      output_filenames: {default: ['mBackground_00000389_outfile_0389']}
    out: [out, err, output_files]

  mBackground_00000371:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000352/output_files
          - mProject_00000409/output_files
      command: {default: "wfbench --name mBackground_00000371 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000371_outfile_0371\": 26455026}' --input-files '[\"mProject_00000409_outfile_0409\", \"mBgModel_00000352_outfile_0352\"]'"}
      step_name:
        valueFrom: "mBackground_00000371"
      output_filenames: {default: ['mBackground_00000371_outfile_0371']}
    out: [out, err, output_files]

  mBackground_00000418:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000416/output_files
      command: {default: "wfbench --name mBackground_00000418 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000418_outfile_0418\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000416_outfile_0416\"]'"}
      step_name:
        valueFrom: "mBackground_00000418"
      output_filenames: {default: ['mBackground_00000418_outfile_0418']}
    out: [out, err, output_files]

  mBackground_00000449:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000427/output_files
          - mBgModel_00000446/output_files
      command: {default: "wfbench --name mBackground_00000449 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000449_outfile_0449\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000427_outfile_0427\"]'"}
      step_name:
        valueFrom: "mBackground_00000449"
      output_filenames: {default: ['mBackground_00000449_outfile_0449']}
    out: [out, err, output_files]

  mBackground_00000441:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000440/output_files
          - mBgModel_00000446/output_files
      command: {default: "wfbench --name mBackground_00000441 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000441_outfile_0441\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000440_outfile_0440\"]'"}
      step_name:
        valueFrom: "mBackground_00000441"
      output_filenames: {default: ['mBackground_00000441_outfile_0441']}
    out: [out, err, output_files]

  mBackground_00000445:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000452/output_files
      command: {default: "wfbench --name mBackground_00000445 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000445_outfile_0445\": 26455026}' --input-files '[\"mProject_00000452_outfile_0452\", \"mBgModel_00000446_outfile_0446\"]'"}
      step_name:
        valueFrom: "mBackground_00000445"
      output_filenames: {default: ['mBackground_00000445_outfile_0445']}
    out: [out, err, output_files]

  mBackground_00000430:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000453/output_files
      command: {default: "wfbench --name mBackground_00000430 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000430_outfile_0430\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000453_outfile_0453\"]'"}
      step_name:
        valueFrom: "mBackground_00000430"
      output_filenames: {default: ['mBackground_00000430_outfile_0430']}
    out: [out, err, output_files]

  mBackground_00000424:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000463/output_files
      command: {default: "wfbench --name mBackground_00000424 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000424_outfile_0424\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000463_outfile_0463\"]'"}
      step_name:
        valueFrom: "mBackground_00000424"
      output_filenames: {default: ['mBackground_00000424_outfile_0424']}
    out: [out, err, output_files]

  mBackground_00000474:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000464/output_files
      command: {default: "wfbench --name mBackground_00000474 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000474_outfile_0474\": 26455026}' --input-files '[\"mProject_00000464_outfile_0464\", \"mBgModel_00000446_outfile_0446\"]'"}
      step_name:
        valueFrom: "mBackground_00000474"
      output_filenames: {default: ['mBackground_00000474_outfile_0474']}
    out: [out, err, output_files]

  mBackground_00000469:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000465/output_files
      command: {default: "wfbench --name mBackground_00000469 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000469_outfile_0469\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000465_outfile_0465\"]'"}
      step_name:
        valueFrom: "mBackground_00000469"
      output_filenames: {default: ['mBackground_00000469_outfile_0469']}
    out: [out, err, output_files]

  mBackground_00000420:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000466/output_files
      command: {default: "wfbench --name mBackground_00000420 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000420_outfile_0420\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000466_outfile_0466\"]'"}
      step_name:
        valueFrom: "mBackground_00000420"
      output_filenames: {default: ['mBackground_00000420_outfile_0420']}
    out: [out, err, output_files]

  mBackground_00000461:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000446/output_files
          - mProject_00000471/output_files
      command: {default: "wfbench --name mBackground_00000461 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000461_outfile_0461\": 26455026}' --input-files '[\"mBgModel_00000446_outfile_0446\", \"mProject_00000471_outfile_0471\"]'"}
      step_name:
        valueFrom: "mBackground_00000461"
      output_filenames: {default: ['mBackground_00000461_outfile_0461']}
    out: [out, err, output_files]

  mBackground_00000486:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000165/output_files
          - mProject_00000480/output_files
      command: {default: "wfbench --name mBackground_00000486 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000486_outfile_0486\": 26455026}' --input-files '[\"mBgModel_00000165_outfile_0165\", \"mProject_00000480_outfile_0480\"]'"}
      step_name:
        valueFrom: "mBackground_00000486"
      output_filenames: {default: ['mBackground_00000486_outfile_0486']}
    out: [out, err, output_files]

  mBackground_00000493:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000492/output_files
      command: {default: "wfbench --name mBackground_00000493 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000493_outfile_0493\": 26455026}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000492_outfile_0492\"]'"}
      step_name:
        valueFrom: "mBackground_00000493"
      output_filenames: {default: ['mBackground_00000493_outfile_0493']}
    out: [out, err, output_files]

  mViewer_00000059:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000058/output_files
      command: {default: "wfbench --name mViewer_00000059 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000059_outfile_0059\": 26455026}' --input-files '[\"mAdd_00000058_outfile_0058\"]'"}
      step_name:
        valueFrom: "mViewer_00000059"
      output_filenames: {default: ['mViewer_00000059_outfile_0059']}
    out: [out, err, output_files]

  mViewer_00000178:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000058/output_files
          - mAdd_00000117/output_files
          - mAdd_00000176/output_files
          - mAdd_00000282/output_files
          - mAdd_00000341/output_files
          - mAdd_00000405/output_files
          - mAdd_00000477/output_files
      command: {default: "wfbench --name mViewer_00000178 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000178_outfile_0178\": 26455026}' --input-files '[\"mAdd_00000176_outfile_0176\", \"mAdd_00000058_outfile_0058\", \"mAdd_00000341_outfile_0341\", \"mAdd_00000477_outfile_0477\", \"mAdd_00000117_outfile_0117\", \"mAdd_00000405_outfile_0405\", \"mAdd_00000282_outfile_0282\"]'"}
      step_name:
        valueFrom: "mViewer_00000178"
      output_filenames: {default: ['mViewer_00000178_outfile_0178']}
    out: [out, err, output_files]

  mViewer_00000118:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000117/output_files
      command: {default: "wfbench --name mViewer_00000118 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000118_outfile_0118\": 26455026}' --input-files '[\"mAdd_00000117_outfile_0117\"]'"}
      step_name:
        valueFrom: "mViewer_00000118"
      output_filenames: {default: ['mViewer_00000118_outfile_0118']}
    out: [out, err, output_files]

  mViewer_00000177:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000176/output_files
      command: {default: "wfbench --name mViewer_00000177 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000177_outfile_0177\": 26455026}' --input-files '[\"mAdd_00000176_outfile_0176\"]'"}
      step_name:
        valueFrom: "mViewer_00000177"
      output_filenames: {default: ['mViewer_00000177_outfile_0177']}
    out: [out, err, output_files]

  mViewer_00000391:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000405/output_files
      command: {default: "wfbench --name mViewer_00000391 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000391_outfile_0391\": 26455026}' --input-files '[\"mAdd_00000405_outfile_0405\"]'"}
      step_name:
        valueFrom: "mViewer_00000391"
      output_filenames: {default: ['mViewer_00000391_outfile_0391']}
    out: [out, err, output_files]

  mViewer_00000239:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000282/output_files
      command: {default: "wfbench --name mViewer_00000239 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000239_outfile_0239\": 26455026}' --input-files '[\"mAdd_00000282_outfile_0282\"]'"}
      step_name:
        valueFrom: "mViewer_00000239"
      output_filenames: {default: ['mViewer_00000239_outfile_0239']}
    out: [out, err, output_files]

  mViewer_00000298:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000341/output_files
      command: {default: "wfbench --name mViewer_00000298 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000298_outfile_0298\": 26455026}' --input-files '[\"mAdd_00000341_outfile_0341\"]'"}
      step_name:
        valueFrom: "mViewer_00000298"
      output_filenames: {default: ['mViewer_00000298_outfile_0298']}
    out: [out, err, output_files]

  mViewer_00000434:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000477/output_files
      command: {default: "wfbench --name mViewer_00000434 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000434_outfile_0434\": 26455026}' --input-files '[\"mAdd_00000477_outfile_0477\"]'"}
      step_name:
        valueFrom: "mViewer_00000434"
      output_filenames: {default: ['mViewer_00000434_outfile_0434']}
    out: [out, err, output_files]

  compile_output_files:
    run: clt/folder.cwl
    in:
      - id: name
        valueFrom: "output"
      - id: item
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000002/output_files
          - mProject_00000003/output_files
          - mProject_00000004/output_files
          - mProject_00000005/output_files
          - mProject_00000006/output_files
          - mProject_00000007/output_files
          - mProject_00000008/output_files
          - mProject_00000009/output_files
          - mProject_00000060/output_files
          - mProject_00000061/output_files
          - mProject_00000062/output_files
          - mProject_00000063/output_files
          - mProject_00000064/output_files
          - mProject_00000065/output_files
          - mProject_00000066/output_files
          - mProject_00000067/output_files
          - mProject_00000068/output_files
          - mProject_00000119/output_files
          - mProject_00000120/output_files
          - mProject_00000121/output_files
          - mProject_00000122/output_files
          - mProject_00000123/output_files
          - mProject_00000124/output_files
          - mProject_00000125/output_files
          - mProject_00000126/output_files
          - mProject_00000127/output_files
          - mProject_00000179/output_files
          - mProject_00000192/output_files
          - mProject_00000197/output_files
          - mProject_00000206/output_files
          - mProject_00000219/output_files
          - mProject_00000232/output_files
          - mProject_00000245/output_files
          - mProject_00000257/output_files
          - mProject_00000258/output_files
          - mProject_00000268/output_files
          - mProject_00000269/output_files
          - mProject_00000270/output_files
          - mProject_00000271/output_files
          - mProject_00000276/output_files
          - mProject_00000291/output_files
          - mProject_00000304/output_files
          - mProject_00000316/output_files
          - mProject_00000317/output_files
          - mProject_00000327/output_files
          - mProject_00000328/output_files
          - mProject_00000329/output_files
          - mProject_00000330/output_files
          - mProject_00000335/output_files
          - mProject_00000346/output_files
          - mProject_00000358/output_files
          - mProject_00000367/output_files
          - mProject_00000370/output_files
          - mProject_00000373/output_files
          - mProject_00000374/output_files
          - mProject_00000379/output_files
          - mProject_00000380/output_files
          - mProject_00000407/output_files
          - mProject_00000409/output_files
          - mProject_00000416/output_files
          - mProject_00000427/output_files
          - mProject_00000440/output_files
          - mProject_00000452/output_files
          - mProject_00000453/output_files
          - mProject_00000463/output_files
          - mProject_00000464/output_files
          - mProject_00000465/output_files
          - mProject_00000466/output_files
          - mProject_00000471/output_files
          - mProject_00000480/output_files
          - mProject_00000492/output_files
          - mDiffFit_00000010/output_files
          - mDiffFit_00000011/output_files
          - mDiffFit_00000012/output_files
          - mDiffFit_00000013/output_files
          - mDiffFit_00000014/output_files
          - mDiffFit_00000015/output_files
          - mDiffFit_00000016/output_files
          - mDiffFit_00000017/output_files
          - mDiffFit_00000191/output_files
          - mDiffFit_00000491/output_files
          - mDiffFit_00000018/output_files
          - mDiffFit_00000019/output_files
          - mDiffFit_00000020/output_files
          - mDiffFit_00000021/output_files
          - mDiffFit_00000022/output_files
          - mDiffFit_00000023/output_files
          - mDiffFit_00000024/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000411/output_files
          - mDiffFit_00000495/output_files
          - mDiffFit_00000025/output_files
          - mDiffFit_00000026/output_files
          - mDiffFit_00000027/output_files
          - mDiffFit_00000028/output_files
          - mDiffFit_00000029/output_files
          - mDiffFit_00000030/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000414/output_files
          - mDiffFit_00000488/output_files
          - mDiffFit_00000031/output_files
          - mDiffFit_00000032/output_files
          - mDiffFit_00000033/output_files
          - mDiffFit_00000034/output_files
          - mDiffFit_00000035/output_files
          - mDiffFit_00000194/output_files
          - mDiffFit_00000410/output_files
          - mDiffFit_00000494/output_files
          - mDiffFit_00000036/output_files
          - mDiffFit_00000037/output_files
          - mDiffFit_00000038/output_files
          - mDiffFit_00000039/output_files
          - mDiffFit_00000417/output_files
          - mDiffFit_00000040/output_files
          - mDiffFit_00000041/output_files
          - mDiffFit_00000042/output_files
          - mDiffFit_00000190/output_files
          - mDiffFit_00000415/output_files
          - mDiffFit_00000489/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000188/output_files
          - mDiffFit_00000413/output_files
          - mDiffFit_00000487/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000412/output_files
          - mDiffFit_00000490/output_files
          - mDiffFit_00000196/output_files
          - mDiffFit_00000069/output_files
          - mDiffFit_00000070/output_files
          - mDiffFit_00000071/output_files
          - mDiffFit_00000072/output_files
          - mDiffFit_00000073/output_files
          - mDiffFit_00000074/output_files
          - mDiffFit_00000075/output_files
          - mDiffFit_00000076/output_files
          - mDiffFit_00000077/output_files
          - mDiffFit_00000078/output_files
          - mDiffFit_00000079/output_files
          - mDiffFit_00000080/output_files
          - mDiffFit_00000081/output_files
          - mDiffFit_00000082/output_files
          - mDiffFit_00000083/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000212/output_files
          - mDiffFit_00000084/output_files
          - mDiffFit_00000085/output_files
          - mDiffFit_00000086/output_files
          - mDiffFit_00000087/output_files
          - mDiffFit_00000088/output_files
          - mDiffFit_00000089/output_files
          - mDiffFit_00000180/output_files
          - mDiffFit_00000207/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000091/output_files
          - mDiffFit_00000092/output_files
          - mDiffFit_00000093/output_files
          - mDiffFit_00000094/output_files
          - mDiffFit_00000187/output_files
          - mDiffFit_00000214/output_files
          - mDiffFit_00000095/output_files
          - mDiffFit_00000096/output_files
          - mDiffFit_00000097/output_files
          - mDiffFit_00000098/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000209/output_files
          - mDiffFit_00000099/output_files
          - mDiffFit_00000100/output_files
          - mDiffFit_00000101/output_files
          - mDiffFit_00000183/output_files
          - mDiffFit_00000210/output_files
          - mDiffFit_00000102/output_files
          - mDiffFit_00000103/output_files
          - mDiffFit_00000104/output_files
          - mDiffFit_00000181/output_files
          - mDiffFit_00000208/output_files
          - mDiffFit_00000184/output_files
          - mDiffFit_00000211/output_files
          - mDiffFit_00000128/output_files
          - mDiffFit_00000129/output_files
          - mDiffFit_00000130/output_files
          - mDiffFit_00000131/output_files
          - mDiffFit_00000132/output_files
          - mDiffFit_00000133/output_files
          - mDiffFit_00000134/output_files
          - mDiffFit_00000135/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000221/output_files
          - mDiffFit_00000348/output_files
          - mDiffFit_00000484/output_files
          - mDiffFit_00000136/output_files
          - mDiffFit_00000137/output_files
          - mDiffFit_00000138/output_files
          - mDiffFit_00000139/output_files
          - mDiffFit_00000140/output_files
          - mDiffFit_00000141/output_files
          - mDiffFit_00000142/output_files
          - mDiffFit_00000201/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000344/output_files
          - mDiffFit_00000479/output_files
          - mDiffFit_00000143/output_files
          - mDiffFit_00000144/output_files
          - mDiffFit_00000145/output_files
          - mDiffFit_00000146/output_files
          - mDiffFit_00000147/output_files
          - mDiffFit_00000148/output_files
          - mDiffFit_00000200/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000342/output_files
          - mDiffFit_00000149/output_files
          - mDiffFit_00000150/output_files
          - mDiffFit_00000151/output_files
          - mDiffFit_00000152/output_files
          - mDiffFit_00000153/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000349/output_files
          - mDiffFit_00000483/output_files
          - mDiffFit_00000154/output_files
          - mDiffFit_00000155/output_files
          - mDiffFit_00000156/output_files
          - mDiffFit_00000157/output_files
          - mDiffFit_00000204/output_files
          - mDiffFit_00000478/output_files
          - mDiffFit_00000158/output_files
          - mDiffFit_00000159/output_files
          - mDiffFit_00000160/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000223/output_files
          - mDiffFit_00000350/output_files
          - mDiffFit_00000485/output_files
          - mDiffFit_00000161/output_files
          - mDiffFit_00000162/output_files
          - mDiffFit_00000205/output_files
          - mDiffFit_00000481/output_files
          - mDiffFit_00000163/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000347/output_files
          - mDiffFit_00000482/output_files
          - mDiffFit_00000199/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000343/output_files
          - mDiffFit_00000399/output_files
          - mDiffFit_00000275/output_files
          - mDiffFit_00000334/output_files
          - mDiffFit_00000470/output_files
          - mDiffFit_00000247/output_files
          - mDiffFit_00000306/output_files
          - mDiffFit_00000442/output_files
          - mDiffFit_00000230/output_files
          - mDiffFit_00000256/output_files
          - mDiffFit_00000248/output_files
          - mDiffFit_00000234/output_files
          - mDiffFit_00000253/output_files
          - mDiffFit_00000280/output_files
          - mDiffFit_00000252/output_files
          - mDiffFit_00000281/output_files
          - mDiffFit_00000224/output_files
          - mDiffFit_00000227/output_files
          - mDiffFit_00000242/output_files
          - mDiffFit_00000265/output_files
          - mDiffFit_00000264/output_files
          - mDiffFit_00000255/output_files
          - mDiffFit_00000231/output_files
          - mDiffFit_00000238/output_files
          - mDiffFit_00000240/output_files
          - mDiffFit_00000243/output_files
          - mDiffFit_00000261/output_files
          - mDiffFit_00000278/output_files
          - mDiffFit_00000233/output_files
          - mDiffFit_00000241/output_files
          - mDiffFit_00000262/output_files
          - mDiffFit_00000267/output_files
          - mDiffFit_00000277/output_files
          - mDiffFit_00000226/output_files
          - mDiffFit_00000228/output_files
          - mDiffFit_00000236/output_files
          - mDiffFit_00000263/output_files
          - mDiffFit_00000237/output_files
          - mDiffFit_00000260/output_files
          - mDiffFit_00000273/output_files
          - mDiffFit_00000272/output_files
          - mDiffFit_00000244/output_files
          - mDiffFit_00000289/output_files
          - mDiffFit_00000315/output_files
          - mDiffFit_00000307/output_files
          - mDiffFit_00000293/output_files
          - mDiffFit_00000312/output_files
          - mDiffFit_00000339/output_files
          - mDiffFit_00000311/output_files
          - mDiffFit_00000340/output_files
          - mDiffFit_00000283/output_files
          - mDiffFit_00000286/output_files
          - mDiffFit_00000301/output_files
          - mDiffFit_00000324/output_files
          - mDiffFit_00000323/output_files
          - mDiffFit_00000314/output_files
          - mDiffFit_00000290/output_files
          - mDiffFit_00000297/output_files
          - mDiffFit_00000299/output_files
          - mDiffFit_00000302/output_files
          - mDiffFit_00000320/output_files
          - mDiffFit_00000337/output_files
          - mDiffFit_00000292/output_files
          - mDiffFit_00000300/output_files
          - mDiffFit_00000321/output_files
          - mDiffFit_00000326/output_files
          - mDiffFit_00000336/output_files
          - mDiffFit_00000285/output_files
          - mDiffFit_00000287/output_files
          - mDiffFit_00000295/output_files
          - mDiffFit_00000322/output_files
          - mDiffFit_00000296/output_files
          - mDiffFit_00000319/output_files
          - mDiffFit_00000332/output_files
          - mDiffFit_00000331/output_files
          - mDiffFit_00000303/output_files
          - mDiffFit_00000354/output_files
          - mDiffFit_00000355/output_files
          - mDiffFit_00000386/output_files
          - mDiffFit_00000365/output_files
          - mDiffFit_00000382/output_files
          - mDiffFit_00000392/output_files
          - mDiffFit_00000378/output_files
          - mDiffFit_00000353/output_files
          - mDiffFit_00000394/output_files
          - mDiffFit_00000384/output_files
          - mDiffFit_00000387/output_files
          - mDiffFit_00000385/output_files
          - mDiffFit_00000402/output_files
          - mDiffFit_00000375/output_files
          - mDiffFit_00000356/output_files
          - mDiffFit_00000357/output_files
          - mDiffFit_00000359/output_files
          - mDiffFit_00000406/output_files
          - mDiffFit_00000393/output_files
          - mDiffFit_00000383/output_files
          - mDiffFit_00000360/output_files
          - mDiffFit_00000368/output_files
          - mDiffFit_00000400/output_files
          - mDiffFit_00000403/output_files
          - mDiffFit_00000398/output_files
          - mDiffFit_00000369/output_files
          - mDiffFit_00000408/output_files
          - mDiffFit_00000388/output_files
          - mDiffFit_00000381/output_files
          - mDiffFit_00000362/output_files
          - mDiffFit_00000397/output_files
          - mDiffFit_00000401/output_files
          - mDiffFit_00000390/output_files
          - mDiffFit_00000404/output_files
          - mDiffFit_00000376/output_files
          - mDiffFit_00000425/output_files
          - mDiffFit_00000451/output_files
          - mDiffFit_00000443/output_files
          - mDiffFit_00000429/output_files
          - mDiffFit_00000448/output_files
          - mDiffFit_00000475/output_files
          - mDiffFit_00000447/output_files
          - mDiffFit_00000476/output_files
          - mDiffFit_00000419/output_files
          - mDiffFit_00000422/output_files
          - mDiffFit_00000437/output_files
          - mDiffFit_00000460/output_files
          - mDiffFit_00000459/output_files
          - mDiffFit_00000450/output_files
          - mDiffFit_00000426/output_files
          - mDiffFit_00000433/output_files
          - mDiffFit_00000435/output_files
          - mDiffFit_00000438/output_files
          - mDiffFit_00000456/output_files
          - mDiffFit_00000473/output_files
          - mDiffFit_00000428/output_files
          - mDiffFit_00000436/output_files
          - mDiffFit_00000457/output_files
          - mDiffFit_00000462/output_files
          - mDiffFit_00000472/output_files
          - mDiffFit_00000421/output_files
          - mDiffFit_00000423/output_files
          - mDiffFit_00000431/output_files
          - mDiffFit_00000458/output_files
          - mDiffFit_00000432/output_files
          - mDiffFit_00000455/output_files
          - mDiffFit_00000468/output_files
          - mDiffFit_00000467/output_files
          - mDiffFit_00000439/output_files
          - mConcatFit_00000046/output_files
          - mImgtbl_00000057/output_files
          - mConcatFit_00000361/output_files
          - mConcatFit_00000105/output_files
          - mImgtbl_00000116/output_files
          - mConcatFit_00000164/output_files
          - mImgtbl_00000175/output_files
          - mConcatFit_00000259/output_files
          - mConcatFit_00000318/output_files
          - mConcatFit_00000454/output_files
          - mImgtbl_00000351/output_files
          - mImgtbl_00000249/output_files
          - mImgtbl_00000308/output_files
          - mImgtbl_00000444/output_files
          - mAdd_00000058/output_files
          - mAdd_00000117/output_files
          - mAdd_00000176/output_files
          - mAdd_00000405/output_files
          - mAdd_00000282/output_files
          - mAdd_00000341/output_files
          - mAdd_00000477/output_files
          - mBgModel_00000047/output_files
          - mBgModel_00000352/output_files
          - mBgModel_00000106/output_files
          - mBgModel_00000165/output_files
          - mBgModel_00000251/output_files
          - mBgModel_00000310/output_files
          - mBgModel_00000446/output_files
          - mBackground_00000048/output_files
          - mBackground_00000049/output_files
          - mBackground_00000050/output_files
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mBackground_00000055/output_files
          - mBackground_00000056/output_files
          - mBackground_00000107/output_files
          - mBackground_00000108/output_files
          - mBackground_00000109/output_files
          - mBackground_00000110/output_files
          - mBackground_00000111/output_files
          - mBackground_00000112/output_files
          - mBackground_00000113/output_files
          - mBackground_00000114/output_files
          - mBackground_00000115/output_files
          - mBackground_00000166/output_files
          - mBackground_00000167/output_files
          - mBackground_00000168/output_files
          - mBackground_00000169/output_files
          - mBackground_00000170/output_files
          - mBackground_00000171/output_files
          - mBackground_00000172/output_files
          - mBackground_00000173/output_files
          - mBackground_00000174/output_files
          - mBackground_00000186/output_files
          - mBackground_00000193/output_files
          - mBackground_00000198/output_files
          - mBackground_00000213/output_files
          - mBackground_00000218/output_files
          - mBackground_00000254/output_files
          - mBackground_00000246/output_files
          - mBackground_00000250/output_files
          - mBackground_00000235/output_files
          - mBackground_00000229/output_files
          - mBackground_00000279/output_files
          - mBackground_00000274/output_files
          - mBackground_00000225/output_files
          - mBackground_00000266/output_files
          - mBackground_00000313/output_files
          - mBackground_00000305/output_files
          - mBackground_00000309/output_files
          - mBackground_00000294/output_files
          - mBackground_00000288/output_files
          - mBackground_00000338/output_files
          - mBackground_00000333/output_files
          - mBackground_00000284/output_files
          - mBackground_00000325/output_files
          - mBackground_00000345/output_files
          - mBackground_00000377/output_files
          - mBackground_00000396/output_files
          - mBackground_00000363/output_files
          - mBackground_00000364/output_files
          - mBackground_00000372/output_files
          - mBackground_00000366/output_files
          - mBackground_00000395/output_files
          - mBackground_00000389/output_files
          - mBackground_00000371/output_files
          - mBackground_00000418/output_files
          - mBackground_00000449/output_files
          - mBackground_00000441/output_files
          - mBackground_00000445/output_files
          - mBackground_00000430/output_files
          - mBackground_00000424/output_files
          - mBackground_00000474/output_files
          - mBackground_00000469/output_files
          - mBackground_00000420/output_files
          - mBackground_00000461/output_files
          - mBackground_00000486/output_files
          - mBackground_00000493/output_files
          - mViewer_00000059/output_files
          - mViewer_00000178/output_files
          - mViewer_00000118/output_files
          - mViewer_00000177/output_files
          - mViewer_00000391/output_files
          - mViewer_00000239/output_files
          - mViewer_00000298/output_files
          - mViewer_00000434/output_files
    out: [out]

  compile_log_files:
    run: clt/folder.cwl
    in:
      - id: name
        valueFrom: "logs"
      - id: item
        linkMerge: merge_flattened
        source:
          - mProject_00000001/out
          - mProject_00000001/err
          - mProject_00000002/out
          - mProject_00000002/err
          - mProject_00000003/out
          - mProject_00000003/err
          - mProject_00000004/out
          - mProject_00000004/err
          - mProject_00000005/out
          - mProject_00000005/err
          - mProject_00000006/out
          - mProject_00000006/err
          - mProject_00000007/out
          - mProject_00000007/err
          - mProject_00000008/out
          - mProject_00000008/err
          - mProject_00000009/out
          - mProject_00000009/err
          - mProject_00000060/out
          - mProject_00000060/err
          - mProject_00000061/out
          - mProject_00000061/err
          - mProject_00000062/out
          - mProject_00000062/err
          - mProject_00000063/out
          - mProject_00000063/err
          - mProject_00000064/out
          - mProject_00000064/err
          - mProject_00000065/out
          - mProject_00000065/err
          - mProject_00000066/out
          - mProject_00000066/err
          - mProject_00000067/out
          - mProject_00000067/err
          - mProject_00000068/out
          - mProject_00000068/err
          - mProject_00000119/out
          - mProject_00000119/err
          - mProject_00000120/out
          - mProject_00000120/err
          - mProject_00000121/out
          - mProject_00000121/err
          - mProject_00000122/out
          - mProject_00000122/err
          - mProject_00000123/out
          - mProject_00000123/err
          - mProject_00000124/out
          - mProject_00000124/err
          - mProject_00000125/out
          - mProject_00000125/err
          - mProject_00000126/out
          - mProject_00000126/err
          - mProject_00000127/out
          - mProject_00000127/err
          - mProject_00000179/out
          - mProject_00000179/err
          - mProject_00000192/out
          - mProject_00000192/err
          - mProject_00000197/out
          - mProject_00000197/err
          - mProject_00000206/out
          - mProject_00000206/err
          - mProject_00000219/out
          - mProject_00000219/err
          - mProject_00000232/out
          - mProject_00000232/err
          - mProject_00000245/out
          - mProject_00000245/err
          - mProject_00000257/out
          - mProject_00000257/err
          - mProject_00000258/out
          - mProject_00000258/err
          - mProject_00000268/out
          - mProject_00000268/err
          - mProject_00000269/out
          - mProject_00000269/err
          - mProject_00000270/out
          - mProject_00000270/err
          - mProject_00000271/out
          - mProject_00000271/err
          - mProject_00000276/out
          - mProject_00000276/err
          - mProject_00000291/out
          - mProject_00000291/err
          - mProject_00000304/out
          - mProject_00000304/err
          - mProject_00000316/out
          - mProject_00000316/err
          - mProject_00000317/out
          - mProject_00000317/err
          - mProject_00000327/out
          - mProject_00000327/err
          - mProject_00000328/out
          - mProject_00000328/err
          - mProject_00000329/out
          - mProject_00000329/err
          - mProject_00000330/out
          - mProject_00000330/err
          - mProject_00000335/out
          - mProject_00000335/err
          - mProject_00000346/out
          - mProject_00000346/err
          - mProject_00000358/out
          - mProject_00000358/err
          - mProject_00000367/out
          - mProject_00000367/err
          - mProject_00000370/out
          - mProject_00000370/err
          - mProject_00000373/out
          - mProject_00000373/err
          - mProject_00000374/out
          - mProject_00000374/err
          - mProject_00000379/out
          - mProject_00000379/err
          - mProject_00000380/out
          - mProject_00000380/err
          - mProject_00000407/out
          - mProject_00000407/err
          - mProject_00000409/out
          - mProject_00000409/err
          - mProject_00000416/out
          - mProject_00000416/err
          - mProject_00000427/out
          - mProject_00000427/err
          - mProject_00000440/out
          - mProject_00000440/err
          - mProject_00000452/out
          - mProject_00000452/err
          - mProject_00000453/out
          - mProject_00000453/err
          - mProject_00000463/out
          - mProject_00000463/err
          - mProject_00000464/out
          - mProject_00000464/err
          - mProject_00000465/out
          - mProject_00000465/err
          - mProject_00000466/out
          - mProject_00000466/err
          - mProject_00000471/out
          - mProject_00000471/err
          - mProject_00000480/out
          - mProject_00000480/err
          - mProject_00000492/out
          - mProject_00000492/err
          - mDiffFit_00000010/out
          - mDiffFit_00000010/err
          - mDiffFit_00000011/out
          - mDiffFit_00000011/err
          - mDiffFit_00000012/out
          - mDiffFit_00000012/err
          - mDiffFit_00000013/out
          - mDiffFit_00000013/err
          - mDiffFit_00000014/out
          - mDiffFit_00000014/err
          - mDiffFit_00000015/out
          - mDiffFit_00000015/err
          - mDiffFit_00000016/out
          - mDiffFit_00000016/err
          - mDiffFit_00000017/out
          - mDiffFit_00000017/err
          - mDiffFit_00000191/out
          - mDiffFit_00000191/err
          - mDiffFit_00000491/out
          - mDiffFit_00000491/err
          - mDiffFit_00000018/out
          - mDiffFit_00000018/err
          - mDiffFit_00000019/out
          - mDiffFit_00000019/err
          - mDiffFit_00000020/out
          - mDiffFit_00000020/err
          - mDiffFit_00000021/out
          - mDiffFit_00000021/err
          - mDiffFit_00000022/out
          - mDiffFit_00000022/err
          - mDiffFit_00000023/out
          - mDiffFit_00000023/err
          - mDiffFit_00000024/out
          - mDiffFit_00000024/err
          - mDiffFit_00000195/out
          - mDiffFit_00000195/err
          - mDiffFit_00000411/out
          - mDiffFit_00000411/err
          - mDiffFit_00000495/out
          - mDiffFit_00000495/err
          - mDiffFit_00000025/out
          - mDiffFit_00000025/err
          - mDiffFit_00000026/out
          - mDiffFit_00000026/err
          - mDiffFit_00000027/out
          - mDiffFit_00000027/err
          - mDiffFit_00000028/out
          - mDiffFit_00000028/err
          - mDiffFit_00000029/out
          - mDiffFit_00000029/err
          - mDiffFit_00000030/out
          - mDiffFit_00000030/err
          - mDiffFit_00000189/out
          - mDiffFit_00000189/err
          - mDiffFit_00000414/out
          - mDiffFit_00000414/err
          - mDiffFit_00000488/out
          - mDiffFit_00000488/err
          - mDiffFit_00000031/out
          - mDiffFit_00000031/err
          - mDiffFit_00000032/out
          - mDiffFit_00000032/err
          - mDiffFit_00000033/out
          - mDiffFit_00000033/err
          - mDiffFit_00000034/out
          - mDiffFit_00000034/err
          - mDiffFit_00000035/out
          - mDiffFit_00000035/err
          - mDiffFit_00000194/out
          - mDiffFit_00000194/err
          - mDiffFit_00000410/out
          - mDiffFit_00000410/err
          - mDiffFit_00000494/out
          - mDiffFit_00000494/err
          - mDiffFit_00000036/out
          - mDiffFit_00000036/err
          - mDiffFit_00000037/out
          - mDiffFit_00000037/err
          - mDiffFit_00000038/out
          - mDiffFit_00000038/err
          - mDiffFit_00000039/out
          - mDiffFit_00000039/err
          - mDiffFit_00000417/out
          - mDiffFit_00000417/err
          - mDiffFit_00000040/out
          - mDiffFit_00000040/err
          - mDiffFit_00000041/out
          - mDiffFit_00000041/err
          - mDiffFit_00000042/out
          - mDiffFit_00000042/err
          - mDiffFit_00000190/out
          - mDiffFit_00000190/err
          - mDiffFit_00000415/out
          - mDiffFit_00000415/err
          - mDiffFit_00000489/out
          - mDiffFit_00000489/err
          - mDiffFit_00000043/out
          - mDiffFit_00000043/err
          - mDiffFit_00000044/out
          - mDiffFit_00000044/err
          - mDiffFit_00000188/out
          - mDiffFit_00000188/err
          - mDiffFit_00000413/out
          - mDiffFit_00000413/err
          - mDiffFit_00000487/out
          - mDiffFit_00000487/err
          - mDiffFit_00000045/out
          - mDiffFit_00000045/err
          - mDiffFit_00000412/out
          - mDiffFit_00000412/err
          - mDiffFit_00000490/out
          - mDiffFit_00000490/err
          - mDiffFit_00000196/out
          - mDiffFit_00000196/err
          - mDiffFit_00000069/out
          - mDiffFit_00000069/err
          - mDiffFit_00000070/out
          - mDiffFit_00000070/err
          - mDiffFit_00000071/out
          - mDiffFit_00000071/err
          - mDiffFit_00000072/out
          - mDiffFit_00000072/err
          - mDiffFit_00000073/out
          - mDiffFit_00000073/err
          - mDiffFit_00000074/out
          - mDiffFit_00000074/err
          - mDiffFit_00000075/out
          - mDiffFit_00000075/err
          - mDiffFit_00000076/out
          - mDiffFit_00000076/err
          - mDiffFit_00000077/out
          - mDiffFit_00000077/err
          - mDiffFit_00000078/out
          - mDiffFit_00000078/err
          - mDiffFit_00000079/out
          - mDiffFit_00000079/err
          - mDiffFit_00000080/out
          - mDiffFit_00000080/err
          - mDiffFit_00000081/out
          - mDiffFit_00000081/err
          - mDiffFit_00000082/out
          - mDiffFit_00000082/err
          - mDiffFit_00000083/out
          - mDiffFit_00000083/err
          - mDiffFit_00000185/out
          - mDiffFit_00000185/err
          - mDiffFit_00000212/out
          - mDiffFit_00000212/err
          - mDiffFit_00000084/out
          - mDiffFit_00000084/err
          - mDiffFit_00000085/out
          - mDiffFit_00000085/err
          - mDiffFit_00000086/out
          - mDiffFit_00000086/err
          - mDiffFit_00000087/out
          - mDiffFit_00000087/err
          - mDiffFit_00000088/out
          - mDiffFit_00000088/err
          - mDiffFit_00000089/out
          - mDiffFit_00000089/err
          - mDiffFit_00000180/out
          - mDiffFit_00000180/err
          - mDiffFit_00000207/out
          - mDiffFit_00000207/err
          - mDiffFit_00000090/out
          - mDiffFit_00000090/err
          - mDiffFit_00000091/out
          - mDiffFit_00000091/err
          - mDiffFit_00000092/out
          - mDiffFit_00000092/err
          - mDiffFit_00000093/out
          - mDiffFit_00000093/err
          - mDiffFit_00000094/out
          - mDiffFit_00000094/err
          - mDiffFit_00000187/out
          - mDiffFit_00000187/err
          - mDiffFit_00000214/out
          - mDiffFit_00000214/err
          - mDiffFit_00000095/out
          - mDiffFit_00000095/err
          - mDiffFit_00000096/out
          - mDiffFit_00000096/err
          - mDiffFit_00000097/out
          - mDiffFit_00000097/err
          - mDiffFit_00000098/out
          - mDiffFit_00000098/err
          - mDiffFit_00000182/out
          - mDiffFit_00000182/err
          - mDiffFit_00000209/out
          - mDiffFit_00000209/err
          - mDiffFit_00000099/out
          - mDiffFit_00000099/err
          - mDiffFit_00000100/out
          - mDiffFit_00000100/err
          - mDiffFit_00000101/out
          - mDiffFit_00000101/err
          - mDiffFit_00000183/out
          - mDiffFit_00000183/err
          - mDiffFit_00000210/out
          - mDiffFit_00000210/err
          - mDiffFit_00000102/out
          - mDiffFit_00000102/err
          - mDiffFit_00000103/out
          - mDiffFit_00000103/err
          - mDiffFit_00000104/out
          - mDiffFit_00000104/err
          - mDiffFit_00000181/out
          - mDiffFit_00000181/err
          - mDiffFit_00000208/out
          - mDiffFit_00000208/err
          - mDiffFit_00000184/out
          - mDiffFit_00000184/err
          - mDiffFit_00000211/out
          - mDiffFit_00000211/err
          - mDiffFit_00000128/out
          - mDiffFit_00000128/err
          - mDiffFit_00000129/out
          - mDiffFit_00000129/err
          - mDiffFit_00000130/out
          - mDiffFit_00000130/err
          - mDiffFit_00000131/out
          - mDiffFit_00000131/err
          - mDiffFit_00000132/out
          - mDiffFit_00000132/err
          - mDiffFit_00000133/out
          - mDiffFit_00000133/err
          - mDiffFit_00000134/out
          - mDiffFit_00000134/err
          - mDiffFit_00000135/out
          - mDiffFit_00000135/err
          - mDiffFit_00000202/out
          - mDiffFit_00000202/err
          - mDiffFit_00000221/out
          - mDiffFit_00000221/err
          - mDiffFit_00000348/out
          - mDiffFit_00000348/err
          - mDiffFit_00000484/out
          - mDiffFit_00000484/err
          - mDiffFit_00000136/out
          - mDiffFit_00000136/err
          - mDiffFit_00000137/out
          - mDiffFit_00000137/err
          - mDiffFit_00000138/out
          - mDiffFit_00000138/err
          - mDiffFit_00000139/out
          - mDiffFit_00000139/err
          - mDiffFit_00000140/out
          - mDiffFit_00000140/err
          - mDiffFit_00000141/out
          - mDiffFit_00000141/err
          - mDiffFit_00000142/out
          - mDiffFit_00000142/err
          - mDiffFit_00000201/out
          - mDiffFit_00000201/err
          - mDiffFit_00000217/out
          - mDiffFit_00000217/err
          - mDiffFit_00000344/out
          - mDiffFit_00000344/err
          - mDiffFit_00000479/out
          - mDiffFit_00000479/err
          - mDiffFit_00000143/out
          - mDiffFit_00000143/err
          - mDiffFit_00000144/out
          - mDiffFit_00000144/err
          - mDiffFit_00000145/out
          - mDiffFit_00000145/err
          - mDiffFit_00000146/out
          - mDiffFit_00000146/err
          - mDiffFit_00000147/out
          - mDiffFit_00000147/err
          - mDiffFit_00000148/out
          - mDiffFit_00000148/err
          - mDiffFit_00000200/out
          - mDiffFit_00000200/err
          - mDiffFit_00000215/out
          - mDiffFit_00000215/err
          - mDiffFit_00000342/out
          - mDiffFit_00000342/err
          - mDiffFit_00000149/out
          - mDiffFit_00000149/err
          - mDiffFit_00000150/out
          - mDiffFit_00000150/err
          - mDiffFit_00000151/out
          - mDiffFit_00000151/err
          - mDiffFit_00000152/out
          - mDiffFit_00000152/err
          - mDiffFit_00000153/out
          - mDiffFit_00000153/err
          - mDiffFit_00000222/out
          - mDiffFit_00000222/err
          - mDiffFit_00000349/out
          - mDiffFit_00000349/err
          - mDiffFit_00000483/out
          - mDiffFit_00000483/err
          - mDiffFit_00000154/out
          - mDiffFit_00000154/err
          - mDiffFit_00000155/out
          - mDiffFit_00000155/err
          - mDiffFit_00000156/out
          - mDiffFit_00000156/err
          - mDiffFit_00000157/out
          - mDiffFit_00000157/err
          - mDiffFit_00000204/out
          - mDiffFit_00000204/err
          - mDiffFit_00000478/out
          - mDiffFit_00000478/err
          - mDiffFit_00000158/out
          - mDiffFit_00000158/err
          - mDiffFit_00000159/out
          - mDiffFit_00000159/err
          - mDiffFit_00000160/out
          - mDiffFit_00000160/err
          - mDiffFit_00000203/out
          - mDiffFit_00000203/err
          - mDiffFit_00000223/out
          - mDiffFit_00000223/err
          - mDiffFit_00000350/out
          - mDiffFit_00000350/err
          - mDiffFit_00000485/out
          - mDiffFit_00000485/err
          - mDiffFit_00000161/out
          - mDiffFit_00000161/err
          - mDiffFit_00000162/out
          - mDiffFit_00000162/err
          - mDiffFit_00000205/out
          - mDiffFit_00000205/err
          - mDiffFit_00000481/out
          - mDiffFit_00000481/err
          - mDiffFit_00000163/out
          - mDiffFit_00000163/err
          - mDiffFit_00000220/out
          - mDiffFit_00000220/err
          - mDiffFit_00000347/out
          - mDiffFit_00000347/err
          - mDiffFit_00000482/out
          - mDiffFit_00000482/err
          - mDiffFit_00000199/out
          - mDiffFit_00000199/err
          - mDiffFit_00000216/out
          - mDiffFit_00000216/err
          - mDiffFit_00000343/out
          - mDiffFit_00000343/err
          - mDiffFit_00000399/out
          - mDiffFit_00000399/err
          - mDiffFit_00000275/out
          - mDiffFit_00000275/err
          - mDiffFit_00000334/out
          - mDiffFit_00000334/err
          - mDiffFit_00000470/out
          - mDiffFit_00000470/err
          - mDiffFit_00000247/out
          - mDiffFit_00000247/err
          - mDiffFit_00000306/out
          - mDiffFit_00000306/err
          - mDiffFit_00000442/out
          - mDiffFit_00000442/err
          - mDiffFit_00000230/out
          - mDiffFit_00000230/err
          - mDiffFit_00000256/out
          - mDiffFit_00000256/err
          - mDiffFit_00000248/out
          - mDiffFit_00000248/err
          - mDiffFit_00000234/out
          - mDiffFit_00000234/err
          - mDiffFit_00000253/out
          - mDiffFit_00000253/err
          - mDiffFit_00000280/out
          - mDiffFit_00000280/err
          - mDiffFit_00000252/out
          - mDiffFit_00000252/err
          - mDiffFit_00000281/out
          - mDiffFit_00000281/err
          - mDiffFit_00000224/out
          - mDiffFit_00000224/err
          - mDiffFit_00000227/out
          - mDiffFit_00000227/err
          - mDiffFit_00000242/out
          - mDiffFit_00000242/err
          - mDiffFit_00000265/out
          - mDiffFit_00000265/err
          - mDiffFit_00000264/out
          - mDiffFit_00000264/err
          - mDiffFit_00000255/out
          - mDiffFit_00000255/err
          - mDiffFit_00000231/out
          - mDiffFit_00000231/err
          - mDiffFit_00000238/out
          - mDiffFit_00000238/err
          - mDiffFit_00000240/out
          - mDiffFit_00000240/err
          - mDiffFit_00000243/out
          - mDiffFit_00000243/err
          - mDiffFit_00000261/out
          - mDiffFit_00000261/err
          - mDiffFit_00000278/out
          - mDiffFit_00000278/err
          - mDiffFit_00000233/out
          - mDiffFit_00000233/err
          - mDiffFit_00000241/out
          - mDiffFit_00000241/err
          - mDiffFit_00000262/out
          - mDiffFit_00000262/err
          - mDiffFit_00000267/out
          - mDiffFit_00000267/err
          - mDiffFit_00000277/out
          - mDiffFit_00000277/err
          - mDiffFit_00000226/out
          - mDiffFit_00000226/err
          - mDiffFit_00000228/out
          - mDiffFit_00000228/err
          - mDiffFit_00000236/out
          - mDiffFit_00000236/err
          - mDiffFit_00000263/out
          - mDiffFit_00000263/err
          - mDiffFit_00000237/out
          - mDiffFit_00000237/err
          - mDiffFit_00000260/out
          - mDiffFit_00000260/err
          - mDiffFit_00000273/out
          - mDiffFit_00000273/err
          - mDiffFit_00000272/out
          - mDiffFit_00000272/err
          - mDiffFit_00000244/out
          - mDiffFit_00000244/err
          - mDiffFit_00000289/out
          - mDiffFit_00000289/err
          - mDiffFit_00000315/out
          - mDiffFit_00000315/err
          - mDiffFit_00000307/out
          - mDiffFit_00000307/err
          - mDiffFit_00000293/out
          - mDiffFit_00000293/err
          - mDiffFit_00000312/out
          - mDiffFit_00000312/err
          - mDiffFit_00000339/out
          - mDiffFit_00000339/err
          - mDiffFit_00000311/out
          - mDiffFit_00000311/err
          - mDiffFit_00000340/out
          - mDiffFit_00000340/err
          - mDiffFit_00000283/out
          - mDiffFit_00000283/err
          - mDiffFit_00000286/out
          - mDiffFit_00000286/err
          - mDiffFit_00000301/out
          - mDiffFit_00000301/err
          - mDiffFit_00000324/out
          - mDiffFit_00000324/err
          - mDiffFit_00000323/out
          - mDiffFit_00000323/err
          - mDiffFit_00000314/out
          - mDiffFit_00000314/err
          - mDiffFit_00000290/out
          - mDiffFit_00000290/err
          - mDiffFit_00000297/out
          - mDiffFit_00000297/err
          - mDiffFit_00000299/out
          - mDiffFit_00000299/err
          - mDiffFit_00000302/out
          - mDiffFit_00000302/err
          - mDiffFit_00000320/out
          - mDiffFit_00000320/err
          - mDiffFit_00000337/out
          - mDiffFit_00000337/err
          - mDiffFit_00000292/out
          - mDiffFit_00000292/err
          - mDiffFit_00000300/out
          - mDiffFit_00000300/err
          - mDiffFit_00000321/out
          - mDiffFit_00000321/err
          - mDiffFit_00000326/out
          - mDiffFit_00000326/err
          - mDiffFit_00000336/out
          - mDiffFit_00000336/err
          - mDiffFit_00000285/out
          - mDiffFit_00000285/err
          - mDiffFit_00000287/out
          - mDiffFit_00000287/err
          - mDiffFit_00000295/out
          - mDiffFit_00000295/err
          - mDiffFit_00000322/out
          - mDiffFit_00000322/err
          - mDiffFit_00000296/out
          - mDiffFit_00000296/err
          - mDiffFit_00000319/out
          - mDiffFit_00000319/err
          - mDiffFit_00000332/out
          - mDiffFit_00000332/err
          - mDiffFit_00000331/out
          - mDiffFit_00000331/err
          - mDiffFit_00000303/out
          - mDiffFit_00000303/err
          - mDiffFit_00000354/out
          - mDiffFit_00000354/err
          - mDiffFit_00000355/out
          - mDiffFit_00000355/err
          - mDiffFit_00000386/out
          - mDiffFit_00000386/err
          - mDiffFit_00000365/out
          - mDiffFit_00000365/err
          - mDiffFit_00000382/out
          - mDiffFit_00000382/err
          - mDiffFit_00000392/out
          - mDiffFit_00000392/err
          - mDiffFit_00000378/out
          - mDiffFit_00000378/err
          - mDiffFit_00000353/out
          - mDiffFit_00000353/err
          - mDiffFit_00000394/out
          - mDiffFit_00000394/err
          - mDiffFit_00000384/out
          - mDiffFit_00000384/err
          - mDiffFit_00000387/out
          - mDiffFit_00000387/err
          - mDiffFit_00000385/out
          - mDiffFit_00000385/err
          - mDiffFit_00000402/out
          - mDiffFit_00000402/err
          - mDiffFit_00000375/out
          - mDiffFit_00000375/err
          - mDiffFit_00000356/out
          - mDiffFit_00000356/err
          - mDiffFit_00000357/out
          - mDiffFit_00000357/err
          - mDiffFit_00000359/out
          - mDiffFit_00000359/err
          - mDiffFit_00000406/out
          - mDiffFit_00000406/err
          - mDiffFit_00000393/out
          - mDiffFit_00000393/err
          - mDiffFit_00000383/out
          - mDiffFit_00000383/err
          - mDiffFit_00000360/out
          - mDiffFit_00000360/err
          - mDiffFit_00000368/out
          - mDiffFit_00000368/err
          - mDiffFit_00000400/out
          - mDiffFit_00000400/err
          - mDiffFit_00000403/out
          - mDiffFit_00000403/err
          - mDiffFit_00000398/out
          - mDiffFit_00000398/err
          - mDiffFit_00000369/out
          - mDiffFit_00000369/err
          - mDiffFit_00000408/out
          - mDiffFit_00000408/err
          - mDiffFit_00000388/out
          - mDiffFit_00000388/err
          - mDiffFit_00000381/out
          - mDiffFit_00000381/err
          - mDiffFit_00000362/out
          - mDiffFit_00000362/err
          - mDiffFit_00000397/out
          - mDiffFit_00000397/err
          - mDiffFit_00000401/out
          - mDiffFit_00000401/err
          - mDiffFit_00000390/out
          - mDiffFit_00000390/err
          - mDiffFit_00000404/out
          - mDiffFit_00000404/err
          - mDiffFit_00000376/out
          - mDiffFit_00000376/err
          - mDiffFit_00000425/out
          - mDiffFit_00000425/err
          - mDiffFit_00000451/out
          - mDiffFit_00000451/err
          - mDiffFit_00000443/out
          - mDiffFit_00000443/err
          - mDiffFit_00000429/out
          - mDiffFit_00000429/err
          - mDiffFit_00000448/out
          - mDiffFit_00000448/err
          - mDiffFit_00000475/out
          - mDiffFit_00000475/err
          - mDiffFit_00000447/out
          - mDiffFit_00000447/err
          - mDiffFit_00000476/out
          - mDiffFit_00000476/err
          - mDiffFit_00000419/out
          - mDiffFit_00000419/err
          - mDiffFit_00000422/out
          - mDiffFit_00000422/err
          - mDiffFit_00000437/out
          - mDiffFit_00000437/err
          - mDiffFit_00000460/out
          - mDiffFit_00000460/err
          - mDiffFit_00000459/out
          - mDiffFit_00000459/err
          - mDiffFit_00000450/out
          - mDiffFit_00000450/err
          - mDiffFit_00000426/out
          - mDiffFit_00000426/err
          - mDiffFit_00000433/out
          - mDiffFit_00000433/err
          - mDiffFit_00000435/out
          - mDiffFit_00000435/err
          - mDiffFit_00000438/out
          - mDiffFit_00000438/err
          - mDiffFit_00000456/out
          - mDiffFit_00000456/err
          - mDiffFit_00000473/out
          - mDiffFit_00000473/err
          - mDiffFit_00000428/out
          - mDiffFit_00000428/err
          - mDiffFit_00000436/out
          - mDiffFit_00000436/err
          - mDiffFit_00000457/out
          - mDiffFit_00000457/err
          - mDiffFit_00000462/out
          - mDiffFit_00000462/err
          - mDiffFit_00000472/out
          - mDiffFit_00000472/err
          - mDiffFit_00000421/out
          - mDiffFit_00000421/err
          - mDiffFit_00000423/out
          - mDiffFit_00000423/err
          - mDiffFit_00000431/out
          - mDiffFit_00000431/err
          - mDiffFit_00000458/out
          - mDiffFit_00000458/err
          - mDiffFit_00000432/out
          - mDiffFit_00000432/err
          - mDiffFit_00000455/out
          - mDiffFit_00000455/err
          - mDiffFit_00000468/out
          - mDiffFit_00000468/err
          - mDiffFit_00000467/out
          - mDiffFit_00000467/err
          - mDiffFit_00000439/out
          - mDiffFit_00000439/err
          - mConcatFit_00000046/out
          - mConcatFit_00000046/err
          - mImgtbl_00000057/out
          - mImgtbl_00000057/err
          - mConcatFit_00000361/out
          - mConcatFit_00000361/err
          - mConcatFit_00000105/out
          - mConcatFit_00000105/err
          - mImgtbl_00000116/out
          - mImgtbl_00000116/err
          - mConcatFit_00000164/out
          - mConcatFit_00000164/err
          - mImgtbl_00000175/out
          - mImgtbl_00000175/err
          - mConcatFit_00000259/out
          - mConcatFit_00000259/err
          - mConcatFit_00000318/out
          - mConcatFit_00000318/err
          - mConcatFit_00000454/out
          - mConcatFit_00000454/err
          - mImgtbl_00000351/out
          - mImgtbl_00000351/err
          - mImgtbl_00000249/out
          - mImgtbl_00000249/err
          - mImgtbl_00000308/out
          - mImgtbl_00000308/err
          - mImgtbl_00000444/out
          - mImgtbl_00000444/err
          - mAdd_00000058/out
          - mAdd_00000058/err
          - mAdd_00000117/out
          - mAdd_00000117/err
          - mAdd_00000176/out
          - mAdd_00000176/err
          - mAdd_00000405/out
          - mAdd_00000405/err
          - mAdd_00000282/out
          - mAdd_00000282/err
          - mAdd_00000341/out
          - mAdd_00000341/err
          - mAdd_00000477/out
          - mAdd_00000477/err
          - mBgModel_00000047/out
          - mBgModel_00000047/err
          - mBgModel_00000352/out
          - mBgModel_00000352/err
          - mBgModel_00000106/out
          - mBgModel_00000106/err
          - mBgModel_00000165/out
          - mBgModel_00000165/err
          - mBgModel_00000251/out
          - mBgModel_00000251/err
          - mBgModel_00000310/out
          - mBgModel_00000310/err
          - mBgModel_00000446/out
          - mBgModel_00000446/err
          - mBackground_00000048/out
          - mBackground_00000048/err
          - mBackground_00000049/out
          - mBackground_00000049/err
          - mBackground_00000050/out
          - mBackground_00000050/err
          - mBackground_00000051/out
          - mBackground_00000051/err
          - mBackground_00000052/out
          - mBackground_00000052/err
          - mBackground_00000053/out
          - mBackground_00000053/err
          - mBackground_00000054/out
          - mBackground_00000054/err
          - mBackground_00000055/out
          - mBackground_00000055/err
          - mBackground_00000056/out
          - mBackground_00000056/err
          - mBackground_00000107/out
          - mBackground_00000107/err
          - mBackground_00000108/out
          - mBackground_00000108/err
          - mBackground_00000109/out
          - mBackground_00000109/err
          - mBackground_00000110/out
          - mBackground_00000110/err
          - mBackground_00000111/out
          - mBackground_00000111/err
          - mBackground_00000112/out
          - mBackground_00000112/err
          - mBackground_00000113/out
          - mBackground_00000113/err
          - mBackground_00000114/out
          - mBackground_00000114/err
          - mBackground_00000115/out
          - mBackground_00000115/err
          - mBackground_00000166/out
          - mBackground_00000166/err
          - mBackground_00000167/out
          - mBackground_00000167/err
          - mBackground_00000168/out
          - mBackground_00000168/err
          - mBackground_00000169/out
          - mBackground_00000169/err
          - mBackground_00000170/out
          - mBackground_00000170/err
          - mBackground_00000171/out
          - mBackground_00000171/err
          - mBackground_00000172/out
          - mBackground_00000172/err
          - mBackground_00000173/out
          - mBackground_00000173/err
          - mBackground_00000174/out
          - mBackground_00000174/err
          - mBackground_00000186/out
          - mBackground_00000186/err
          - mBackground_00000193/out
          - mBackground_00000193/err
          - mBackground_00000198/out
          - mBackground_00000198/err
          - mBackground_00000213/out
          - mBackground_00000213/err
          - mBackground_00000218/out
          - mBackground_00000218/err
          - mBackground_00000254/out
          - mBackground_00000254/err
          - mBackground_00000246/out
          - mBackground_00000246/err
          - mBackground_00000250/out
          - mBackground_00000250/err
          - mBackground_00000235/out
          - mBackground_00000235/err
          - mBackground_00000229/out
          - mBackground_00000229/err
          - mBackground_00000279/out
          - mBackground_00000279/err
          - mBackground_00000274/out
          - mBackground_00000274/err
          - mBackground_00000225/out
          - mBackground_00000225/err
          - mBackground_00000266/out
          - mBackground_00000266/err
          - mBackground_00000313/out
          - mBackground_00000313/err
          - mBackground_00000305/out
          - mBackground_00000305/err
          - mBackground_00000309/out
          - mBackground_00000309/err
          - mBackground_00000294/out
          - mBackground_00000294/err
          - mBackground_00000288/out
          - mBackground_00000288/err
          - mBackground_00000338/out
          - mBackground_00000338/err
          - mBackground_00000333/out
          - mBackground_00000333/err
          - mBackground_00000284/out
          - mBackground_00000284/err
          - mBackground_00000325/out
          - mBackground_00000325/err
          - mBackground_00000345/out
          - mBackground_00000345/err
          - mBackground_00000377/out
          - mBackground_00000377/err
          - mBackground_00000396/out
          - mBackground_00000396/err
          - mBackground_00000363/out
          - mBackground_00000363/err
          - mBackground_00000364/out
          - mBackground_00000364/err
          - mBackground_00000372/out
          - mBackground_00000372/err
          - mBackground_00000366/out
          - mBackground_00000366/err
          - mBackground_00000395/out
          - mBackground_00000395/err
          - mBackground_00000389/out
          - mBackground_00000389/err
          - mBackground_00000371/out
          - mBackground_00000371/err
          - mBackground_00000418/out
          - mBackground_00000418/err
          - mBackground_00000449/out
          - mBackground_00000449/err
          - mBackground_00000441/out
          - mBackground_00000441/err
          - mBackground_00000445/out
          - mBackground_00000445/err
          - mBackground_00000430/out
          - mBackground_00000430/err
          - mBackground_00000424/out
          - mBackground_00000424/err
          - mBackground_00000474/out
          - mBackground_00000474/err
          - mBackground_00000469/out
          - mBackground_00000469/err
          - mBackground_00000420/out
          - mBackground_00000420/err
          - mBackground_00000461/out
          - mBackground_00000461/err
          - mBackground_00000486/out
          - mBackground_00000486/err
          - mBackground_00000493/out
          - mBackground_00000493/err
          - mViewer_00000059/out
          - mViewer_00000059/err
          - mViewer_00000178/out
          - mViewer_00000178/err
          - mViewer_00000118/out
          - mViewer_00000118/err
          - mViewer_00000177/out
          - mViewer_00000177/err
          - mViewer_00000391/out
          - mViewer_00000391/err
          - mViewer_00000239/out
          - mViewer_00000239/err
          - mViewer_00000298/out
          - mViewer_00000298/err
          - mViewer_00000434/out
          - mViewer_00000434/err
    out: [out]
