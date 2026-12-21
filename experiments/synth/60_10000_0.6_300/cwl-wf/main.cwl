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
  mProject_00000187_input:
    type: File[]
  mProject_00000200_input:
    type: File[]
  mProject_00000212_input:
    type: File[]
  mProject_00000213_input:
    type: File[]
  mProject_00000223_input:
    type: File[]
  mProject_00000224_input:
    type: File[]
  mProject_00000225_input:
    type: File[]
  mProject_00000226_input:
    type: File[]
  mProject_00000231_input:
    type: File[]
  mProject_00000240_input:
    type: File[]
  mProject_00000255_input:
    type: File[]
  mProject_00000264_input:
    type: File[]
  mProject_00000267_input:
    type: File[]
  mProject_00000282_input:
    type: File[]
  mProject_00000291_input:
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
      command: {default: "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 30030030}' --input-files '[\"workflow_infile_0001\"]'"}
      step_name:
        valueFrom: "mProject_00000001"
      output_filenames: {default: ['mProject_00000001_outfile_0001']}
    out: [out, err, output_files]

  mProject_00000002:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000002_input
      command: {default: "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 30030030}' --input-files '[\"workflow_infile_0002\"]'"}
      step_name:
        valueFrom: "mProject_00000002"
      output_filenames: {default: ['mProject_00000002_outfile_0002']}
    out: [out, err, output_files]

  mProject_00000003:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000003_input
      command: {default: "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 30030030}' --input-files '[\"workflow_infile_0003\"]'"}
      step_name:
        valueFrom: "mProject_00000003"
      output_filenames: {default: ['mProject_00000003_outfile_0003']}
    out: [out, err, output_files]

  mProject_00000004:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000004_input
      command: {default: "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 30030030}' --input-files '[\"workflow_infile_0004\"]'"}
      step_name:
        valueFrom: "mProject_00000004"
      output_filenames: {default: ['mProject_00000004_outfile_0004']}
    out: [out, err, output_files]

  mProject_00000005:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000005_input
      command: {default: "wfbench --name mProject_00000005 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000005_outfile_0005\": 30030030}' --input-files '[\"workflow_infile_0005\"]'"}
      step_name:
        valueFrom: "mProject_00000005"
      output_filenames: {default: ['mProject_00000005_outfile_0005']}
    out: [out, err, output_files]

  mProject_00000006:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000006_input
      command: {default: "wfbench --name mProject_00000006 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000006_outfile_0006\": 30030030}' --input-files '[\"workflow_infile_0006\"]'"}
      step_name:
        valueFrom: "mProject_00000006"
      output_filenames: {default: ['mProject_00000006_outfile_0006']}
    out: [out, err, output_files]

  mProject_00000007:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000007_input
      command: {default: "wfbench --name mProject_00000007 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000007_outfile_0007\": 30030030}' --input-files '[\"workflow_infile_0007\"]'"}
      step_name:
        valueFrom: "mProject_00000007"
      output_filenames: {default: ['mProject_00000007_outfile_0007']}
    out: [out, err, output_files]

  mProject_00000008:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000008_input
      command: {default: "wfbench --name mProject_00000008 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000008_outfile_0008\": 30030030}' --input-files '[\"workflow_infile_0008\"]'"}
      step_name:
        valueFrom: "mProject_00000008"
      output_filenames: {default: ['mProject_00000008_outfile_0008']}
    out: [out, err, output_files]

  mProject_00000009:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000009_input
      command: {default: "wfbench --name mProject_00000009 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000009_outfile_0009\": 30030030}' --input-files '[\"workflow_infile_0009\"]'"}
      step_name:
        valueFrom: "mProject_00000009"
      output_filenames: {default: ['mProject_00000009_outfile_0009']}
    out: [out, err, output_files]

  mProject_00000060:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000060_input
      command: {default: "wfbench --name mProject_00000060 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000060_outfile_0060\": 30030030}' --input-files '[\"workflow_infile_0010\"]'"}
      step_name:
        valueFrom: "mProject_00000060"
      output_filenames: {default: ['mProject_00000060_outfile_0060']}
    out: [out, err, output_files]

  mProject_00000061:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000061_input
      command: {default: "wfbench --name mProject_00000061 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000061_outfile_0061\": 30030030}' --input-files '[\"workflow_infile_0011\"]'"}
      step_name:
        valueFrom: "mProject_00000061"
      output_filenames: {default: ['mProject_00000061_outfile_0061']}
    out: [out, err, output_files]

  mProject_00000062:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000062_input
      command: {default: "wfbench --name mProject_00000062 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000062_outfile_0062\": 30030030}' --input-files '[\"workflow_infile_0012\"]'"}
      step_name:
        valueFrom: "mProject_00000062"
      output_filenames: {default: ['mProject_00000062_outfile_0062']}
    out: [out, err, output_files]

  mProject_00000063:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000063_input
      command: {default: "wfbench --name mProject_00000063 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000063_outfile_0063\": 30030030}' --input-files '[\"workflow_infile_0013\"]'"}
      step_name:
        valueFrom: "mProject_00000063"
      output_filenames: {default: ['mProject_00000063_outfile_0063']}
    out: [out, err, output_files]

  mProject_00000064:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000064_input
      command: {default: "wfbench --name mProject_00000064 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000064_outfile_0064\": 30030030}' --input-files '[\"workflow_infile_0014\"]'"}
      step_name:
        valueFrom: "mProject_00000064"
      output_filenames: {default: ['mProject_00000064_outfile_0064']}
    out: [out, err, output_files]

  mProject_00000065:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000065_input
      command: {default: "wfbench --name mProject_00000065 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000065_outfile_0065\": 30030030}' --input-files '[\"workflow_infile_0015\"]'"}
      step_name:
        valueFrom: "mProject_00000065"
      output_filenames: {default: ['mProject_00000065_outfile_0065']}
    out: [out, err, output_files]

  mProject_00000066:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000066_input
      command: {default: "wfbench --name mProject_00000066 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000066_outfile_0066\": 30030030}' --input-files '[\"workflow_infile_0016\"]'"}
      step_name:
        valueFrom: "mProject_00000066"
      output_filenames: {default: ['mProject_00000066_outfile_0066']}
    out: [out, err, output_files]

  mProject_00000067:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000067_input
      command: {default: "wfbench --name mProject_00000067 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000067_outfile_0067\": 30030030}' --input-files '[\"workflow_infile_0017\"]'"}
      step_name:
        valueFrom: "mProject_00000067"
      output_filenames: {default: ['mProject_00000067_outfile_0067']}
    out: [out, err, output_files]

  mProject_00000068:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000068_input
      command: {default: "wfbench --name mProject_00000068 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000068_outfile_0068\": 30030030}' --input-files '[\"workflow_infile_0018\"]'"}
      step_name:
        valueFrom: "mProject_00000068"
      output_filenames: {default: ['mProject_00000068_outfile_0068']}
    out: [out, err, output_files]

  mProject_00000119:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000119_input
      command: {default: "wfbench --name mProject_00000119 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000119_outfile_0119\": 30030030}' --input-files '[\"workflow_infile_0019\"]'"}
      step_name:
        valueFrom: "mProject_00000119"
      output_filenames: {default: ['mProject_00000119_outfile_0119']}
    out: [out, err, output_files]

  mProject_00000120:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000120_input
      command: {default: "wfbench --name mProject_00000120 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000120_outfile_0120\": 30030030}' --input-files '[\"workflow_infile_0020\"]'"}
      step_name:
        valueFrom: "mProject_00000120"
      output_filenames: {default: ['mProject_00000120_outfile_0120']}
    out: [out, err, output_files]

  mProject_00000121:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000121_input
      command: {default: "wfbench --name mProject_00000121 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000121_outfile_0121\": 30030030}' --input-files '[\"workflow_infile_0021\"]'"}
      step_name:
        valueFrom: "mProject_00000121"
      output_filenames: {default: ['mProject_00000121_outfile_0121']}
    out: [out, err, output_files]

  mProject_00000122:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000122_input
      command: {default: "wfbench --name mProject_00000122 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000122_outfile_0122\": 30030030}' --input-files '[\"workflow_infile_0022\"]'"}
      step_name:
        valueFrom: "mProject_00000122"
      output_filenames: {default: ['mProject_00000122_outfile_0122']}
    out: [out, err, output_files]

  mProject_00000123:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000123_input
      command: {default: "wfbench --name mProject_00000123 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000123_outfile_0123\": 30030030}' --input-files '[\"workflow_infile_0023\"]'"}
      step_name:
        valueFrom: "mProject_00000123"
      output_filenames: {default: ['mProject_00000123_outfile_0123']}
    out: [out, err, output_files]

  mProject_00000124:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000124_input
      command: {default: "wfbench --name mProject_00000124 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000124_outfile_0124\": 30030030}' --input-files '[\"workflow_infile_0024\"]'"}
      step_name:
        valueFrom: "mProject_00000124"
      output_filenames: {default: ['mProject_00000124_outfile_0124']}
    out: [out, err, output_files]

  mProject_00000125:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000125_input
      command: {default: "wfbench --name mProject_00000125 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000125_outfile_0125\": 30030030}' --input-files '[\"workflow_infile_0025\"]'"}
      step_name:
        valueFrom: "mProject_00000125"
      output_filenames: {default: ['mProject_00000125_outfile_0125']}
    out: [out, err, output_files]

  mProject_00000126:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000126_input
      command: {default: "wfbench --name mProject_00000126 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000126_outfile_0126\": 30030030}' --input-files '[\"workflow_infile_0026\"]'"}
      step_name:
        valueFrom: "mProject_00000126"
      output_filenames: {default: ['mProject_00000126_outfile_0126']}
    out: [out, err, output_files]

  mProject_00000127:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000127_input
      command: {default: "wfbench --name mProject_00000127 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000127_outfile_0127\": 30030030}' --input-files '[\"workflow_infile_0027\"]'"}
      step_name:
        valueFrom: "mProject_00000127"
      output_filenames: {default: ['mProject_00000127_outfile_0127']}
    out: [out, err, output_files]

  mProject_00000187:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000187_input
      command: {default: "wfbench --name mProject_00000187 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000187_outfile_0187\": 30030030}' --input-files '[\"workflow_infile_0028\"]'"}
      step_name:
        valueFrom: "mProject_00000187"
      output_filenames: {default: ['mProject_00000187_outfile_0187']}
    out: [out, err, output_files]

  mProject_00000200:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000200_input
      command: {default: "wfbench --name mProject_00000200 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000200_outfile_0200\": 30030030}' --input-files '[\"workflow_infile_0029\"]'"}
      step_name:
        valueFrom: "mProject_00000200"
      output_filenames: {default: ['mProject_00000200_outfile_0200']}
    out: [out, err, output_files]

  mProject_00000212:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000212_input
      command: {default: "wfbench --name mProject_00000212 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000212_outfile_0212\": 30030030}' --input-files '[\"workflow_infile_0030\"]'"}
      step_name:
        valueFrom: "mProject_00000212"
      output_filenames: {default: ['mProject_00000212_outfile_0212']}
    out: [out, err, output_files]

  mProject_00000213:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000213_input
      command: {default: "wfbench --name mProject_00000213 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000213_outfile_0213\": 30030030}' --input-files '[\"workflow_infile_0031\"]'"}
      step_name:
        valueFrom: "mProject_00000213"
      output_filenames: {default: ['mProject_00000213_outfile_0213']}
    out: [out, err, output_files]

  mProject_00000223:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000223_input
      command: {default: "wfbench --name mProject_00000223 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000223_outfile_0223\": 30030030}' --input-files '[\"workflow_infile_0032\"]'"}
      step_name:
        valueFrom: "mProject_00000223"
      output_filenames: {default: ['mProject_00000223_outfile_0223']}
    out: [out, err, output_files]

  mProject_00000224:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000224_input
      command: {default: "wfbench --name mProject_00000224 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000224_outfile_0224\": 30030030}' --input-files '[\"workflow_infile_0033\"]'"}
      step_name:
        valueFrom: "mProject_00000224"
      output_filenames: {default: ['mProject_00000224_outfile_0224']}
    out: [out, err, output_files]

  mProject_00000225:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000225_input
      command: {default: "wfbench --name mProject_00000225 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000225_outfile_0225\": 30030030}' --input-files '[\"workflow_infile_0034\"]'"}
      step_name:
        valueFrom: "mProject_00000225"
      output_filenames: {default: ['mProject_00000225_outfile_0225']}
    out: [out, err, output_files]

  mProject_00000226:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000226_input
      command: {default: "wfbench --name mProject_00000226 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000226_outfile_0226\": 30030030}' --input-files '[\"workflow_infile_0035\"]'"}
      step_name:
        valueFrom: "mProject_00000226"
      output_filenames: {default: ['mProject_00000226_outfile_0226']}
    out: [out, err, output_files]

  mProject_00000231:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000231_input
      command: {default: "wfbench --name mProject_00000231 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000231_outfile_0231\": 30030030}' --input-files '[\"workflow_infile_0036\"]'"}
      step_name:
        valueFrom: "mProject_00000231"
      output_filenames: {default: ['mProject_00000231_outfile_0231']}
    out: [out, err, output_files]

  mProject_00000240:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000240_input
      command: {default: "wfbench --name mProject_00000240 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000240_outfile_0240\": 30030030}' --input-files '[\"workflow_infile_0037\"]'"}
      step_name:
        valueFrom: "mProject_00000240"
      output_filenames: {default: ['mProject_00000240_outfile_0240']}
    out: [out, err, output_files]

  mProject_00000255:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000255_input
      command: {default: "wfbench --name mProject_00000255 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000255_outfile_0255\": 30030030}' --input-files '[\"workflow_infile_0038\"]'"}
      step_name:
        valueFrom: "mProject_00000255"
      output_filenames: {default: ['mProject_00000255_outfile_0255']}
    out: [out, err, output_files]

  mProject_00000264:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000264_input
      command: {default: "wfbench --name mProject_00000264 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000264_outfile_0264\": 30030030}' --input-files '[\"workflow_infile_0039\"]'"}
      step_name:
        valueFrom: "mProject_00000264"
      output_filenames: {default: ['mProject_00000264_outfile_0264']}
    out: [out, err, output_files]

  mProject_00000267:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000267_input
      command: {default: "wfbench --name mProject_00000267 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000267_outfile_0267\": 30030030}' --input-files '[\"workflow_infile_0040\"]'"}
      step_name:
        valueFrom: "mProject_00000267"
      output_filenames: {default: ['mProject_00000267_outfile_0267']}
    out: [out, err, output_files]

  mProject_00000282:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000282_input
      command: {default: "wfbench --name mProject_00000282 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000282_outfile_0282\": 30030030}' --input-files '[\"workflow_infile_0041\"]'"}
      step_name:
        valueFrom: "mProject_00000282"
      output_filenames: {default: ['mProject_00000282_outfile_0282']}
    out: [out, err, output_files]

  mProject_00000291:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000291_input
      command: {default: "wfbench --name mProject_00000291 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000291_outfile_0291\": 30030030}' --input-files '[\"workflow_infile_0042\"]'"}
      step_name:
        valueFrom: "mProject_00000291"
      output_filenames: {default: ['mProject_00000291_outfile_0291']}
    out: [out, err, output_files]

  mDiffFit_00000010:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000002/output_files
      command: {default: "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000011 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000011_outfile_0011\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000001_outfile_0001\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000012 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000012_outfile_0012\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000004_outfile_0004\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000013 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000013_outfile_0013\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000014 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000014_outfile_0014\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000015 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000015_outfile_0015\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000001_outfile_0001\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000016 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000016_outfile_0016\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000001_outfile_0001\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000017 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000017_outfile_0017\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000017"
      output_filenames: {default: ['mDiffFit_00000017_outfile_0017']}
    out: [out, err, output_files]

  mDiffFit_00000248:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000248 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000248_outfile_0248\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000248"
      output_filenames: {default: ['mDiffFit_00000248_outfile_0248']}
    out: [out, err, output_files]

  mDiffFit_00000260:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000260 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000260_outfile_0260\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000264_outfile_0264\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000260"
      output_filenames: {default: ['mDiffFit_00000260_outfile_0260']}
    out: [out, err, output_files]

  mDiffFit_00000278:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000278 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000278_outfile_0278\": 30030030}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000282_outfile_0282\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000278"
      output_filenames: {default: ['mDiffFit_00000278_outfile_0278']}
    out: [out, err, output_files]

  mDiffFit_00000018:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000003/output_files
          - mProject_00000264/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000018 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000018_outfile_0018\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000282_outfile_0282\", \"mProject_00000264_outfile_0264\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000019 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000019_outfile_0019\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000020 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000020_outfile_0020\": 30030030}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000021 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000021_outfile_0021\": 30030030}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000002_outfile_0002\"]'"}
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
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000022 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000022_outfile_0022\": 30030030}' --input-files '[\"mProject_00000255_outfile_0255\", \"mProject_00000007_outfile_0007\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000023 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000023_outfile_0023\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000024 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000024_outfile_0024\": 30030030}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000024"
      output_filenames: {default: ['mDiffFit_00000024_outfile_0024']}
    out: [out, err, output_files]

  mDiffFit_00000025:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000025 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000025_outfile_0025\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000004_outfile_0004\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000026 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000026_outfile_0026\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000027 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000027_outfile_0027\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000028 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000028_outfile_0028\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000007_outfile_0007\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000029 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000029_outfile_0029\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000008_outfile_0008\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000030 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000030_outfile_0030\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000030"
      output_filenames: {default: ['mDiffFit_00000030_outfile_0030']}
    out: [out, err, output_files]

  mDiffFit_00000252:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000252 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000252_outfile_0252\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000252"
      output_filenames: {default: ['mDiffFit_00000252_outfile_0252']}
    out: [out, err, output_files]

  mDiffFit_00000031:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000031 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000031_outfile_0031\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000032 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000032_outfile_0032\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000033 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000033_outfile_0033\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000004_outfile_0004\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000034 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000034_outfile_0034\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000004_outfile_0004\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000035 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000035_outfile_0035\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000035"
      output_filenames: {default: ['mDiffFit_00000035_outfile_0035']}
    out: [out, err, output_files]

  mDiffFit_00000250:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000250 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000250_outfile_0250\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000250"
      output_filenames: {default: ['mDiffFit_00000250_outfile_0250']}
    out: [out, err, output_files]

  mDiffFit_00000259:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000259 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000259_outfile_0259\": 30030030}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000264_outfile_0264\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000259"
      output_filenames: {default: ['mDiffFit_00000259_outfile_0259']}
    out: [out, err, output_files]

  mDiffFit_00000277:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000277 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000277_outfile_0277\": 30030030}' --input-files '[\"mProject_00000282_outfile_0282\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000277"
      output_filenames: {default: ['mDiffFit_00000277_outfile_0277']}
    out: [out, err, output_files]

  mDiffFit_00000036:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000036 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000036_outfile_0036\": 30030030}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000037 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000037_outfile_0037\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000038 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000038_outfile_0038\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000039 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000039_outfile_0039\": 30030030}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000005_outfile_0005\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000039"
      output_filenames: {default: ['mDiffFit_00000039_outfile_0039']}
    out: [out, err, output_files]

  mDiffFit_00000247:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000247 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000247_outfile_0247\": 30030030}' --input-files '[\"mProject_00000255_outfile_0255\", \"mProject_00000005_outfile_0005\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000247"
      output_filenames: {default: ['mDiffFit_00000247_outfile_0247']}
    out: [out, err, output_files]

  mDiffFit_00000262:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000262 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000262_outfile_0262\": 30030030}' --input-files '[\"mProject_00000264_outfile_0264\", \"mProject_00000005_outfile_0005\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000262"
      output_filenames: {default: ['mDiffFit_00000262_outfile_0262']}
    out: [out, err, output_files]

  mDiffFit_00000280:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000280 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000280_outfile_0280\": 30030030}' --input-files '[\"mProject_00000282_outfile_0282\", \"mProject_00000005_outfile_0005\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000280"
      output_filenames: {default: ['mDiffFit_00000280_outfile_0280']}
    out: [out, err, output_files]

  mDiffFit_00000040:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000040 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000040_outfile_0040\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000041 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000041_outfile_0041\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000042 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000042_outfile_0042\": 30030030}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000042"
      output_filenames: {default: ['mDiffFit_00000042_outfile_0042']}
    out: [out, err, output_files]

  mDiffFit_00000254:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000254 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000254_outfile_0254\": 30030030}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000254"
      output_filenames: {default: ['mDiffFit_00000254_outfile_0254']}
    out: [out, err, output_files]

  mDiffFit_00000263:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000263 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000263_outfile_0263\": 30030030}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000264_outfile_0264\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000263"
      output_filenames: {default: ['mDiffFit_00000263_outfile_0263']}
    out: [out, err, output_files]

  mDiffFit_00000281:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000281 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000281_outfile_0281\": 30030030}' --input-files '[\"mProject_00000282_outfile_0282\", \"mProject_00000006_outfile_0006\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000281"
      output_filenames: {default: ['mDiffFit_00000281_outfile_0281']}
    out: [out, err, output_files]

  mDiffFit_00000043:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000008/output_files
      command: {default: "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000007_outfile_0007\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000044"
      output_filenames: {default: ['mDiffFit_00000044_outfile_0044']}
    out: [out, err, output_files]

  mDiffFit_00000256:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000255/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000256 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000256_outfile_0256\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000264_outfile_0264\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000256"
      output_filenames: {default: ['mDiffFit_00000256_outfile_0256']}
    out: [out, err, output_files]

  mDiffFit_00000274:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mProject_00000255/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000274 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000274_outfile_0274\": 30030030}' --input-files '[\"mProject_00000007_outfile_0007\", \"mProject_00000282_outfile_0282\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000274"
      output_filenames: {default: ['mDiffFit_00000274_outfile_0274']}
    out: [out, err, output_files]

  mDiffFit_00000045:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000009/output_files
      command: {default: "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000045"
      output_filenames: {default: ['mDiffFit_00000045_outfile_0045']}
    out: [out, err, output_files]

  mDiffFit_00000249:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000249 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000249_outfile_0249\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000249"
      output_filenames: {default: ['mDiffFit_00000249_outfile_0249']}
    out: [out, err, output_files]

  mDiffFit_00000261:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000261 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000261_outfile_0261\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000264_outfile_0264\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000261"
      output_filenames: {default: ['mDiffFit_00000261_outfile_0261']}
    out: [out, err, output_files]

  mDiffFit_00000279:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000008/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000279 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000279_outfile_0279\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mProject_00000282_outfile_0282\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000279"
      output_filenames: {default: ['mDiffFit_00000279_outfile_0279']}
    out: [out, err, output_files]

  mDiffFit_00000251:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000009/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mDiffFit_00000251 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000251_outfile_0251\": 30030030}' --input-files '[\"mProject_00000009_outfile_0009\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000251"
      output_filenames: {default: ['mDiffFit_00000251_outfile_0251']}
    out: [out, err, output_files]

  mDiffFit_00000258:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000009/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mDiffFit_00000258 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000258_outfile_0258\": 30030030}' --input-files '[\"mProject_00000264_outfile_0264\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000258"
      output_filenames: {default: ['mDiffFit_00000258_outfile_0258']}
    out: [out, err, output_files]

  mDiffFit_00000276:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000009/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mDiffFit_00000276 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000276_outfile_0276\": 30030030}' --input-files '[\"mProject_00000282_outfile_0282\", \"mProject_00000009_outfile_0009\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000276"
      output_filenames: {default: ['mDiffFit_00000276_outfile_0276']}
    out: [out, err, output_files]

  mDiffFit_00000069:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000061/output_files
      command: {default: "wfbench --name mDiffFit_00000069 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000069_outfile_0069\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000070 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000070_outfile_0070\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000071 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000071_outfile_0071\": 30030030}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000072 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000072_outfile_0072\": 30030030}' --input-files '[\"mProject_00000064_outfile_0064\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000073 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000073_outfile_0073\": 30030030}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000074 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000074_outfile_0074\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000075 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000075_outfile_0075\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000076 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000076_outfile_0076\": 30030030}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000076"
      output_filenames: {default: ['mDiffFit_00000076_outfile_0076']}
    out: [out, err, output_files]

  mDiffFit_00000245:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000245 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000245_outfile_0245\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000245"
      output_filenames: {default: ['mDiffFit_00000245_outfile_0245']}
    out: [out, err, output_files]

  mDiffFit_00000271:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000271 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000271_outfile_0271\": 30030030}' --input-files '[\"mProject_00000267_outfile_0267\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000271"
      output_filenames: {default: ['mDiffFit_00000271_outfile_0271']}
    out: [out, err, output_files]

  mDiffFit_00000077:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000062/output_files
      command: {default: "wfbench --name mDiffFit_00000077 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000077_outfile_0077\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000062_outfile_0062\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000078 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000078_outfile_0078\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000063_outfile_0063\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000079 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000079_outfile_0079\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000080 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000080_outfile_0080\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000081 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000081_outfile_0081\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000066_outfile_0066\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000082 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000082_outfile_0082\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000067_outfile_0067\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000083 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000083_outfile_0083\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000083"
      output_filenames: {default: ['mDiffFit_00000083_outfile_0083']}
    out: [out, err, output_files]

  mDiffFit_00000242:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000242 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000242_outfile_0242\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000240_outfile_0240\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000242"
      output_filenames: {default: ['mDiffFit_00000242_outfile_0242']}
    out: [out, err, output_files]

  mDiffFit_00000269:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000061/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000269 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000269_outfile_0269\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mProject_00000267_outfile_0267\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000269"
      output_filenames: {default: ['mDiffFit_00000269_outfile_0269']}
    out: [out, err, output_files]

  mDiffFit_00000084:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000063/output_files
      command: {default: "wfbench --name mDiffFit_00000084 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000084_outfile_0084\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000063_outfile_0063\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000085 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000085_outfile_0085\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000086 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000086_outfile_0086\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000087 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000087_outfile_0087\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000062_outfile_0062\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000088 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000088_outfile_0088\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000067_outfile_0067\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000089 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000089_outfile_0089\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000089"
      output_filenames: {default: ['mDiffFit_00000089_outfile_0089']}
    out: [out, err, output_files]

  mDiffFit_00000238:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000238 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000238_outfile_0238\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000238"
      output_filenames: {default: ['mDiffFit_00000238_outfile_0238']}
    out: [out, err, output_files]

  mDiffFit_00000265:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000062/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000265 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000265_outfile_0265\": 30030030}' --input-files '[\"mProject_00000062_outfile_0062\", \"mProject_00000267_outfile_0267\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000265"
      output_filenames: {default: ['mDiffFit_00000265_outfile_0265']}
    out: [out, err, output_files]

  mDiffFit_00000090:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000064/output_files
      command: {default: "wfbench --name mDiffFit_00000090 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000090_outfile_0090\": 30030030}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000091 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000091_outfile_0091\": 30030030}' --input-files '[\"mProject_00000063_outfile_0063\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000092 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000092_outfile_0092\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000063_outfile_0063\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000093 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000093_outfile_0093\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000063_outfile_0063\"]'"}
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
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000094 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000094_outfile_0094\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000063_outfile_0063\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000094"
      output_filenames: {default: ['mDiffFit_00000094_outfile_0094']}
    out: [out, err, output_files]

  mDiffFit_00000273:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000063/output_files
          - mProject_00000240/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000273 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000273_outfile_0273\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000063_outfile_0063\", \"mProject_00000267_outfile_0267\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000273"
      output_filenames: {default: ['mDiffFit_00000273_outfile_0273']}
    out: [out, err, output_files]

  mDiffFit_00000095:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000065/output_files
      command: {default: "wfbench --name mDiffFit_00000095 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000095_outfile_0095\": 30030030}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000096 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000096_outfile_0096\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000097 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000097_outfile_0097\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000098 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000098_outfile_0098\": 30030030}' --input-files '[\"mProject_00000068_outfile_0068\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000098"
      output_filenames: {default: ['mDiffFit_00000098_outfile_0098']}
    out: [out, err, output_files]

  mDiffFit_00000244:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000244 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000244_outfile_0244\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000244"
      output_filenames: {default: ['mDiffFit_00000244_outfile_0244']}
    out: [out, err, output_files]

  mDiffFit_00000270:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000064/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000270 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000270_outfile_0270\": 30030030}' --input-files '[\"mProject_00000267_outfile_0267\", \"mProject_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000270"
      output_filenames: {default: ['mDiffFit_00000270_outfile_0270']}
    out: [out, err, output_files]

  mDiffFit_00000099:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000099 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000099_outfile_0099\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000100 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000100_outfile_0100\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000101 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000101_outfile_0101\": 30030030}' --input-files '[\"mProject_00000065_outfile_0065\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000101"
      output_filenames: {default: ['mDiffFit_00000101_outfile_0101']}
    out: [out, err, output_files]

  mDiffFit_00000239:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000239 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000239_outfile_0239\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000239"
      output_filenames: {default: ['mDiffFit_00000239_outfile_0239']}
    out: [out, err, output_files]

  mDiffFit_00000266:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000065/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000266 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000266_outfile_0266\": 30030030}' --input-files '[\"mProject_00000267_outfile_0267\", \"mProject_00000065_outfile_0065\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000266"
      output_filenames: {default: ['mDiffFit_00000266_outfile_0266']}
    out: [out, err, output_files]

  mDiffFit_00000102:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000067/output_files
      command: {default: "wfbench --name mDiffFit_00000102 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000102_outfile_0102\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000067_outfile_0067\"]'"}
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
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000103 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000103_outfile_0103\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000267_outfile_0267\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000103"
      output_filenames: {default: ['mDiffFit_00000103_outfile_0103']}
    out: [out, err, output_files]

  mDiffFit_00000243:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000243 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000243_outfile_0243\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000240_outfile_0240\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000243"
      output_filenames: {default: ['mDiffFit_00000243_outfile_0243']}
    out: [out, err, output_files]

  mDiffFit_00000104:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000068/output_files
      command: {default: "wfbench --name mDiffFit_00000104 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000104_outfile_0104\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000068_outfile_0068\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000104"
      output_filenames: {default: ['mDiffFit_00000104_outfile_0104']}
    out: [out, err, output_files]

  mDiffFit_00000246:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mDiffFit_00000246 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000246_outfile_0246\": 30030030}' --input-files '[\"mProject_00000240_outfile_0240\", \"mProject_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000246"
      output_filenames: {default: ['mDiffFit_00000246_outfile_0246']}
    out: [out, err, output_files]

  mDiffFit_00000272:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000067/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mDiffFit_00000272 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000272_outfile_0272\": 30030030}' --input-files '[\"mProject_00000067_outfile_0067\", \"mProject_00000267_outfile_0267\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000272"
      output_filenames: {default: ['mDiffFit_00000272_outfile_0272']}
    out: [out, err, output_files]

  mDiffFit_00000128:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000120/output_files
      command: {default: "wfbench --name mDiffFit_00000128 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000128_outfile_0128\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000129 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000129_outfile_0129\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000130 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000130_outfile_0130\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000131 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000131_outfile_0131\": 30030030}' --input-files '[\"mProject_00000119_outfile_0119\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000132 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000132_outfile_0132\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000133 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000133_outfile_0133\": 30030030}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000134 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000134_outfile_0134\": 30030030}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000119_outfile_0119\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000135 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000135_outfile_0135\": 30030030}' --input-files '[\"mProject_00000119_outfile_0119\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000135"
      output_filenames: {default: ['mDiffFit_00000135_outfile_0135']}
    out: [out, err, output_files]

  mDiffFit_00000290:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000119/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000290 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000290_outfile_0290\": 30030030}' --input-files '[\"mProject_00000119_outfile_0119\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000290"
      output_filenames: {default: ['mDiffFit_00000290_outfile_0290']}
    out: [out, err, output_files]

  mDiffFit_00000136:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000121/output_files
      command: {default: "wfbench --name mDiffFit_00000136 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000136_outfile_0136\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000120_outfile_0120\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000137 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000137_outfile_0137\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000122_outfile_0122\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000138 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000138_outfile_0138\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000139 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000139_outfile_0139\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000124_outfile_0124\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000140 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000140_outfile_0140\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000125_outfile_0125\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000141 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000141_outfile_0141\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000126_outfile_0126\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000142 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000142_outfile_0142\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000142"
      output_filenames: {default: ['mDiffFit_00000142_outfile_0142']}
    out: [out, err, output_files]

  mDiffFit_00000288:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000120/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000288 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000288_outfile_0288\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000288"
      output_filenames: {default: ['mDiffFit_00000288_outfile_0288']}
    out: [out, err, output_files]

  mDiffFit_00000143:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000122/output_files
      command: {default: "wfbench --name mDiffFit_00000143 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000143_outfile_0143\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000122_outfile_0122\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000144 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000144_outfile_0144\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000145 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000145_outfile_0145\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000124_outfile_0124\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000146 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000146_outfile_0146\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000125_outfile_0125\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000147 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000147_outfile_0147\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000126_outfile_0126\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000148 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000148_outfile_0148\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000148"
      output_filenames: {default: ['mDiffFit_00000148_outfile_0148']}
    out: [out, err, output_files]

  mDiffFit_00000286:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000286 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000286_outfile_0286\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000286"
      output_filenames: {default: ['mDiffFit_00000286_outfile_0286']}
    out: [out, err, output_files]

  mDiffFit_00000149:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000122/output_files
          - mProject_00000123/output_files
      command: {default: "wfbench --name mDiffFit_00000149 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000149_outfile_0149\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000150 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000150_outfile_0150\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000124_outfile_0124\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000151 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000151_outfile_0151\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000125_outfile_0125\"]'"}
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
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000152 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000152_outfile_0152\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000291_outfile_0291\", \"mProject_00000126_outfile_0126\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000153 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000153_outfile_0153\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000153"
      output_filenames: {default: ['mDiffFit_00000153_outfile_0153']}
    out: [out, err, output_files]

  mDiffFit_00000154:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000124/output_files
      command: {default: "wfbench --name mDiffFit_00000154 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000154_outfile_0154\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000155 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000155_outfile_0155\": 30030030}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000156 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000156_outfile_0156\": 30030030}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000123_outfile_0123\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000157 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000157_outfile_0157\": 30030030}' --input-files '[\"mProject_00000123_outfile_0123\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000157"
      output_filenames: {default: ['mDiffFit_00000157_outfile_0157']}
    out: [out, err, output_files]

  mDiffFit_00000287:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000123/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000287 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000287_outfile_0287\": 30030030}' --input-files '[\"mProject_00000291_outfile_0291\", \"mProject_00000123_outfile_0123\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000287"
      output_filenames: {default: ['mDiffFit_00000287_outfile_0287']}
    out: [out, err, output_files]

  mDiffFit_00000158:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000125/output_files
      command: {default: "wfbench --name mDiffFit_00000158 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000158_outfile_0158\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000125_outfile_0125\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000159 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000159_outfile_0159\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000126_outfile_0126\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000160 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000160_outfile_0160\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000160"
      output_filenames: {default: ['mDiffFit_00000160_outfile_0160']}
    out: [out, err, output_files]

  mDiffFit_00000289:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000124/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000289 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000289_outfile_0289\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000289"
      output_filenames: {default: ['mDiffFit_00000289_outfile_0289']}
    out: [out, err, output_files]

  mDiffFit_00000161:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000126/output_files
      command: {default: "wfbench --name mDiffFit_00000161 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000161_outfile_0161\": 30030030}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000125_outfile_0125\"]'"}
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
      command: {default: "wfbench --name mDiffFit_00000162 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000162_outfile_0162\": 30030030}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000162"
      output_filenames: {default: ['mDiffFit_00000162_outfile_0162']}
    out: [out, err, output_files]

  mDiffFit_00000283:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000125/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000283 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000283_outfile_0283\": 30030030}' --input-files '[\"mProject_00000125_outfile_0125\", \"mProject_00000291_outfile_0291\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000283"
      output_filenames: {default: ['mDiffFit_00000283_outfile_0283']}
    out: [out, err, output_files]

  mDiffFit_00000163:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000126/output_files
          - mProject_00000127/output_files
      command: {default: "wfbench --name mDiffFit_00000163 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000163_outfile_0163\": 30030030}' --input-files '[\"mProject_00000126_outfile_0126\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000163"
      output_filenames: {default: ['mDiffFit_00000163_outfile_0163']}
    out: [out, err, output_files]

  mDiffFit_00000285:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000127/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mDiffFit_00000285 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000285_outfile_0285\": 30030030}' --input-files '[\"mProject_00000291_outfile_0291\", \"mProject_00000127_outfile_0127\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000285"
      output_filenames: {default: ['mDiffFit_00000285_outfile_0285']}
    out: [out, err, output_files]

  mDiffFit_00000185:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000223/output_files
      command: {default: "wfbench --name mDiffFit_00000185 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000185_outfile_0185\": 30030030}' --input-files '[\"mProject_00000187_outfile_0187\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000185"
      output_filenames: {default: ['mDiffFit_00000185_outfile_0185']}
    out: [out, err, output_files]

  mDiffFit_00000211:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000211 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000211_outfile_0211\": 30030030}' --input-files '[\"mProject_00000187_outfile_0187\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000211"
      output_filenames: {default: ['mDiffFit_00000211_outfile_0211']}
    out: [out, err, output_files]

  mDiffFit_00000203:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000213/output_files
      command: {default: "wfbench --name mDiffFit_00000203 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000203_outfile_0203\": 30030030}' --input-files '[\"mProject_00000187_outfile_0187\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000203"
      output_filenames: {default: ['mDiffFit_00000203_outfile_0203']}
    out: [out, err, output_files]

  mDiffFit_00000189:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000212/output_files
      command: {default: "wfbench --name mDiffFit_00000189 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000189_outfile_0189\": 30030030}' --input-files '[\"mProject_00000212_outfile_0212\", \"mProject_00000187_outfile_0187\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000189"
      output_filenames: {default: ['mDiffFit_00000189_outfile_0189']}
    out: [out, err, output_files]

  mDiffFit_00000208:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000208 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000208_outfile_0208\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000187_outfile_0187\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000208"
      output_filenames: {default: ['mDiffFit_00000208_outfile_0208']}
    out: [out, err, output_files]

  mDiffFit_00000235:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000200/output_files
      command: {default: "wfbench --name mDiffFit_00000235 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000235_outfile_0235\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000187_outfile_0187\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000235"
      output_filenames: {default: ['mDiffFit_00000235_outfile_0235']}
    out: [out, err, output_files]

  mDiffFit_00000207:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000207 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000207_outfile_0207\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mProject_00000187_outfile_0187\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000207"
      output_filenames: {default: ['mDiffFit_00000207_outfile_0207']}
    out: [out, err, output_files]

  mDiffFit_00000236:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mDiffFit_00000236 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000236_outfile_0236\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000187_outfile_0187\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000236"
      output_filenames: {default: ['mDiffFit_00000236_outfile_0236']}
    out: [out, err, output_files]

  mDiffFit_00000179:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000212/output_files
      command: {default: "wfbench --name mDiffFit_00000179 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000179_outfile_0179\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000212_outfile_0212\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000179"
      output_filenames: {default: ['mDiffFit_00000179_outfile_0179']}
    out: [out, err, output_files]

  mDiffFit_00000182:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000182 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000182_outfile_0182\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000225_outfile_0225\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000182"
      output_filenames: {default: ['mDiffFit_00000182_outfile_0182']}
    out: [out, err, output_files]

  mDiffFit_00000197:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000213/output_files
      command: {default: "wfbench --name mDiffFit_00000197 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000197_outfile_0197\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000197"
      output_filenames: {default: ['mDiffFit_00000197_outfile_0197']}
    out: [out, err, output_files]

  mDiffFit_00000220:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000220 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000220_outfile_0220\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000220"
      output_filenames: {default: ['mDiffFit_00000220_outfile_0220']}
    out: [out, err, output_files]

  mDiffFit_00000202:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000223/output_files
      command: {default: "wfbench --name mDiffFit_00000202 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000202_outfile_0202\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000202"
      output_filenames: {default: ['mDiffFit_00000202_outfile_0202']}
    out: [out, err, output_files]

  mDiffFit_00000219:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000219 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000219_outfile_0219\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000226_outfile_0226\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000219"
      output_filenames: {default: ['mDiffFit_00000219_outfile_0219']}
    out: [out, err, output_files]

  mDiffFit_00000210:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mDiffFit_00000210 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000210_outfile_0210\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mProject_00000224_outfile_0224\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000210"
      output_filenames: {default: ['mDiffFit_00000210_outfile_0210']}
    out: [out, err, output_files]

  mDiffFit_00000186:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000186 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000186_outfile_0186\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mProject_00000212_outfile_0212\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000186"
      output_filenames: {default: ['mDiffFit_00000186_outfile_0186']}
    out: [out, err, output_files]

  mDiffFit_00000193:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000213/output_files
      command: {default: "wfbench --name mDiffFit_00000193 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000193_outfile_0193\": 30030030}' --input-files '[\"mProject_00000212_outfile_0212\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000193"
      output_filenames: {default: ['mDiffFit_00000193_outfile_0193']}
    out: [out, err, output_files]

  mDiffFit_00000195:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000223/output_files
      command: {default: "wfbench --name mDiffFit_00000195 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000195_outfile_0195\": 30030030}' --input-files '[\"mProject_00000212_outfile_0212\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000195"
      output_filenames: {default: ['mDiffFit_00000195_outfile_0195']}
    out: [out, err, output_files]

  mDiffFit_00000198:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000198 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000198_outfile_0198\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000212_outfile_0212\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000198"
      output_filenames: {default: ['mDiffFit_00000198_outfile_0198']}
    out: [out, err, output_files]

  mDiffFit_00000216:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000216 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000216_outfile_0216\": 30030030}' --input-files '[\"mProject_00000212_outfile_0212\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000216"
      output_filenames: {default: ['mDiffFit_00000216_outfile_0216']}
    out: [out, err, output_files]

  mDiffFit_00000233:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000212/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mDiffFit_00000233 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000233_outfile_0233\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000212_outfile_0212\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000233"
      output_filenames: {default: ['mDiffFit_00000233_outfile_0233']}
    out: [out, err, output_files]

  mDiffFit_00000188:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000213/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mDiffFit_00000188 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000188_outfile_0188\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000188"
      output_filenames: {default: ['mDiffFit_00000188_outfile_0188']}
    out: [out, err, output_files]

  mDiffFit_00000196:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000213/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000196 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000196_outfile_0196\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000196"
      output_filenames: {default: ['mDiffFit_00000196_outfile_0196']}
    out: [out, err, output_files]

  mDiffFit_00000217:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000213/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000217 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000217_outfile_0217\": 30030030}' --input-files '[\"mProject_00000231_outfile_0231\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000217"
      output_filenames: {default: ['mDiffFit_00000217_outfile_0217']}
    out: [out, err, output_files]

  mDiffFit_00000222:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000213/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000222 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000222_outfile_0222\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000213_outfile_0213\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000222"
      output_filenames: {default: ['mDiffFit_00000222_outfile_0222']}
    out: [out, err, output_files]

  mDiffFit_00000232:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000213/output_files
          - mProject_00000223/output_files
      command: {default: "wfbench --name mDiffFit_00000232 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000232_outfile_0232\": 30030030}' --input-files '[\"mProject_00000213_outfile_0213\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000232"
      output_filenames: {default: ['mDiffFit_00000232_outfile_0232']}
    out: [out, err, output_files]

  mDiffFit_00000181:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000223/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000181 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000181_outfile_0181\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000181"
      output_filenames: {default: ['mDiffFit_00000181_outfile_0181']}
    out: [out, err, output_files]

  mDiffFit_00000183:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000223/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000183 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000183_outfile_0183\": 30030030}' --input-files '[\"mProject_00000231_outfile_0231\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000183"
      output_filenames: {default: ['mDiffFit_00000183_outfile_0183']}
    out: [out, err, output_files]

  mDiffFit_00000191:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000223/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000191 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000191_outfile_0191\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000191"
      output_filenames: {default: ['mDiffFit_00000191_outfile_0191']}
    out: [out, err, output_files]

  mDiffFit_00000218:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000223/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mDiffFit_00000218 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000218_outfile_0218\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000223_outfile_0223\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000218"
      output_filenames: {default: ['mDiffFit_00000218_outfile_0218']}
    out: [out, err, output_files]

  mDiffFit_00000192:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000224/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000192 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000192_outfile_0192\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000192"
      output_filenames: {default: ['mDiffFit_00000192_outfile_0192']}
    out: [out, err, output_files]

  mDiffFit_00000215:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000224/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mDiffFit_00000215 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000215_outfile_0215\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000224_outfile_0224\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000215"
      output_filenames: {default: ['mDiffFit_00000215_outfile_0215']}
    out: [out, err, output_files]

  mDiffFit_00000228:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000224/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000228 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000228_outfile_0228\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mProject_00000226_outfile_0226\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000228"
      output_filenames: {default: ['mDiffFit_00000228_outfile_0228']}
    out: [out, err, output_files]

  mDiffFit_00000227:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000225/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000227 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000227_outfile_0227\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000227"
      output_filenames: {default: ['mDiffFit_00000227_outfile_0227']}
    out: [out, err, output_files]

  mDiffFit_00000230:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000225/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mDiffFit_00000230 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000230_outfile_0230\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mProject_00000226_outfile_0226\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000230"
      output_filenames: {default: ['mDiffFit_00000230_outfile_0230']}
    out: [out, err, output_files]

  mDiffFit_00000199:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000226/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mDiffFit_00000199 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000199_outfile_0199\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mProject_00000231_outfile_0231\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000199"
      output_filenames: {default: ['mDiffFit_00000199_outfile_0199']}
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
          - mDiffFit_00000247/output_files
          - mDiffFit_00000248/output_files
          - mDiffFit_00000249/output_files
          - mDiffFit_00000250/output_files
          - mDiffFit_00000251/output_files
          - mDiffFit_00000252/output_files
          - mDiffFit_00000254/output_files
          - mDiffFit_00000256/output_files
          - mDiffFit_00000258/output_files
          - mDiffFit_00000259/output_files
          - mDiffFit_00000260/output_files
          - mDiffFit_00000261/output_files
          - mDiffFit_00000262/output_files
          - mDiffFit_00000263/output_files
          - mDiffFit_00000274/output_files
          - mDiffFit_00000276/output_files
          - mDiffFit_00000277/output_files
          - mDiffFit_00000278/output_files
          - mDiffFit_00000279/output_files
          - mDiffFit_00000280/output_files
          - mDiffFit_00000281/output_files
      command: {default: "wfbench --name mConcatFit_00000046 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000046_outfile_0046\": 30030030}' --input-files '[\"mDiffFit_00000254_outfile_0254\", \"mDiffFit_00000251_outfile_0251\", \"mDiffFit_00000014_outfile_0014\", \"mDiffFit_00000278_outfile_0278\", \"mDiffFit_00000032_outfile_0032\", \"mDiffFit_00000028_outfile_0028\", \"mDiffFit_00000029_outfile_0029\", \"mDiffFit_00000017_outfile_0017\", \"mDiffFit_00000041_outfile_0041\", \"mDiffFit_00000260_outfile_0260\", \"mDiffFit_00000039_outfile_0039\", \"mDiffFit_00000031_outfile_0031\", \"mDiffFit_00000258_outfile_0258\", \"mDiffFit_00000022_outfile_0022\", \"mDiffFit_00000015_outfile_0015\", \"mDiffFit_00000262_outfile_0262\", \"mDiffFit_00000274_outfile_0274\", \"mDiffFit_00000027_outfile_0027\", \"mDiffFit_00000045_outfile_0045\", \"mDiffFit_00000277_outfile_0277\", \"mDiffFit_00000018_outfile_0018\", \"mDiffFit_00000011_outfile_0011\", \"mDiffFit_00000019_outfile_0019\", \"mDiffFit_00000020_outfile_0020\", \"mDiffFit_00000021_outfile_0021\", \"mDiffFit_00000249_outfile_0249\", \"mDiffFit_00000279_outfile_0279\", \"mDiffFit_00000030_outfile_0030\", \"mDiffFit_00000256_outfile_0256\", \"mDiffFit_00000280_outfile_0280\", \"mDiffFit_00000276_outfile_0276\", \"mDiffFit_00000025_outfile_0025\", \"mDiffFit_00000026_outfile_0026\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000042_outfile_0042\", \"mDiffFit_00000040_outfile_0040\", \"mDiffFit_00000247_outfile_0247\", \"mDiffFit_00000023_outfile_0023\", \"mDiffFit_00000248_outfile_0248\", \"mDiffFit_00000038_outfile_0038\", \"mDiffFit_00000037_outfile_0037\", \"mDiffFit_00000033_outfile_0033\", \"mDiffFit_00000252_outfile_0252\", \"mDiffFit_00000259_outfile_0259\", \"mDiffFit_00000024_outfile_0024\", \"mDiffFit_00000263_outfile_0263\", \"mDiffFit_00000250_outfile_0250\", \"mDiffFit_00000016_outfile_0016\", \"mDiffFit_00000261_outfile_0261\", \"mDiffFit_00000010_outfile_0010\", \"mDiffFit_00000034_outfile_0034\", \"mDiffFit_00000035_outfile_0035\", \"mDiffFit_00000043_outfile_0043\", \"mDiffFit_00000281_outfile_0281\", \"mDiffFit_00000036_outfile_0036\", \"mDiffFit_00000013_outfile_0013\", \"mDiffFit_00000012_outfile_0012\"]'"}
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
          - mBackground_00000253/output_files
          - mBackground_00000257/output_files
          - mBackground_00000275/output_files
      command: {default: "wfbench --name mImgtbl_00000057 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000057_outfile_0057\": 30030030}' --input-files '[\"mBackground_00000050_outfile_0050\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000051_outfile_0051\", \"mBackground_00000253_outfile_0253\", \"mBackground_00000056_outfile_0056\", \"mBackground_00000052_outfile_0052\", \"mBackground_00000049_outfile_0049\", \"mBackground_00000275_outfile_0275\", \"mBackground_00000257_outfile_0257\", \"mBackground_00000055_outfile_0055\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000048_outfile_0048\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000057"
      output_filenames: {default: ['mImgtbl_00000057_outfile_0057']}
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
          - mDiffFit_00000238/output_files
          - mDiffFit_00000239/output_files
          - mDiffFit_00000242/output_files
          - mDiffFit_00000243/output_files
          - mDiffFit_00000244/output_files
          - mDiffFit_00000245/output_files
          - mDiffFit_00000246/output_files
          - mDiffFit_00000265/output_files
          - mDiffFit_00000266/output_files
          - mDiffFit_00000269/output_files
          - mDiffFit_00000270/output_files
          - mDiffFit_00000271/output_files
          - mDiffFit_00000272/output_files
          - mDiffFit_00000273/output_files
      command: {default: "wfbench --name mConcatFit_00000105 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000105_outfile_0105\": 30030030}' --input-files '[\"mDiffFit_00000070_outfile_0070\", \"mDiffFit_00000239_outfile_0239\", \"mDiffFit_00000098_outfile_0098\", \"mDiffFit_00000092_outfile_0092\", \"mDiffFit_00000084_outfile_0084\", \"mDiffFit_00000069_outfile_0069\", \"mDiffFit_00000090_outfile_0090\", \"mDiffFit_00000103_outfile_0103\", \"mDiffFit_00000272_outfile_0272\", \"mDiffFit_00000269_outfile_0269\", \"mDiffFit_00000075_outfile_0075\", \"mDiffFit_00000078_outfile_0078\", \"mDiffFit_00000100_outfile_0100\", \"mDiffFit_00000076_outfile_0076\", \"mDiffFit_00000081_outfile_0081\", \"mDiffFit_00000270_outfile_0270\", \"mDiffFit_00000077_outfile_0077\", \"mDiffFit_00000071_outfile_0071\", \"mDiffFit_00000104_outfile_0104\", \"mDiffFit_00000088_outfile_0088\", \"mDiffFit_00000271_outfile_0271\", \"mDiffFit_00000094_outfile_0094\", \"mDiffFit_00000093_outfile_0093\", \"mDiffFit_00000096_outfile_0096\", \"mDiffFit_00000102_outfile_0102\", \"mDiffFit_00000082_outfile_0082\", \"mDiffFit_00000074_outfile_0074\", \"mDiffFit_00000101_outfile_0101\", \"mDiffFit_00000244_outfile_0244\", \"mDiffFit_00000095_outfile_0095\", \"mDiffFit_00000265_outfile_0265\", \"mDiffFit_00000245_outfile_0245\", \"mDiffFit_00000083_outfile_0083\", \"mDiffFit_00000273_outfile_0273\", \"mDiffFit_00000238_outfile_0238\", \"mDiffFit_00000089_outfile_0089\", \"mDiffFit_00000086_outfile_0086\", \"mDiffFit_00000266_outfile_0266\", \"mDiffFit_00000091_outfile_0091\", \"mDiffFit_00000099_outfile_0099\", \"mDiffFit_00000085_outfile_0085\", \"mDiffFit_00000246_outfile_0246\", \"mDiffFit_00000087_outfile_0087\", \"mDiffFit_00000072_outfile_0072\", \"mDiffFit_00000242_outfile_0242\", \"mDiffFit_00000243_outfile_0243\", \"mDiffFit_00000079_outfile_0079\", \"mDiffFit_00000097_outfile_0097\", \"mDiffFit_00000080_outfile_0080\", \"mDiffFit_00000073_outfile_0073\"]'"}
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
          - mBackground_00000241/output_files
          - mBackground_00000268/output_files
      command: {default: "wfbench --name mImgtbl_00000116 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000116_outfile_0116\": 30030030}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000110_outfile_0110\", \"mBackground_00000107_outfile_0107\", \"mBackground_00000241_outfile_0241\", \"mBackground_00000115_outfile_0115\", \"mBackground_00000111_outfile_0111\", \"mBackground_00000268_outfile_0268\", \"mBackground_00000113_outfile_0113\", \"mBackground_00000114_outfile_0114\", \"mBackground_00000112_outfile_0112\", \"mBackground_00000109_outfile_0109\"]'"}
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
          - mDiffFit_00000283/output_files
          - mDiffFit_00000285/output_files
          - mDiffFit_00000286/output_files
          - mDiffFit_00000287/output_files
          - mDiffFit_00000288/output_files
          - mDiffFit_00000289/output_files
          - mDiffFit_00000290/output_files
      command: {default: "wfbench --name mConcatFit_00000164 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000164_outfile_0164\": 30030030}' --input-files '[\"mDiffFit_00000161_outfile_0161\", \"mDiffFit_00000290_outfile_0290\", \"mDiffFit_00000133_outfile_0133\", \"mDiffFit_00000159_outfile_0159\", \"mDiffFit_00000134_outfile_0134\", \"mDiffFit_00000143_outfile_0143\", \"mDiffFit_00000157_outfile_0157\", \"mDiffFit_00000135_outfile_0135\", \"mDiffFit_00000288_outfile_0288\", \"mDiffFit_00000162_outfile_0162\", \"mDiffFit_00000132_outfile_0132\", \"mDiffFit_00000153_outfile_0153\", \"mDiffFit_00000149_outfile_0149\", \"mDiffFit_00000150_outfile_0150\", \"mDiffFit_00000163_outfile_0163\", \"mDiffFit_00000138_outfile_0138\", \"mDiffFit_00000154_outfile_0154\", \"mDiffFit_00000152_outfile_0152\", \"mDiffFit_00000136_outfile_0136\", \"mDiffFit_00000285_outfile_0285\", \"mDiffFit_00000158_outfile_0158\", \"mDiffFit_00000140_outfile_0140\", \"mDiffFit_00000144_outfile_0144\", \"mDiffFit_00000130_outfile_0130\", \"mDiffFit_00000139_outfile_0139\", \"mDiffFit_00000146_outfile_0146\", \"mDiffFit_00000142_outfile_0142\", \"mDiffFit_00000156_outfile_0156\", \"mDiffFit_00000160_outfile_0160\", \"mDiffFit_00000287_outfile_0287\", \"mDiffFit_00000289_outfile_0289\", \"mDiffFit_00000151_outfile_0151\", \"mDiffFit_00000286_outfile_0286\", \"mDiffFit_00000137_outfile_0137\", \"mDiffFit_00000128_outfile_0128\", \"mDiffFit_00000141_outfile_0141\", \"mDiffFit_00000147_outfile_0147\", \"mDiffFit_00000155_outfile_0155\", \"mDiffFit_00000145_outfile_0145\", \"mDiffFit_00000131_outfile_0131\", \"mDiffFit_00000283_outfile_0283\", \"mDiffFit_00000148_outfile_0148\", \"mDiffFit_00000129_outfile_0129\"]'"}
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
          - mBackground_00000284/output_files
      command: {default: "wfbench --name mImgtbl_00000175 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000175_outfile_0175\": 30030030}' --input-files '[\"mBackground_00000167_outfile_0167\", \"mBackground_00000166_outfile_0166\", \"mBackground_00000168_outfile_0168\", \"mBackground_00000284_outfile_0284\", \"mBackground_00000170_outfile_0170\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000173_outfile_0173\", \"mBackground_00000172_outfile_0172\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000174_outfile_0174\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000175"
      output_filenames: {default: ['mImgtbl_00000175_outfile_0175']}
    out: [out, err, output_files]

  mConcatFit_00000214:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000179/output_files
          - mDiffFit_00000181/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000183/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000186/output_files
          - mDiffFit_00000188/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000191/output_files
          - mDiffFit_00000192/output_files
          - mDiffFit_00000193/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000196/output_files
          - mDiffFit_00000197/output_files
          - mDiffFit_00000198/output_files
          - mDiffFit_00000199/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000207/output_files
          - mDiffFit_00000208/output_files
          - mDiffFit_00000210/output_files
          - mDiffFit_00000211/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000218/output_files
          - mDiffFit_00000219/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000227/output_files
          - mDiffFit_00000228/output_files
          - mDiffFit_00000230/output_files
          - mDiffFit_00000232/output_files
          - mDiffFit_00000233/output_files
          - mDiffFit_00000235/output_files
          - mDiffFit_00000236/output_files
      command: {default: "wfbench --name mConcatFit_00000214 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000214_outfile_0214\": 30030030}' --input-files '[\"mDiffFit_00000236_outfile_0236\", \"mDiffFit_00000189_outfile_0189\", \"mDiffFit_00000216_outfile_0216\", \"mDiffFit_00000222_outfile_0222\", \"mDiffFit_00000196_outfile_0196\", \"mDiffFit_00000202_outfile_0202\", \"mDiffFit_00000193_outfile_0193\", \"mDiffFit_00000208_outfile_0208\", \"mDiffFit_00000197_outfile_0197\", \"mDiffFit_00000227_outfile_0227\", \"mDiffFit_00000219_outfile_0219\", \"mDiffFit_00000230_outfile_0230\", \"mDiffFit_00000182_outfile_0182\", \"mDiffFit_00000211_outfile_0211\", \"mDiffFit_00000217_outfile_0217\", \"mDiffFit_00000198_outfile_0198\", \"mDiffFit_00000183_outfile_0183\", \"mDiffFit_00000192_outfile_0192\", \"mDiffFit_00000220_outfile_0220\", \"mDiffFit_00000181_outfile_0181\", \"mDiffFit_00000191_outfile_0191\", \"mDiffFit_00000215_outfile_0215\", \"mDiffFit_00000186_outfile_0186\", \"mDiffFit_00000210_outfile_0210\", \"mDiffFit_00000195_outfile_0195\", \"mDiffFit_00000235_outfile_0235\", \"mDiffFit_00000203_outfile_0203\", \"mDiffFit_00000188_outfile_0188\", \"mDiffFit_00000185_outfile_0185\", \"mDiffFit_00000218_outfile_0218\", \"mDiffFit_00000228_outfile_0228\", \"mDiffFit_00000232_outfile_0232\", \"mDiffFit_00000233_outfile_0233\", \"mDiffFit_00000207_outfile_0207\", \"mDiffFit_00000199_outfile_0199\", \"mDiffFit_00000179_outfile_0179\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000214"
      output_filenames: {default: ['mConcatFit_00000214_outfile_0214']}
    out: [out, err, output_files]

  mImgtbl_00000204:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000180/output_files
          - mBackground_00000184/output_files
          - mBackground_00000190/output_files
          - mBackground_00000201/output_files
          - mBackground_00000205/output_files
          - mBackground_00000209/output_files
          - mBackground_00000221/output_files
          - mBackground_00000229/output_files
          - mBackground_00000234/output_files
      command: {default: "wfbench --name mImgtbl_00000204 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000204_outfile_0204\": 30030030}' --input-files '[\"mBackground_00000180_outfile_0180\", \"mBackground_00000190_outfile_0190\", \"mBackground_00000221_outfile_0221\", \"mBackground_00000205_outfile_0205\", \"mBackground_00000229_outfile_0229\", \"mBackground_00000234_outfile_0234\", \"mBackground_00000184_outfile_0184\", \"mBackground_00000201_outfile_0201\", \"mBackground_00000209_outfile_0209\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000204"
      output_filenames: {default: ['mImgtbl_00000204_outfile_0204']}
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
          - mBackground_00000253/output_files
          - mBackground_00000257/output_files
          - mBackground_00000275/output_files
      command: {default: "wfbench --name mAdd_00000058 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000058_outfile_0058\": 30030030}' --input-files '[\"mBackground_00000050_outfile_0050\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000051_outfile_0051\", \"mBackground_00000253_outfile_0253\", \"mBackground_00000056_outfile_0056\", \"mBackground_00000052_outfile_0052\", \"mImgtbl_00000057_outfile_0057\", \"mBackground_00000049_outfile_0049\", \"mBackground_00000275_outfile_0275\", \"mBackground_00000257_outfile_0257\", \"mBackground_00000055_outfile_0055\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000048_outfile_0048\"]'"}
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
          - mBackground_00000241/output_files
          - mBackground_00000268/output_files
      command: {default: "wfbench --name mAdd_00000117 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000117_outfile_0117\": 30030030}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000110_outfile_0110\", \"mBackground_00000107_outfile_0107\", \"mBackground_00000241_outfile_0241\", \"mImgtbl_00000116_outfile_0116\", \"mBackground_00000115_outfile_0115\", \"mBackground_00000111_outfile_0111\", \"mBackground_00000268_outfile_0268\", \"mBackground_00000113_outfile_0113\", \"mBackground_00000114_outfile_0114\", \"mBackground_00000112_outfile_0112\", \"mBackground_00000109_outfile_0109\"]'"}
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
          - mBackground_00000284/output_files
      command: {default: "wfbench --name mAdd_00000176 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000176_outfile_0176\": 30030030}' --input-files '[\"mBackground_00000167_outfile_0167\", \"mImgtbl_00000175_outfile_0175\", \"mBackground_00000166_outfile_0166\", \"mBackground_00000168_outfile_0168\", \"mBackground_00000284_outfile_0284\", \"mBackground_00000170_outfile_0170\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000173_outfile_0173\", \"mBackground_00000172_outfile_0172\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000174_outfile_0174\"]'"}
      step_name:
        valueFrom: "mAdd_00000176"
      output_filenames: {default: ['mAdd_00000176_outfile_0176']}
    out: [out, err, output_files]

  mAdd_00000237:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000180/output_files
          - mBackground_00000184/output_files
          - mBackground_00000190/output_files
          - mBackground_00000201/output_files
          - mImgtbl_00000204/output_files
          - mBackground_00000205/output_files
          - mBackground_00000209/output_files
          - mBackground_00000221/output_files
          - mBackground_00000229/output_files
          - mBackground_00000234/output_files
      command: {default: "wfbench --name mAdd_00000237 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000237_outfile_0237\": 30030030}' --input-files '[\"mImgtbl_00000204_outfile_0204\", \"mBackground_00000180_outfile_0180\", \"mBackground_00000190_outfile_0190\", \"mBackground_00000221_outfile_0221\", \"mBackground_00000205_outfile_0205\", \"mBackground_00000229_outfile_0229\", \"mBackground_00000234_outfile_0234\", \"mBackground_00000184_outfile_0184\", \"mBackground_00000201_outfile_0201\", \"mBackground_00000209_outfile_0209\"]'"}
      step_name:
        valueFrom: "mAdd_00000237"
      output_filenames: {default: ['mAdd_00000237_outfile_0237']}
    out: [out, err, output_files]

  mBgModel_00000047:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000046/output_files
      command: {default: "wfbench --name mBgModel_00000047 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000047_outfile_0047\": 30030030}' --input-files '[\"mConcatFit_00000046_outfile_0046\"]'"}
      step_name:
        valueFrom: "mBgModel_00000047"
      output_filenames: {default: ['mBgModel_00000047_outfile_0047']}
    out: [out, err, output_files]

  mBgModel_00000106:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000105/output_files
      command: {default: "wfbench --name mBgModel_00000106 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000106_outfile_0106\": 30030030}' --input-files '[\"mConcatFit_00000105_outfile_0105\"]'"}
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
      command: {default: "wfbench --name mBgModel_00000165 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000165_outfile_0165\": 30030030}' --input-files '[\"mConcatFit_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mBgModel_00000165"
      output_filenames: {default: ['mBgModel_00000165_outfile_0165']}
    out: [out, err, output_files]

  mBgModel_00000206:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000214/output_files
      command: {default: "wfbench --name mBgModel_00000206 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000206_outfile_0206\": 30030030}' --input-files '[\"mConcatFit_00000214_outfile_0214\"]'"}
      step_name:
        valueFrom: "mBgModel_00000206"
      output_filenames: {default: ['mBgModel_00000206_outfile_0206']}
    out: [out, err, output_files]

  mBackground_00000048:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mBgModel_00000047/output_files
      command: {default: "wfbench --name mBackground_00000048 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000048_outfile_0048\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000001_outfile_0001\"]'"}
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
      command: {default: "wfbench --name mBackground_00000049 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000049_outfile_0049\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000002_outfile_0002\"]'"}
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
      command: {default: "wfbench --name mBackground_00000050 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000050_outfile_0050\": 30030030}' --input-files '[\"mProject_00000003_outfile_0003\", \"mBgModel_00000047_outfile_0047\"]'"}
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
      command: {default: "wfbench --name mBackground_00000051 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000051_outfile_0051\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000004_outfile_0004\"]'"}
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
      command: {default: "wfbench --name mBackground_00000052 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000052_outfile_0052\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000005_outfile_0005\"]'"}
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
      command: {default: "wfbench --name mBackground_00000053 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000053_outfile_0053\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000006_outfile_0006\"]'"}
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
      command: {default: "wfbench --name mBackground_00000054 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000054_outfile_0054\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000007_outfile_0007\"]'"}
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
      command: {default: "wfbench --name mBackground_00000055 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000055_outfile_0055\": 30030030}' --input-files '[\"mProject_00000008_outfile_0008\", \"mBgModel_00000047_outfile_0047\"]'"}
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
      command: {default: "wfbench --name mBackground_00000056 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000056_outfile_0056\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000009_outfile_0009\"]'"}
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
      command: {default: "wfbench --name mBackground_00000107 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000107_outfile_0107\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000060_outfile_0060\"]'"}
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
      command: {default: "wfbench --name mBackground_00000108 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000108_outfile_0108\": 30030030}' --input-files '[\"mProject_00000061_outfile_0061\", \"mBgModel_00000106_outfile_0106\"]'"}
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
      command: {default: "wfbench --name mBackground_00000109 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000109_outfile_0109\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000062_outfile_0062\"]'"}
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
      command: {default: "wfbench --name mBackground_00000110 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000110_outfile_0110\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000063_outfile_0063\"]'"}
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
      command: {default: "wfbench --name mBackground_00000111 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000111_outfile_0111\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000064_outfile_0064\"]'"}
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
      command: {default: "wfbench --name mBackground_00000112 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000112_outfile_0112\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000065_outfile_0065\"]'"}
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
      command: {default: "wfbench --name mBackground_00000113 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000113_outfile_0113\": 30030030}' --input-files '[\"mProject_00000066_outfile_0066\", \"mBgModel_00000106_outfile_0106\"]'"}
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
      command: {default: "wfbench --name mBackground_00000114 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000114_outfile_0114\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000067_outfile_0067\"]'"}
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
      command: {default: "wfbench --name mBackground_00000115 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000115_outfile_0115\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000068_outfile_0068\"]'"}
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
      command: {default: "wfbench --name mBackground_00000166 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000166_outfile_0166\": 30030030}' --input-files '[\"mProject_00000119_outfile_0119\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000167 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000167_outfile_0167\": 30030030}' --input-files '[\"mProject_00000120_outfile_0120\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000168 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000168_outfile_0168\": 30030030}' --input-files '[\"mProject_00000121_outfile_0121\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000169 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000169_outfile_0169\": 30030030}' --input-files '[\"mProject_00000122_outfile_0122\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000170 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000170_outfile_0170\": 30030030}' --input-files '[\"mProject_00000123_outfile_0123\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000171 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000171_outfile_0171\": 30030030}' --input-files '[\"mProject_00000124_outfile_0124\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000172 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000172_outfile_0172\": 30030030}' --input-files '[\"mProject_00000125_outfile_0125\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000173 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000173_outfile_0173\": 30030030}' --input-files '[\"mProject_00000126_outfile_0126\", \"mBgModel_00000165_outfile_0165\"]'"}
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
      command: {default: "wfbench --name mBackground_00000174 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000174_outfile_0174\": 30030030}' --input-files '[\"mProject_00000127_outfile_0127\", \"mBgModel_00000165_outfile_0165\"]'"}
      step_name:
        valueFrom: "mBackground_00000174"
      output_filenames: {default: ['mBackground_00000174_outfile_0174']}
    out: [out, err, output_files]

  mBackground_00000209:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000187/output_files
          - mBgModel_00000206/output_files
      command: {default: "wfbench --name mBackground_00000209 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000209_outfile_0209\": 30030030}' --input-files '[\"mProject_00000187_outfile_0187\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000209"
      output_filenames: {default: ['mBackground_00000209_outfile_0209']}
    out: [out, err, output_files]

  mBackground_00000201:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000200/output_files
          - mBgModel_00000206/output_files
      command: {default: "wfbench --name mBackground_00000201 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000201_outfile_0201\": 30030030}' --input-files '[\"mProject_00000200_outfile_0200\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000201"
      output_filenames: {default: ['mBackground_00000201_outfile_0201']}
    out: [out, err, output_files]

  mBackground_00000205:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000212/output_files
      command: {default: "wfbench --name mBackground_00000205 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000205_outfile_0205\": 30030030}' --input-files '[\"mProject_00000212_outfile_0212\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000205"
      output_filenames: {default: ['mBackground_00000205_outfile_0205']}
    out: [out, err, output_files]

  mBackground_00000190:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000213/output_files
      command: {default: "wfbench --name mBackground_00000190 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000190_outfile_0190\": 30030030}' --input-files '[\"mProject_00000213_outfile_0213\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000190"
      output_filenames: {default: ['mBackground_00000190_outfile_0190']}
    out: [out, err, output_files]

  mBackground_00000184:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000223/output_files
      command: {default: "wfbench --name mBackground_00000184 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000184_outfile_0184\": 30030030}' --input-files '[\"mProject_00000223_outfile_0223\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000184"
      output_filenames: {default: ['mBackground_00000184_outfile_0184']}
    out: [out, err, output_files]

  mBackground_00000234:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000224/output_files
      command: {default: "wfbench --name mBackground_00000234 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000234_outfile_0234\": 30030030}' --input-files '[\"mProject_00000224_outfile_0224\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000234"
      output_filenames: {default: ['mBackground_00000234_outfile_0234']}
    out: [out, err, output_files]

  mBackground_00000229:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000225/output_files
      command: {default: "wfbench --name mBackground_00000229 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000229_outfile_0229\": 30030030}' --input-files '[\"mProject_00000225_outfile_0225\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000229"
      output_filenames: {default: ['mBackground_00000229_outfile_0229']}
    out: [out, err, output_files]

  mBackground_00000180:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000226/output_files
      command: {default: "wfbench --name mBackground_00000180 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000180_outfile_0180\": 30030030}' --input-files '[\"mProject_00000226_outfile_0226\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000180"
      output_filenames: {default: ['mBackground_00000180_outfile_0180']}
    out: [out, err, output_files]

  mBackground_00000221:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000206/output_files
          - mProject_00000231/output_files
      command: {default: "wfbench --name mBackground_00000221 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000221_outfile_0221\": 30030030}' --input-files '[\"mProject_00000231_outfile_0231\", \"mBgModel_00000206_outfile_0206\"]'"}
      step_name:
        valueFrom: "mBackground_00000221"
      output_filenames: {default: ['mBackground_00000221_outfile_0221']}
    out: [out, err, output_files]

  mBackground_00000241:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000106/output_files
          - mProject_00000240/output_files
      command: {default: "wfbench --name mBackground_00000241 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000241_outfile_0241\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000240_outfile_0240\"]'"}
      step_name:
        valueFrom: "mBackground_00000241"
      output_filenames: {default: ['mBackground_00000241_outfile_0241']}
    out: [out, err, output_files]

  mBackground_00000253:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000255/output_files
      command: {default: "wfbench --name mBackground_00000253 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000253_outfile_0253\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000255_outfile_0255\"]'"}
      step_name:
        valueFrom: "mBackground_00000253"
      output_filenames: {default: ['mBackground_00000253_outfile_0253']}
    out: [out, err, output_files]

  mBackground_00000257:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000264/output_files
      command: {default: "wfbench --name mBackground_00000257 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000257_outfile_0257\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000264_outfile_0264\"]'"}
      step_name:
        valueFrom: "mBackground_00000257"
      output_filenames: {default: ['mBackground_00000257_outfile_0257']}
    out: [out, err, output_files]

  mBackground_00000268:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000106/output_files
          - mProject_00000267/output_files
      command: {default: "wfbench --name mBackground_00000268 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000268_outfile_0268\": 30030030}' --input-files '[\"mBgModel_00000106_outfile_0106\", \"mProject_00000267_outfile_0267\"]'"}
      step_name:
        valueFrom: "mBackground_00000268"
      output_filenames: {default: ['mBackground_00000268_outfile_0268']}
    out: [out, err, output_files]

  mBackground_00000275:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000047/output_files
          - mProject_00000282/output_files
      command: {default: "wfbench --name mBackground_00000275 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000275_outfile_0275\": 30030030}' --input-files '[\"mBgModel_00000047_outfile_0047\", \"mProject_00000282_outfile_0282\"]'"}
      step_name:
        valueFrom: "mBackground_00000275"
      output_filenames: {default: ['mBackground_00000275_outfile_0275']}
    out: [out, err, output_files]

  mBackground_00000284:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000165/output_files
          - mProject_00000291/output_files
      command: {default: "wfbench --name mBackground_00000284 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000284_outfile_0284\": 30030030}' --input-files '[\"mProject_00000291_outfile_0291\", \"mBgModel_00000165_outfile_0165\"]'"}
      step_name:
        valueFrom: "mBackground_00000284"
      output_filenames: {default: ['mBackground_00000284_outfile_0284']}
    out: [out, err, output_files]

  mViewer_00000059:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000058/output_files
      command: {default: "wfbench --name mViewer_00000059 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000059_outfile_0059\": 30030030}' --input-files '[\"mAdd_00000058_outfile_0058\"]'"}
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
          - mAdd_00000237/output_files
      command: {default: "wfbench --name mViewer_00000178 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000178_outfile_0178\": 30030030}' --input-files '[\"mAdd_00000176_outfile_0176\", \"mAdd_00000058_outfile_0058\", \"mAdd_00000237_outfile_0237\", \"mAdd_00000117_outfile_0117\"]'"}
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
      command: {default: "wfbench --name mViewer_00000118 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000118_outfile_0118\": 30030030}' --input-files '[\"mAdd_00000117_outfile_0117\"]'"}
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
      command: {default: "wfbench --name mViewer_00000177 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000177_outfile_0177\": 30030030}' --input-files '[\"mAdd_00000176_outfile_0176\"]'"}
      step_name:
        valueFrom: "mViewer_00000177"
      output_filenames: {default: ['mViewer_00000177_outfile_0177']}
    out: [out, err, output_files]

  mViewer_00000194:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000237/output_files
      command: {default: "wfbench --name mViewer_00000194 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000194_outfile_0194\": 30030030}' --input-files '[\"mAdd_00000237_outfile_0237\"]'"}
      step_name:
        valueFrom: "mViewer_00000194"
      output_filenames: {default: ['mViewer_00000194_outfile_0194']}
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
          - mProject_00000187/output_files
          - mProject_00000200/output_files
          - mProject_00000212/output_files
          - mProject_00000213/output_files
          - mProject_00000223/output_files
          - mProject_00000224/output_files
          - mProject_00000225/output_files
          - mProject_00000226/output_files
          - mProject_00000231/output_files
          - mProject_00000240/output_files
          - mProject_00000255/output_files
          - mProject_00000264/output_files
          - mProject_00000267/output_files
          - mProject_00000282/output_files
          - mProject_00000291/output_files
          - mDiffFit_00000010/output_files
          - mDiffFit_00000011/output_files
          - mDiffFit_00000012/output_files
          - mDiffFit_00000013/output_files
          - mDiffFit_00000014/output_files
          - mDiffFit_00000015/output_files
          - mDiffFit_00000016/output_files
          - mDiffFit_00000017/output_files
          - mDiffFit_00000248/output_files
          - mDiffFit_00000260/output_files
          - mDiffFit_00000278/output_files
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
          - mDiffFit_00000252/output_files
          - mDiffFit_00000031/output_files
          - mDiffFit_00000032/output_files
          - mDiffFit_00000033/output_files
          - mDiffFit_00000034/output_files
          - mDiffFit_00000035/output_files
          - mDiffFit_00000250/output_files
          - mDiffFit_00000259/output_files
          - mDiffFit_00000277/output_files
          - mDiffFit_00000036/output_files
          - mDiffFit_00000037/output_files
          - mDiffFit_00000038/output_files
          - mDiffFit_00000039/output_files
          - mDiffFit_00000247/output_files
          - mDiffFit_00000262/output_files
          - mDiffFit_00000280/output_files
          - mDiffFit_00000040/output_files
          - mDiffFit_00000041/output_files
          - mDiffFit_00000042/output_files
          - mDiffFit_00000254/output_files
          - mDiffFit_00000263/output_files
          - mDiffFit_00000281/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000256/output_files
          - mDiffFit_00000274/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000249/output_files
          - mDiffFit_00000261/output_files
          - mDiffFit_00000279/output_files
          - mDiffFit_00000251/output_files
          - mDiffFit_00000258/output_files
          - mDiffFit_00000276/output_files
          - mDiffFit_00000069/output_files
          - mDiffFit_00000070/output_files
          - mDiffFit_00000071/output_files
          - mDiffFit_00000072/output_files
          - mDiffFit_00000073/output_files
          - mDiffFit_00000074/output_files
          - mDiffFit_00000075/output_files
          - mDiffFit_00000076/output_files
          - mDiffFit_00000245/output_files
          - mDiffFit_00000271/output_files
          - mDiffFit_00000077/output_files
          - mDiffFit_00000078/output_files
          - mDiffFit_00000079/output_files
          - mDiffFit_00000080/output_files
          - mDiffFit_00000081/output_files
          - mDiffFit_00000082/output_files
          - mDiffFit_00000083/output_files
          - mDiffFit_00000242/output_files
          - mDiffFit_00000269/output_files
          - mDiffFit_00000084/output_files
          - mDiffFit_00000085/output_files
          - mDiffFit_00000086/output_files
          - mDiffFit_00000087/output_files
          - mDiffFit_00000088/output_files
          - mDiffFit_00000089/output_files
          - mDiffFit_00000238/output_files
          - mDiffFit_00000265/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000091/output_files
          - mDiffFit_00000092/output_files
          - mDiffFit_00000093/output_files
          - mDiffFit_00000094/output_files
          - mDiffFit_00000273/output_files
          - mDiffFit_00000095/output_files
          - mDiffFit_00000096/output_files
          - mDiffFit_00000097/output_files
          - mDiffFit_00000098/output_files
          - mDiffFit_00000244/output_files
          - mDiffFit_00000270/output_files
          - mDiffFit_00000099/output_files
          - mDiffFit_00000100/output_files
          - mDiffFit_00000101/output_files
          - mDiffFit_00000239/output_files
          - mDiffFit_00000266/output_files
          - mDiffFit_00000102/output_files
          - mDiffFit_00000103/output_files
          - mDiffFit_00000243/output_files
          - mDiffFit_00000104/output_files
          - mDiffFit_00000246/output_files
          - mDiffFit_00000272/output_files
          - mDiffFit_00000128/output_files
          - mDiffFit_00000129/output_files
          - mDiffFit_00000130/output_files
          - mDiffFit_00000131/output_files
          - mDiffFit_00000132/output_files
          - mDiffFit_00000133/output_files
          - mDiffFit_00000134/output_files
          - mDiffFit_00000135/output_files
          - mDiffFit_00000290/output_files
          - mDiffFit_00000136/output_files
          - mDiffFit_00000137/output_files
          - mDiffFit_00000138/output_files
          - mDiffFit_00000139/output_files
          - mDiffFit_00000140/output_files
          - mDiffFit_00000141/output_files
          - mDiffFit_00000142/output_files
          - mDiffFit_00000288/output_files
          - mDiffFit_00000143/output_files
          - mDiffFit_00000144/output_files
          - mDiffFit_00000145/output_files
          - mDiffFit_00000146/output_files
          - mDiffFit_00000147/output_files
          - mDiffFit_00000148/output_files
          - mDiffFit_00000286/output_files
          - mDiffFit_00000149/output_files
          - mDiffFit_00000150/output_files
          - mDiffFit_00000151/output_files
          - mDiffFit_00000152/output_files
          - mDiffFit_00000153/output_files
          - mDiffFit_00000154/output_files
          - mDiffFit_00000155/output_files
          - mDiffFit_00000156/output_files
          - mDiffFit_00000157/output_files
          - mDiffFit_00000287/output_files
          - mDiffFit_00000158/output_files
          - mDiffFit_00000159/output_files
          - mDiffFit_00000160/output_files
          - mDiffFit_00000289/output_files
          - mDiffFit_00000161/output_files
          - mDiffFit_00000162/output_files
          - mDiffFit_00000283/output_files
          - mDiffFit_00000163/output_files
          - mDiffFit_00000285/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000211/output_files
          - mDiffFit_00000203/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000208/output_files
          - mDiffFit_00000235/output_files
          - mDiffFit_00000207/output_files
          - mDiffFit_00000236/output_files
          - mDiffFit_00000179/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000197/output_files
          - mDiffFit_00000220/output_files
          - mDiffFit_00000202/output_files
          - mDiffFit_00000219/output_files
          - mDiffFit_00000210/output_files
          - mDiffFit_00000186/output_files
          - mDiffFit_00000193/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000198/output_files
          - mDiffFit_00000216/output_files
          - mDiffFit_00000233/output_files
          - mDiffFit_00000188/output_files
          - mDiffFit_00000196/output_files
          - mDiffFit_00000217/output_files
          - mDiffFit_00000222/output_files
          - mDiffFit_00000232/output_files
          - mDiffFit_00000181/output_files
          - mDiffFit_00000183/output_files
          - mDiffFit_00000191/output_files
          - mDiffFit_00000218/output_files
          - mDiffFit_00000192/output_files
          - mDiffFit_00000215/output_files
          - mDiffFit_00000228/output_files
          - mDiffFit_00000227/output_files
          - mDiffFit_00000230/output_files
          - mDiffFit_00000199/output_files
          - mConcatFit_00000046/output_files
          - mImgtbl_00000057/output_files
          - mConcatFit_00000105/output_files
          - mImgtbl_00000116/output_files
          - mConcatFit_00000164/output_files
          - mImgtbl_00000175/output_files
          - mConcatFit_00000214/output_files
          - mImgtbl_00000204/output_files
          - mAdd_00000058/output_files
          - mAdd_00000117/output_files
          - mAdd_00000176/output_files
          - mAdd_00000237/output_files
          - mBgModel_00000047/output_files
          - mBgModel_00000106/output_files
          - mBgModel_00000165/output_files
          - mBgModel_00000206/output_files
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
          - mBackground_00000209/output_files
          - mBackground_00000201/output_files
          - mBackground_00000205/output_files
          - mBackground_00000190/output_files
          - mBackground_00000184/output_files
          - mBackground_00000234/output_files
          - mBackground_00000229/output_files
          - mBackground_00000180/output_files
          - mBackground_00000221/output_files
          - mBackground_00000241/output_files
          - mBackground_00000253/output_files
          - mBackground_00000257/output_files
          - mBackground_00000268/output_files
          - mBackground_00000275/output_files
          - mBackground_00000284/output_files
          - mViewer_00000059/output_files
          - mViewer_00000178/output_files
          - mViewer_00000118/output_files
          - mViewer_00000177/output_files
          - mViewer_00000194/output_files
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
          - mProject_00000187/out
          - mProject_00000187/err
          - mProject_00000200/out
          - mProject_00000200/err
          - mProject_00000212/out
          - mProject_00000212/err
          - mProject_00000213/out
          - mProject_00000213/err
          - mProject_00000223/out
          - mProject_00000223/err
          - mProject_00000224/out
          - mProject_00000224/err
          - mProject_00000225/out
          - mProject_00000225/err
          - mProject_00000226/out
          - mProject_00000226/err
          - mProject_00000231/out
          - mProject_00000231/err
          - mProject_00000240/out
          - mProject_00000240/err
          - mProject_00000255/out
          - mProject_00000255/err
          - mProject_00000264/out
          - mProject_00000264/err
          - mProject_00000267/out
          - mProject_00000267/err
          - mProject_00000282/out
          - mProject_00000282/err
          - mProject_00000291/out
          - mProject_00000291/err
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
          - mDiffFit_00000248/out
          - mDiffFit_00000248/err
          - mDiffFit_00000260/out
          - mDiffFit_00000260/err
          - mDiffFit_00000278/out
          - mDiffFit_00000278/err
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
          - mDiffFit_00000252/out
          - mDiffFit_00000252/err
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
          - mDiffFit_00000250/out
          - mDiffFit_00000250/err
          - mDiffFit_00000259/out
          - mDiffFit_00000259/err
          - mDiffFit_00000277/out
          - mDiffFit_00000277/err
          - mDiffFit_00000036/out
          - mDiffFit_00000036/err
          - mDiffFit_00000037/out
          - mDiffFit_00000037/err
          - mDiffFit_00000038/out
          - mDiffFit_00000038/err
          - mDiffFit_00000039/out
          - mDiffFit_00000039/err
          - mDiffFit_00000247/out
          - mDiffFit_00000247/err
          - mDiffFit_00000262/out
          - mDiffFit_00000262/err
          - mDiffFit_00000280/out
          - mDiffFit_00000280/err
          - mDiffFit_00000040/out
          - mDiffFit_00000040/err
          - mDiffFit_00000041/out
          - mDiffFit_00000041/err
          - mDiffFit_00000042/out
          - mDiffFit_00000042/err
          - mDiffFit_00000254/out
          - mDiffFit_00000254/err
          - mDiffFit_00000263/out
          - mDiffFit_00000263/err
          - mDiffFit_00000281/out
          - mDiffFit_00000281/err
          - mDiffFit_00000043/out
          - mDiffFit_00000043/err
          - mDiffFit_00000044/out
          - mDiffFit_00000044/err
          - mDiffFit_00000256/out
          - mDiffFit_00000256/err
          - mDiffFit_00000274/out
          - mDiffFit_00000274/err
          - mDiffFit_00000045/out
          - mDiffFit_00000045/err
          - mDiffFit_00000249/out
          - mDiffFit_00000249/err
          - mDiffFit_00000261/out
          - mDiffFit_00000261/err
          - mDiffFit_00000279/out
          - mDiffFit_00000279/err
          - mDiffFit_00000251/out
          - mDiffFit_00000251/err
          - mDiffFit_00000258/out
          - mDiffFit_00000258/err
          - mDiffFit_00000276/out
          - mDiffFit_00000276/err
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
          - mDiffFit_00000245/out
          - mDiffFit_00000245/err
          - mDiffFit_00000271/out
          - mDiffFit_00000271/err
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
          - mDiffFit_00000242/out
          - mDiffFit_00000242/err
          - mDiffFit_00000269/out
          - mDiffFit_00000269/err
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
          - mDiffFit_00000238/out
          - mDiffFit_00000238/err
          - mDiffFit_00000265/out
          - mDiffFit_00000265/err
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
          - mDiffFit_00000273/out
          - mDiffFit_00000273/err
          - mDiffFit_00000095/out
          - mDiffFit_00000095/err
          - mDiffFit_00000096/out
          - mDiffFit_00000096/err
          - mDiffFit_00000097/out
          - mDiffFit_00000097/err
          - mDiffFit_00000098/out
          - mDiffFit_00000098/err
          - mDiffFit_00000244/out
          - mDiffFit_00000244/err
          - mDiffFit_00000270/out
          - mDiffFit_00000270/err
          - mDiffFit_00000099/out
          - mDiffFit_00000099/err
          - mDiffFit_00000100/out
          - mDiffFit_00000100/err
          - mDiffFit_00000101/out
          - mDiffFit_00000101/err
          - mDiffFit_00000239/out
          - mDiffFit_00000239/err
          - mDiffFit_00000266/out
          - mDiffFit_00000266/err
          - mDiffFit_00000102/out
          - mDiffFit_00000102/err
          - mDiffFit_00000103/out
          - mDiffFit_00000103/err
          - mDiffFit_00000243/out
          - mDiffFit_00000243/err
          - mDiffFit_00000104/out
          - mDiffFit_00000104/err
          - mDiffFit_00000246/out
          - mDiffFit_00000246/err
          - mDiffFit_00000272/out
          - mDiffFit_00000272/err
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
          - mDiffFit_00000290/out
          - mDiffFit_00000290/err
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
          - mDiffFit_00000288/out
          - mDiffFit_00000288/err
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
          - mDiffFit_00000286/out
          - mDiffFit_00000286/err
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
          - mDiffFit_00000154/out
          - mDiffFit_00000154/err
          - mDiffFit_00000155/out
          - mDiffFit_00000155/err
          - mDiffFit_00000156/out
          - mDiffFit_00000156/err
          - mDiffFit_00000157/out
          - mDiffFit_00000157/err
          - mDiffFit_00000287/out
          - mDiffFit_00000287/err
          - mDiffFit_00000158/out
          - mDiffFit_00000158/err
          - mDiffFit_00000159/out
          - mDiffFit_00000159/err
          - mDiffFit_00000160/out
          - mDiffFit_00000160/err
          - mDiffFit_00000289/out
          - mDiffFit_00000289/err
          - mDiffFit_00000161/out
          - mDiffFit_00000161/err
          - mDiffFit_00000162/out
          - mDiffFit_00000162/err
          - mDiffFit_00000283/out
          - mDiffFit_00000283/err
          - mDiffFit_00000163/out
          - mDiffFit_00000163/err
          - mDiffFit_00000285/out
          - mDiffFit_00000285/err
          - mDiffFit_00000185/out
          - mDiffFit_00000185/err
          - mDiffFit_00000211/out
          - mDiffFit_00000211/err
          - mDiffFit_00000203/out
          - mDiffFit_00000203/err
          - mDiffFit_00000189/out
          - mDiffFit_00000189/err
          - mDiffFit_00000208/out
          - mDiffFit_00000208/err
          - mDiffFit_00000235/out
          - mDiffFit_00000235/err
          - mDiffFit_00000207/out
          - mDiffFit_00000207/err
          - mDiffFit_00000236/out
          - mDiffFit_00000236/err
          - mDiffFit_00000179/out
          - mDiffFit_00000179/err
          - mDiffFit_00000182/out
          - mDiffFit_00000182/err
          - mDiffFit_00000197/out
          - mDiffFit_00000197/err
          - mDiffFit_00000220/out
          - mDiffFit_00000220/err
          - mDiffFit_00000202/out
          - mDiffFit_00000202/err
          - mDiffFit_00000219/out
          - mDiffFit_00000219/err
          - mDiffFit_00000210/out
          - mDiffFit_00000210/err
          - mDiffFit_00000186/out
          - mDiffFit_00000186/err
          - mDiffFit_00000193/out
          - mDiffFit_00000193/err
          - mDiffFit_00000195/out
          - mDiffFit_00000195/err
          - mDiffFit_00000198/out
          - mDiffFit_00000198/err
          - mDiffFit_00000216/out
          - mDiffFit_00000216/err
          - mDiffFit_00000233/out
          - mDiffFit_00000233/err
          - mDiffFit_00000188/out
          - mDiffFit_00000188/err
          - mDiffFit_00000196/out
          - mDiffFit_00000196/err
          - mDiffFit_00000217/out
          - mDiffFit_00000217/err
          - mDiffFit_00000222/out
          - mDiffFit_00000222/err
          - mDiffFit_00000232/out
          - mDiffFit_00000232/err
          - mDiffFit_00000181/out
          - mDiffFit_00000181/err
          - mDiffFit_00000183/out
          - mDiffFit_00000183/err
          - mDiffFit_00000191/out
          - mDiffFit_00000191/err
          - mDiffFit_00000218/out
          - mDiffFit_00000218/err
          - mDiffFit_00000192/out
          - mDiffFit_00000192/err
          - mDiffFit_00000215/out
          - mDiffFit_00000215/err
          - mDiffFit_00000228/out
          - mDiffFit_00000228/err
          - mDiffFit_00000227/out
          - mDiffFit_00000227/err
          - mDiffFit_00000230/out
          - mDiffFit_00000230/err
          - mDiffFit_00000199/out
          - mDiffFit_00000199/err
          - mConcatFit_00000046/out
          - mConcatFit_00000046/err
          - mImgtbl_00000057/out
          - mImgtbl_00000057/err
          - mConcatFit_00000105/out
          - mConcatFit_00000105/err
          - mImgtbl_00000116/out
          - mImgtbl_00000116/err
          - mConcatFit_00000164/out
          - mConcatFit_00000164/err
          - mImgtbl_00000175/out
          - mImgtbl_00000175/err
          - mConcatFit_00000214/out
          - mConcatFit_00000214/err
          - mImgtbl_00000204/out
          - mImgtbl_00000204/err
          - mAdd_00000058/out
          - mAdd_00000058/err
          - mAdd_00000117/out
          - mAdd_00000117/err
          - mAdd_00000176/out
          - mAdd_00000176/err
          - mAdd_00000237/out
          - mAdd_00000237/err
          - mBgModel_00000047/out
          - mBgModel_00000047/err
          - mBgModel_00000106/out
          - mBgModel_00000106/err
          - mBgModel_00000165/out
          - mBgModel_00000165/err
          - mBgModel_00000206/out
          - mBgModel_00000206/err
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
          - mBackground_00000209/out
          - mBackground_00000209/err
          - mBackground_00000201/out
          - mBackground_00000201/err
          - mBackground_00000205/out
          - mBackground_00000205/err
          - mBackground_00000190/out
          - mBackground_00000190/err
          - mBackground_00000184/out
          - mBackground_00000184/err
          - mBackground_00000234/out
          - mBackground_00000234/err
          - mBackground_00000229/out
          - mBackground_00000229/err
          - mBackground_00000180/out
          - mBackground_00000180/err
          - mBackground_00000221/out
          - mBackground_00000221/err
          - mBackground_00000241/out
          - mBackground_00000241/err
          - mBackground_00000253/out
          - mBackground_00000253/err
          - mBackground_00000257/out
          - mBackground_00000257/err
          - mBackground_00000268/out
          - mBackground_00000268/err
          - mBackground_00000275/out
          - mBackground_00000275/err
          - mBackground_00000284/out
          - mBackground_00000284/err
          - mViewer_00000059/out
          - mViewer_00000059/err
          - mViewer_00000178/out
          - mViewer_00000178/err
          - mViewer_00000118/out
          - mViewer_00000118/err
          - mViewer_00000177/out
          - mViewer_00000177/err
          - mViewer_00000194/out
          - mViewer_00000194/err
    out: [out]
