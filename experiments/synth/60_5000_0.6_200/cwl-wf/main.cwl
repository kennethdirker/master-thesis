cwlVersion: v1.2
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
  mProject_00000035_input:
    type: File[]
  mProject_00000036_input:
    type: File[]
  mProject_00000037_input:
    type: File[]
  mProject_00000038_input:
    type: File[]
  mProject_00000039_input:
    type: File[]
  mProject_00000040_input:
    type: File[]
  mProject_00000041_input:
    type: File[]
  mProject_00000069_input:
    type: File[]
  mProject_00000070_input:
    type: File[]
  mProject_00000071_input:
    type: File[]
  mProject_00000072_input:
    type: File[]
  mProject_00000073_input:
    type: File[]
  mProject_00000074_input:
    type: File[]
  mProject_00000075_input:
    type: File[]
  mProject_00000105_input:
    type: File[]
  mProject_00000110_input:
    type: File[]
  mProject_00000114_input:
    type: File[]
  mProject_00000121_input:
    type: File[]
  mProject_00000130_input:
    type: File[]
  mProject_00000133_input:
    type: File[]
  mProject_00000136_input:
    type: File[]
  mProject_00000139_input:
    type: File[]
  mProject_00000144_input:
    type: File[]
  mProject_00000148_input:
    type: File[]
  mProject_00000155_input:
    type: File[]
  mProject_00000164_input:
    type: File[]
  mProject_00000167_input:
    type: File[]
  mProject_00000170_input:
    type: File[]
  mProject_00000175_input:
    type: File[]
  mProject_00000179_input:
    type: File[]
  mProject_00000180_input:
    type: File[]
  mProject_00000188_input:
    type: File[]
  mProject_00000194_input:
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
      command: {default: "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 21276596}' --input-files '[\"workflow_infile_0001\"]'"}
      step_name:
        valueFrom: "mProject_00000001"
      output_filenames: {default: ['mProject_00000001_outfile_0001']}
    out: [out, err, output_files]

  mProject_00000002:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000002_input
      command: {default: "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 21276596}' --input-files '[\"workflow_infile_0002\"]'"}
      step_name:
        valueFrom: "mProject_00000002"
      output_filenames: {default: ['mProject_00000002_outfile_0002']}
    out: [out, err, output_files]

  mProject_00000003:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000003_input
      command: {default: "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 21276596}' --input-files '[\"workflow_infile_0003\"]'"}
      step_name:
        valueFrom: "mProject_00000003"
      output_filenames: {default: ['mProject_00000003_outfile_0003']}
    out: [out, err, output_files]

  mProject_00000004:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000004_input
      command: {default: "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 21276596}' --input-files '[\"workflow_infile_0004\"]'"}
      step_name:
        valueFrom: "mProject_00000004"
      output_filenames: {default: ['mProject_00000004_outfile_0004']}
    out: [out, err, output_files]

  mProject_00000005:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000005_input
      command: {default: "wfbench --name mProject_00000005 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000005_outfile_0005\": 21276596}' --input-files '[\"workflow_infile_0005\"]'"}
      step_name:
        valueFrom: "mProject_00000005"
      output_filenames: {default: ['mProject_00000005_outfile_0005']}
    out: [out, err, output_files]

  mProject_00000006:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000006_input
      command: {default: "wfbench --name mProject_00000006 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000006_outfile_0006\": 21276596}' --input-files '[\"workflow_infile_0006\"]'"}
      step_name:
        valueFrom: "mProject_00000006"
      output_filenames: {default: ['mProject_00000006_outfile_0006']}
    out: [out, err, output_files]

  mProject_00000007:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000007_input
      command: {default: "wfbench --name mProject_00000007 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000007_outfile_0007\": 21276596}' --input-files '[\"workflow_infile_0007\"]'"}
      step_name:
        valueFrom: "mProject_00000007"
      output_filenames: {default: ['mProject_00000007_outfile_0007']}
    out: [out, err, output_files]

  mProject_00000035:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000035_input
      command: {default: "wfbench --name mProject_00000035 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000035_outfile_0035\": 21276596}' --input-files '[\"workflow_infile_0008\"]'"}
      step_name:
        valueFrom: "mProject_00000035"
      output_filenames: {default: ['mProject_00000035_outfile_0035']}
    out: [out, err, output_files]

  mProject_00000036:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000036_input
      command: {default: "wfbench --name mProject_00000036 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000036_outfile_0036\": 21276596}' --input-files '[\"workflow_infile_0009\"]'"}
      step_name:
        valueFrom: "mProject_00000036"
      output_filenames: {default: ['mProject_00000036_outfile_0036']}
    out: [out, err, output_files]

  mProject_00000037:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000037_input
      command: {default: "wfbench --name mProject_00000037 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000037_outfile_0037\": 21276596}' --input-files '[\"workflow_infile_0010\"]'"}
      step_name:
        valueFrom: "mProject_00000037"
      output_filenames: {default: ['mProject_00000037_outfile_0037']}
    out: [out, err, output_files]

  mProject_00000038:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000038_input
      command: {default: "wfbench --name mProject_00000038 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000038_outfile_0038\": 21276596}' --input-files '[\"workflow_infile_0011\"]'"}
      step_name:
        valueFrom: "mProject_00000038"
      output_filenames: {default: ['mProject_00000038_outfile_0038']}
    out: [out, err, output_files]

  mProject_00000039:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000039_input
      command: {default: "wfbench --name mProject_00000039 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000039_outfile_0039\": 21276596}' --input-files '[\"workflow_infile_0012\"]'"}
      step_name:
        valueFrom: "mProject_00000039"
      output_filenames: {default: ['mProject_00000039_outfile_0039']}
    out: [out, err, output_files]

  mProject_00000040:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000040_input
      command: {default: "wfbench --name mProject_00000040 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000040_outfile_0040\": 21276596}' --input-files '[\"workflow_infile_0013\"]'"}
      step_name:
        valueFrom: "mProject_00000040"
      output_filenames: {default: ['mProject_00000040_outfile_0040']}
    out: [out, err, output_files]

  mProject_00000041:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000041_input
      command: {default: "wfbench --name mProject_00000041 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000041_outfile_0041\": 21276596}' --input-files '[\"workflow_infile_0014\"]'"}
      step_name:
        valueFrom: "mProject_00000041"
      output_filenames: {default: ['mProject_00000041_outfile_0041']}
    out: [out, err, output_files]

  mProject_00000069:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000069_input
      command: {default: "wfbench --name mProject_00000069 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000069_outfile_0069\": 21276596}' --input-files '[\"workflow_infile_0015\"]'"}
      step_name:
        valueFrom: "mProject_00000069"
      output_filenames: {default: ['mProject_00000069_outfile_0069']}
    out: [out, err, output_files]

  mProject_00000070:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000070_input
      command: {default: "wfbench --name mProject_00000070 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000070_outfile_0070\": 21276596}' --input-files '[\"workflow_infile_0016\"]'"}
      step_name:
        valueFrom: "mProject_00000070"
      output_filenames: {default: ['mProject_00000070_outfile_0070']}
    out: [out, err, output_files]

  mProject_00000071:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000071_input
      command: {default: "wfbench --name mProject_00000071 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000071_outfile_0071\": 21276596}' --input-files '[\"workflow_infile_0017\"]'"}
      step_name:
        valueFrom: "mProject_00000071"
      output_filenames: {default: ['mProject_00000071_outfile_0071']}
    out: [out, err, output_files]

  mProject_00000072:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000072_input
      command: {default: "wfbench --name mProject_00000072 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000072_outfile_0072\": 21276596}' --input-files '[\"workflow_infile_0018\"]'"}
      step_name:
        valueFrom: "mProject_00000072"
      output_filenames: {default: ['mProject_00000072_outfile_0072']}
    out: [out, err, output_files]

  mProject_00000073:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000073_input
      command: {default: "wfbench --name mProject_00000073 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000073_outfile_0073\": 21276596}' --input-files '[\"workflow_infile_0019\"]'"}
      step_name:
        valueFrom: "mProject_00000073"
      output_filenames: {default: ['mProject_00000073_outfile_0073']}
    out: [out, err, output_files]

  mProject_00000074:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000074_input
      command: {default: "wfbench --name mProject_00000074 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000074_outfile_0074\": 21276596}' --input-files '[\"workflow_infile_0020\"]'"}
      step_name:
        valueFrom: "mProject_00000074"
      output_filenames: {default: ['mProject_00000074_outfile_0074']}
    out: [out, err, output_files]

  mProject_00000075:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000075_input
      command: {default: "wfbench --name mProject_00000075 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000075_outfile_0075\": 21276596}' --input-files '[\"workflow_infile_0021\"]'"}
      step_name:
        valueFrom: "mProject_00000075"
      output_filenames: {default: ['mProject_00000075_outfile_0075']}
    out: [out, err, output_files]

  mProject_00000105:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000105_input
      command: {default: "wfbench --name mProject_00000105 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000105_outfile_0105\": 21276596}' --input-files '[\"workflow_infile_0022\"]'"}
      step_name:
        valueFrom: "mProject_00000105"
      output_filenames: {default: ['mProject_00000105_outfile_0105']}
    out: [out, err, output_files]

  mProject_00000110:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000110_input
      command: {default: "wfbench --name mProject_00000110 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000110_outfile_0110\": 21276596}' --input-files '[\"workflow_infile_0023\"]'"}
      step_name:
        valueFrom: "mProject_00000110"
      output_filenames: {default: ['mProject_00000110_outfile_0110']}
    out: [out, err, output_files]

  mProject_00000114:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000114_input
      command: {default: "wfbench --name mProject_00000114 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000114_outfile_0114\": 21276596}' --input-files '[\"workflow_infile_0024\"]'"}
      step_name:
        valueFrom: "mProject_00000114"
      output_filenames: {default: ['mProject_00000114_outfile_0114']}
    out: [out, err, output_files]

  mProject_00000121:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000121_input
      command: {default: "wfbench --name mProject_00000121 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000121_outfile_0121\": 21276596}' --input-files '[\"workflow_infile_0025\"]'"}
      step_name:
        valueFrom: "mProject_00000121"
      output_filenames: {default: ['mProject_00000121_outfile_0121']}
    out: [out, err, output_files]

  mProject_00000130:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000130_input
      command: {default: "wfbench --name mProject_00000130 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000130_outfile_0130\": 21276596}' --input-files '[\"workflow_infile_0026\"]'"}
      step_name:
        valueFrom: "mProject_00000130"
      output_filenames: {default: ['mProject_00000130_outfile_0130']}
    out: [out, err, output_files]

  mProject_00000133:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000133_input
      command: {default: "wfbench --name mProject_00000133 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000133_outfile_0133\": 21276596}' --input-files '[\"workflow_infile_0027\"]'"}
      step_name:
        valueFrom: "mProject_00000133"
      output_filenames: {default: ['mProject_00000133_outfile_0133']}
    out: [out, err, output_files]

  mProject_00000136:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000136_input
      command: {default: "wfbench --name mProject_00000136 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000136_outfile_0136\": 21276596}' --input-files '[\"workflow_infile_0028\"]'"}
      step_name:
        valueFrom: "mProject_00000136"
      output_filenames: {default: ['mProject_00000136_outfile_0136']}
    out: [out, err, output_files]

  mProject_00000139:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000139_input
      command: {default: "wfbench --name mProject_00000139 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000139_outfile_0139\": 21276596}' --input-files '[\"workflow_infile_0029\"]'"}
      step_name:
        valueFrom: "mProject_00000139"
      output_filenames: {default: ['mProject_00000139_outfile_0139']}
    out: [out, err, output_files]

  mProject_00000144:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000144_input
      command: {default: "wfbench --name mProject_00000144 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000144_outfile_0144\": 21276596}' --input-files '[\"workflow_infile_0030\"]'"}
      step_name:
        valueFrom: "mProject_00000144"
      output_filenames: {default: ['mProject_00000144_outfile_0144']}
    out: [out, err, output_files]

  mProject_00000148:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000148_input
      command: {default: "wfbench --name mProject_00000148 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000148_outfile_0148\": 21276596}' --input-files '[\"workflow_infile_0031\"]'"}
      step_name:
        valueFrom: "mProject_00000148"
      output_filenames: {default: ['mProject_00000148_outfile_0148']}
    out: [out, err, output_files]

  mProject_00000155:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000155_input
      command: {default: "wfbench --name mProject_00000155 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000155_outfile_0155\": 21276596}' --input-files '[\"workflow_infile_0032\"]'"}
      step_name:
        valueFrom: "mProject_00000155"
      output_filenames: {default: ['mProject_00000155_outfile_0155']}
    out: [out, err, output_files]

  mProject_00000164:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000164_input
      command: {default: "wfbench --name mProject_00000164 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000164_outfile_0164\": 21276596}' --input-files '[\"workflow_infile_0033\"]'"}
      step_name:
        valueFrom: "mProject_00000164"
      output_filenames: {default: ['mProject_00000164_outfile_0164']}
    out: [out, err, output_files]

  mProject_00000167:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000167_input
      command: {default: "wfbench --name mProject_00000167 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000167_outfile_0167\": 21276596}' --input-files '[\"workflow_infile_0034\"]'"}
      step_name:
        valueFrom: "mProject_00000167"
      output_filenames: {default: ['mProject_00000167_outfile_0167']}
    out: [out, err, output_files]

  mProject_00000170:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000170_input
      command: {default: "wfbench --name mProject_00000170 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000170_outfile_0170\": 21276596}' --input-files '[\"workflow_infile_0035\"]'"}
      step_name:
        valueFrom: "mProject_00000170"
      output_filenames: {default: ['mProject_00000170_outfile_0170']}
    out: [out, err, output_files]

  mProject_00000175:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000175_input
      command: {default: "wfbench --name mProject_00000175 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000175_outfile_0175\": 21276596}' --input-files '[\"workflow_infile_0036\"]'"}
      step_name:
        valueFrom: "mProject_00000175"
      output_filenames: {default: ['mProject_00000175_outfile_0175']}
    out: [out, err, output_files]

  mProject_00000179:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000179_input
      command: {default: "wfbench --name mProject_00000179 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000179_outfile_0179\": 21276596}' --input-files '[\"workflow_infile_0037\"]'"}
      step_name:
        valueFrom: "mProject_00000179"
      output_filenames: {default: ['mProject_00000179_outfile_0179']}
    out: [out, err, output_files]

  mProject_00000180:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000180_input
      command: {default: "wfbench --name mProject_00000180 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000180_outfile_0180\": 21276596}' --input-files '[\"workflow_infile_0038\"]'"}
      step_name:
        valueFrom: "mProject_00000180"
      output_filenames: {default: ['mProject_00000180_outfile_0180']}
    out: [out, err, output_files]

  mProject_00000188:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000188_input
      command: {default: "wfbench --name mProject_00000188 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000188_outfile_0188\": 21276596}' --input-files '[\"workflow_infile_0039\"]'"}
      step_name:
        valueFrom: "mProject_00000188"
      output_filenames: {default: ['mProject_00000188_outfile_0188']}
    out: [out, err, output_files]

  mProject_00000194:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000194_input
      command: {default: "wfbench --name mProject_00000194 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000194_outfile_0194\": 21276596}' --input-files '[\"workflow_infile_0040\"]'"}
      step_name:
        valueFrom: "mProject_00000194"
      output_filenames: {default: ['mProject_00000194_outfile_0194']}
    out: [out, err, output_files]

  mDiffFit_00000008:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000002/output_files
      command: {default: "wfbench --name mDiffFit_00000008 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000008_outfile_0008\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000008"
      output_filenames: {default: ['mDiffFit_00000008_outfile_0008']}
    out: [out, err, output_files]

  mDiffFit_00000009:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000009 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000009_outfile_0009\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000009"
      output_filenames: {default: ['mDiffFit_00000009_outfile_0009']}
    out: [out, err, output_files]

  mDiffFit_00000010:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000001_outfile_0001\"]'"}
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
          - mProject_00000007/output_files
          - mProject_00000188/output_files
      command: {default: "wfbench --name mDiffFit_00000011 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000011_outfile_0011\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000001_outfile_0001\", \"mProject_00000007_outfile_0007\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000012 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000012_outfile_0012\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000002_outfile_0002\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000013 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000013_outfile_0013\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000004_outfile_0004\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000014 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000014_outfile_0014\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000002_outfile_0002\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000015 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000015_outfile_0015\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000002_outfile_0002\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000016 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000016_outfile_0016\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000016"
      output_filenames: {default: ['mDiffFit_00000016_outfile_0016']}
    out: [out, err, output_files]

  mDiffFit_00000190:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000188/output_files
      command: {default: "wfbench --name mDiffFit_00000190 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000190_outfile_0190\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000190"
      output_filenames: {default: ['mDiffFit_00000190_outfile_0190']}
    out: [out, err, output_files]

  mDiffFit_00000017:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000017 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000017_outfile_0017\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000017"
      output_filenames: {default: ['mDiffFit_00000017_outfile_0017']}
    out: [out, err, output_files]

  mDiffFit_00000018:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000018 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000018_outfile_0018\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000003_outfile_0003\"]'"}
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
          - mProject_00000003/output_files
          - mProject_00000006/output_files
      command: {default: "wfbench --name mDiffFit_00000019 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000019_outfile_0019\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000003_outfile_0003\"]'"}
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
          - mProject_00000003/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000020 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000020_outfile_0020\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000020"
      output_filenames: {default: ['mDiffFit_00000020_outfile_0020']}
    out: [out, err, output_files]

  mDiffFit_00000189:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000188/output_files
      command: {default: "wfbench --name mDiffFit_00000189 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000189_outfile_0189\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000189"
      output_filenames: {default: ['mDiffFit_00000189_outfile_0189']}
    out: [out, err, output_files]

  mDiffFit_00000021:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mProject_00000005/output_files
      command: {default: "wfbench --name mDiffFit_00000021 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000021_outfile_0021\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mProject_00000004_outfile_0004\"]'"}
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
          - mProject_00000006/output_files
          - mProject_00000007/output_files
      command: {default: "wfbench --name mDiffFit_00000022 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000022_outfile_0022\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000022"
      output_filenames: {default: ['mDiffFit_00000022_outfile_0022']}
    out: [out, err, output_files]

  mDiffFit_00000187:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mProject_00000188/output_files
      command: {default: "wfbench --name mDiffFit_00000187 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000187_outfile_0187\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mProject_00000188_outfile_0188\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000187"
      output_filenames: {default: ['mDiffFit_00000187_outfile_0187']}
    out: [out, err, output_files]

  mDiffFit_00000042:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000035/output_files
          - mProject_00000037/output_files
      command: {default: "wfbench --name mDiffFit_00000042 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000042_outfile_0042\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000037_outfile_0037\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000042"
      output_filenames: {default: ['mDiffFit_00000042_outfile_0042']}
    out: [out, err, output_files]

  mDiffFit_00000043:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000035/output_files
          - mProject_00000039/output_files
      command: {default: "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000039_outfile_0039\"]'"}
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
          - mProject_00000035/output_files
          - mProject_00000040/output_files
      command: {default: "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000044"
      output_filenames: {default: ['mDiffFit_00000044_outfile_0044']}
    out: [out, err, output_files]

  mDiffFit_00000045:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000035/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mProject_00000041_outfile_0041\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000045"
      output_filenames: {default: ['mDiffFit_00000045_outfile_0045']}
    out: [out, err, output_files]

  mDiffFit_00000046:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000036/output_files
          - mProject_00000037/output_files
      command: {default: "wfbench --name mDiffFit_00000046 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000046_outfile_0046\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000036_outfile_0036\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000046"
      output_filenames: {default: ['mDiffFit_00000046_outfile_0046']}
    out: [out, err, output_files]

  mDiffFit_00000047:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000036/output_files
          - mProject_00000038/output_files
      command: {default: "wfbench --name mDiffFit_00000047 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000047_outfile_0047\": 21276596}' --input-files '[\"mProject_00000038_outfile_0038\", \"mProject_00000036_outfile_0036\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000047"
      output_filenames: {default: ['mDiffFit_00000047_outfile_0047']}
    out: [out, err, output_files]

  mDiffFit_00000048:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000036/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000048 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000048_outfile_0048\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000036_outfile_0036\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000048"
      output_filenames: {default: ['mDiffFit_00000048_outfile_0048']}
    out: [out, err, output_files]

  mDiffFit_00000049:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000037/output_files
          - mProject_00000038/output_files
      command: {default: "wfbench --name mDiffFit_00000049 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000049_outfile_0049\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000038_outfile_0038\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000049"
      output_filenames: {default: ['mDiffFit_00000049_outfile_0049']}
    out: [out, err, output_files]

  mDiffFit_00000050:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000037/output_files
          - mProject_00000039/output_files
      command: {default: "wfbench --name mDiffFit_00000050 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000050_outfile_0050\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000039_outfile_0039\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000050"
      output_filenames: {default: ['mDiffFit_00000050_outfile_0050']}
    out: [out, err, output_files]

  mDiffFit_00000051:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000037/output_files
          - mProject_00000040/output_files
      command: {default: "wfbench --name mDiffFit_00000051 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000051_outfile_0051\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000051"
      output_filenames: {default: ['mDiffFit_00000051_outfile_0051']}
    out: [out, err, output_files]

  mDiffFit_00000052:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000037/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000052 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000052_outfile_0052\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mProject_00000041_outfile_0041\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000052"
      output_filenames: {default: ['mDiffFit_00000052_outfile_0052']}
    out: [out, err, output_files]

  mDiffFit_00000053:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000038/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000053 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000053_outfile_0053\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000038_outfile_0038\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000053"
      output_filenames: {default: ['mDiffFit_00000053_outfile_0053']}
    out: [out, err, output_files]

  mDiffFit_00000054:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000039/output_files
          - mProject_00000040/output_files
      command: {default: "wfbench --name mDiffFit_00000054 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000054_outfile_0054\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000054"
      output_filenames: {default: ['mDiffFit_00000054_outfile_0054']}
    out: [out, err, output_files]

  mDiffFit_00000055:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000039/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000055 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000055_outfile_0055\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000041_outfile_0041\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000055"
      output_filenames: {default: ['mDiffFit_00000055_outfile_0055']}
    out: [out, err, output_files]

  mDiffFit_00000056:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000040/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000056 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000056_outfile_0056\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000056"
      output_filenames: {default: ['mDiffFit_00000056_outfile_0056']}
    out: [out, err, output_files]

  mDiffFit_00000076:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000069/output_files
          - mProject_00000070/output_files
          - mProject_00000194/output_files
      command: {default: "wfbench --name mDiffFit_00000076 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000076_outfile_0076\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mProject_00000194_outfile_0194\", \"mProject_00000069_outfile_0069\"]'"}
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
          - mProject_00000069/output_files
          - mProject_00000073/output_files
      command: {default: "wfbench --name mDiffFit_00000077 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000077_outfile_0077\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000069_outfile_0069\"]'"}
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
          - mProject_00000069/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000078 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000078_outfile_0078\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000069_outfile_0069\"]'"}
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
          - mProject_00000070/output_files
          - mProject_00000073/output_files
      command: {default: "wfbench --name mDiffFit_00000079 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000079_outfile_0079\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mProject_00000073_outfile_0073\"]'"}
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
          - mProject_00000070/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000080 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000080_outfile_0080\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000070_outfile_0070\"]'"}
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
          - mProject_00000071/output_files
          - mProject_00000072/output_files
      command: {default: "wfbench --name mDiffFit_00000081 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000081_outfile_0081\": 21276596}' --input-files '[\"mProject_00000072_outfile_0072\", \"mProject_00000071_outfile_0071\"]'"}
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
          - mProject_00000071/output_files
          - mProject_00000073/output_files
      command: {default: "wfbench --name mDiffFit_00000082 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000082_outfile_0082\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000071_outfile_0071\"]'"}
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
          - mProject_00000071/output_files
          - mProject_00000074/output_files
      command: {default: "wfbench --name mDiffFit_00000083 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000083_outfile_0083\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000071_outfile_0071\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000083"
      output_filenames: {default: ['mDiffFit_00000083_outfile_0083']}
    out: [out, err, output_files]

  mDiffFit_00000084:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000071/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000084 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000084_outfile_0084\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000071_outfile_0071\"]'"}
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
          - mProject_00000072/output_files
          - mProject_00000073/output_files
      command: {default: "wfbench --name mDiffFit_00000085 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000085_outfile_0085\": 21276596}' --input-files '[\"mProject_00000072_outfile_0072\", \"mProject_00000073_outfile_0073\"]'"}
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
          - mProject_00000072/output_files
          - mProject_00000074/output_files
      command: {default: "wfbench --name mDiffFit_00000086 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000086_outfile_0086\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000072_outfile_0072\"]'"}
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
          - mProject_00000072/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000087 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000087_outfile_0087\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000072_outfile_0072\"]'"}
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
          - mProject_00000073/output_files
          - mProject_00000074/output_files
      command: {default: "wfbench --name mDiffFit_00000088 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000088_outfile_0088\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000073_outfile_0073\"]'"}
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
          - mProject_00000073/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000089 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000089_outfile_0089\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000073_outfile_0073\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000089"
      output_filenames: {default: ['mDiffFit_00000089_outfile_0089']}
    out: [out, err, output_files]

  mDiffFit_00000176:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000073/output_files
          - mProject_00000180/output_files
      command: {default: "wfbench --name mDiffFit_00000176 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000176_outfile_0176\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000180_outfile_0180\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000176"
      output_filenames: {default: ['mDiffFit_00000176_outfile_0176']}
    out: [out, err, output_files]

  mDiffFit_00000182:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000073/output_files
          - mProject_00000175/output_files
      command: {default: "wfbench --name mDiffFit_00000182 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000182_outfile_0182\": 21276596}' --input-files '[\"mProject_00000073_outfile_0073\", \"mProject_00000175_outfile_0175\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000182"
      output_filenames: {default: ['mDiffFit_00000182_outfile_0182']}
    out: [out, err, output_files]

  mDiffFit_00000186:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000073/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000186 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000186_outfile_0186\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000073_outfile_0073\"]'"}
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
          - mProject_00000073/output_files
          - mProject_00000194/output_files
      command: {default: "wfbench --name mDiffFit_00000193 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000193_outfile_0193\": 21276596}' --input-files '[\"mProject_00000194_outfile_0194\", \"mProject_00000073_outfile_0073\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000193"
      output_filenames: {default: ['mDiffFit_00000193_outfile_0193']}
    out: [out, err, output_files]

  mDiffFit_00000090:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000074/output_files
          - mProject_00000075/output_files
      command: {default: "wfbench --name mDiffFit_00000090 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000090_outfile_0090\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mProject_00000075_outfile_0075\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000090"
      output_filenames: {default: ['mDiffFit_00000090_outfile_0090']}
    out: [out, err, output_files]

  mDiffFit_00000172:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000075/output_files
          - mProject_00000180/output_files
      command: {default: "wfbench --name mDiffFit_00000172 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000172_outfile_0172\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000180_outfile_0180\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000172"
      output_filenames: {default: ['mDiffFit_00000172_outfile_0172']}
    out: [out, err, output_files]

  mDiffFit_00000177:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000075/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000177 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000177_outfile_0177\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000179_outfile_0179\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000177"
      output_filenames: {default: ['mDiffFit_00000177_outfile_0177']}
    out: [out, err, output_files]

  mDiffFit_00000184:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000075/output_files
          - mProject_00000175/output_files
      command: {default: "wfbench --name mDiffFit_00000184 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000184_outfile_0184\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000175_outfile_0175\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000184"
      output_filenames: {default: ['mDiffFit_00000184_outfile_0184']}
    out: [out, err, output_files]

  mDiffFit_00000195:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000075/output_files
          - mProject_00000194/output_files
      command: {default: "wfbench --name mDiffFit_00000195 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000195_outfile_0195\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mProject_00000194_outfile_0194\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000195"
      output_filenames: {default: ['mDiffFit_00000195_outfile_0195']}
    out: [out, err, output_files]

  mDiffFit_00000104:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mDiffFit_00000104 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000104_outfile_0104\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000133_outfile_0133\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000104"
      output_filenames: {default: ['mDiffFit_00000104_outfile_0104']}
    out: [out, err, output_files]

  mDiffFit_00000111:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000136/output_files
      command: {default: "wfbench --name mDiffFit_00000111 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000111_outfile_0111\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000136_outfile_0136\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000111"
      output_filenames: {default: ['mDiffFit_00000111_outfile_0111']}
    out: [out, err, output_files]

  mDiffFit_00000132:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000114/output_files
      command: {default: "wfbench --name mDiffFit_00000132 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000132_outfile_0132\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000114_outfile_0114\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000132"
      output_filenames: {default: ['mDiffFit_00000132_outfile_0132']}
    out: [out, err, output_files]

  mDiffFit_00000134:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000110/output_files
      command: {default: "wfbench --name mDiffFit_00000134 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000134_outfile_0134\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000110_outfile_0110\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000134"
      output_filenames: {default: ['mDiffFit_00000134_outfile_0134']}
    out: [out, err, output_files]

  mDiffFit_00000112:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000130/output_files
      command: {default: "wfbench --name mDiffFit_00000112 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000112_outfile_0112\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000130_outfile_0130\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000112"
      output_filenames: {default: ['mDiffFit_00000112_outfile_0112']}
    out: [out, err, output_files]

  mDiffFit_00000129:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mProject_00000121/output_files
      command: {default: "wfbench --name mDiffFit_00000129 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000129_outfile_0129\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000129"
      output_filenames: {default: ['mDiffFit_00000129_outfile_0129']}
    out: [out, err, output_files]

  mDiffFit_00000118:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000110/output_files
          - mProject_00000114/output_files
      command: {default: "wfbench --name mDiffFit_00000118 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000118_outfile_0118\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mProject_00000114_outfile_0114\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000118"
      output_filenames: {default: ['mDiffFit_00000118_outfile_0118']}
    out: [out, err, output_files]

  mDiffFit_00000116:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000110/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mDiffFit_00000116 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000116_outfile_0116\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mProject_00000133_outfile_0133\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000116"
      output_filenames: {default: ['mDiffFit_00000116_outfile_0116']}
    out: [out, err, output_files]

  mDiffFit_00000109:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000114/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mDiffFit_00000109 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000109_outfile_0109\": 21276596}' --input-files '[\"mProject_00000114_outfile_0114\", \"mProject_00000133_outfile_0133\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000109"
      output_filenames: {default: ['mDiffFit_00000109_outfile_0109']}
    out: [out, err, output_files]

  mDiffFit_00000106:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000136/output_files
      command: {default: "wfbench --name mDiffFit_00000106 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000106_outfile_0106\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000136_outfile_0136\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000106"
      output_filenames: {default: ['mDiffFit_00000106_outfile_0106']}
    out: [out, err, output_files]

  mDiffFit_00000125:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000130/output_files
      command: {default: "wfbench --name mDiffFit_00000125 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000125_outfile_0125\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000121_outfile_0121\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000125"
      output_filenames: {default: ['mDiffFit_00000125_outfile_0125']}
    out: [out, err, output_files]

  mDiffFit_00000122:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mDiffFit_00000122 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000122_outfile_0122\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mProject_00000133_outfile_0133\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000122"
      output_filenames: {default: ['mDiffFit_00000122_outfile_0122']}
    out: [out, err, output_files]

  mDiffFit_00000126:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000130/output_files
          - mProject_00000136/output_files
      command: {default: "wfbench --name mDiffFit_00000126 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000126_outfile_0126\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000136_outfile_0136\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000126"
      output_filenames: {default: ['mDiffFit_00000126_outfile_0126']}
    out: [out, err, output_files]

  mDiffFit_00000131:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000130/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mDiffFit_00000131 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000131_outfile_0131\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mProject_00000133_outfile_0133\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000131"
      output_filenames: {default: ['mDiffFit_00000131_outfile_0131']}
    out: [out, err, output_files]

  mDiffFit_00000117:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000133/output_files
          - mProject_00000136/output_files
      command: {default: "wfbench --name mDiffFit_00000117 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000117_outfile_0117\": 21276596}' --input-files '[\"mProject_00000133_outfile_0133\", \"mProject_00000136_outfile_0136\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000117"
      output_filenames: {default: ['mDiffFit_00000117_outfile_0117']}
    out: [out, err, output_files]

  mDiffFit_00000138:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mDiffFit_00000138 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000138_outfile_0138\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000138"
      output_filenames: {default: ['mDiffFit_00000138_outfile_0138']}
    out: [out, err, output_files]

  mDiffFit_00000145:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000170/output_files
      command: {default: "wfbench --name mDiffFit_00000145 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000145_outfile_0145\": 21276596}' --input-files '[\"mProject_00000170_outfile_0170\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000145"
      output_filenames: {default: ['mDiffFit_00000145_outfile_0145']}
    out: [out, err, output_files]

  mDiffFit_00000166:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000148/output_files
      command: {default: "wfbench --name mDiffFit_00000166 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000166_outfile_0166\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000166"
      output_filenames: {default: ['mDiffFit_00000166_outfile_0166']}
    out: [out, err, output_files]

  mDiffFit_00000168:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000144/output_files
      command: {default: "wfbench --name mDiffFit_00000168 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000168_outfile_0168\": 21276596}' --input-files '[\"mProject_00000144_outfile_0144\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000168"
      output_filenames: {default: ['mDiffFit_00000168_outfile_0168']}
    out: [out, err, output_files]

  mDiffFit_00000146:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000164/output_files
      command: {default: "wfbench --name mDiffFit_00000146 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000146_outfile_0146\": 21276596}' --input-files '[\"mProject_00000139_outfile_0139\", \"mProject_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000146"
      output_filenames: {default: ['mDiffFit_00000146_outfile_0146']}
    out: [out, err, output_files]

  mDiffFit_00000163:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mProject_00000155/output_files
      command: {default: "wfbench --name mDiffFit_00000163 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000163_outfile_0163\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000163"
      output_filenames: {default: ['mDiffFit_00000163_outfile_0163']}
    out: [out, err, output_files]

  mDiffFit_00000152:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000144/output_files
          - mProject_00000148/output_files
      command: {default: "wfbench --name mDiffFit_00000152 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000152_outfile_0152\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000144_outfile_0144\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000152"
      output_filenames: {default: ['mDiffFit_00000152_outfile_0152']}
    out: [out, err, output_files]

  mDiffFit_00000150:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000144/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mDiffFit_00000150 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000150_outfile_0150\": 21276596}' --input-files '[\"mProject_00000144_outfile_0144\", \"mProject_00000167_outfile_0167\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000150"
      output_filenames: {default: ['mDiffFit_00000150_outfile_0150']}
    out: [out, err, output_files]

  mDiffFit_00000143:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000148/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mDiffFit_00000143 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000143_outfile_0143\": 21276596}' --input-files '[\"mProject_00000148_outfile_0148\", \"mProject_00000167_outfile_0167\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000143"
      output_filenames: {default: ['mDiffFit_00000143_outfile_0143']}
    out: [out, err, output_files]

  mDiffFit_00000140:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000155/output_files
          - mProject_00000170/output_files
      command: {default: "wfbench --name mDiffFit_00000140 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000140_outfile_0140\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000170_outfile_0170\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000140"
      output_filenames: {default: ['mDiffFit_00000140_outfile_0140']}
    out: [out, err, output_files]

  mDiffFit_00000159:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000155/output_files
          - mProject_00000164/output_files
      command: {default: "wfbench --name mDiffFit_00000159 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000159_outfile_0159\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000159"
      output_filenames: {default: ['mDiffFit_00000159_outfile_0159']}
    out: [out, err, output_files]

  mDiffFit_00000156:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000155/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mDiffFit_00000156 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000156_outfile_0156\": 21276596}' --input-files '[\"mProject_00000155_outfile_0155\", \"mProject_00000167_outfile_0167\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000156"
      output_filenames: {default: ['mDiffFit_00000156_outfile_0156']}
    out: [out, err, output_files]

  mDiffFit_00000160:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000164/output_files
          - mProject_00000170/output_files
      command: {default: "wfbench --name mDiffFit_00000160 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000160_outfile_0160\": 21276596}' --input-files '[\"mProject_00000170_outfile_0170\", \"mProject_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000160"
      output_filenames: {default: ['mDiffFit_00000160_outfile_0160']}
    out: [out, err, output_files]

  mDiffFit_00000165:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000164/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mDiffFit_00000165 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000165_outfile_0165\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000165"
      output_filenames: {default: ['mDiffFit_00000165_outfile_0165']}
    out: [out, err, output_files]

  mDiffFit_00000151:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000167/output_files
          - mProject_00000170/output_files
      command: {default: "wfbench --name mDiffFit_00000151 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000151_outfile_0151\": 21276596}' --input-files '[\"mProject_00000167_outfile_0167\", \"mProject_00000170_outfile_0170\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000151"
      output_filenames: {default: ['mDiffFit_00000151_outfile_0151']}
    out: [out, err, output_files]

  mDiffFit_00000185:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000175/output_files
          - mProject_00000180/output_files
      command: {default: "wfbench --name mDiffFit_00000185 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000185_outfile_0185\": 21276596}' --input-files '[\"mProject_00000180_outfile_0180\", \"mProject_00000175_outfile_0175\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000185"
      output_filenames: {default: ['mDiffFit_00000185_outfile_0185']}
    out: [out, err, output_files]

  mDiffFit_00000178:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000175/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mDiffFit_00000178 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000178_outfile_0178\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000175_outfile_0175\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000178"
      output_filenames: {default: ['mDiffFit_00000178_outfile_0178']}
    out: [out, err, output_files]

  mDiffFit_00000181:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000179/output_files
          - mProject_00000180/output_files
      command: {default: "wfbench --name mDiffFit_00000181 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000181_outfile_0181\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mProject_00000180_outfile_0180\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000181"
      output_filenames: {default: ['mDiffFit_00000181_outfile_0181']}
    out: [out, err, output_files]

  mConcatFit_00000023:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000008/output_files
          - mDiffFit_00000009/output_files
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
          - mDiffFit_00000187/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000190/output_files
      command: {default: "wfbench --name mConcatFit_00000023 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000023_outfile_0023\": 21276596}' --input-files '[\"mDiffFit_00000010_outfile_0010\", \"mDiffFit_00000017_outfile_0017\", \"mDiffFit_00000018_outfile_0018\", \"mDiffFit_00000187_outfile_0187\", \"mDiffFit_00000190_outfile_0190\", \"mDiffFit_00000013_outfile_0013\", \"mDiffFit_00000015_outfile_0015\", \"mDiffFit_00000014_outfile_0014\", \"mDiffFit_00000020_outfile_0020\", \"mDiffFit_00000008_outfile_0008\", \"mDiffFit_00000021_outfile_0021\", \"mDiffFit_00000189_outfile_0189\", \"mDiffFit_00000022_outfile_0022\", \"mDiffFit_00000019_outfile_0019\", \"mDiffFit_00000016_outfile_0016\", \"mDiffFit_00000011_outfile_0011\", \"mDiffFit_00000009_outfile_0009\", \"mDiffFit_00000012_outfile_0012\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000023"
      output_filenames: {default: ['mConcatFit_00000023_outfile_0023']}
    out: [out, err, output_files]

  mImgtbl_00000032:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000025/output_files
          - mBackground_00000026/output_files
          - mBackground_00000027/output_files
          - mBackground_00000028/output_files
          - mBackground_00000029/output_files
          - mBackground_00000030/output_files
          - mBackground_00000031/output_files
          - mBackground_00000191/output_files
      command: {default: "wfbench --name mImgtbl_00000032 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000032_outfile_0032\": 21276596}' --input-files '[\"mBackground_00000028_outfile_0028\", \"mBackground_00000025_outfile_0025\", \"mBackground_00000030_outfile_0030\", \"mBackground_00000026_outfile_0026\", \"mBackground_00000027_outfile_0027\", \"mBackground_00000029_outfile_0029\", \"mBackground_00000031_outfile_0031\", \"mBackground_00000191_outfile_0191\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000032"
      output_filenames: {default: ['mImgtbl_00000032_outfile_0032']}
    out: [out, err, output_files]

  mConcatFit_00000057:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000042/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000046/output_files
          - mDiffFit_00000047/output_files
          - mDiffFit_00000048/output_files
          - mDiffFit_00000049/output_files
          - mDiffFit_00000050/output_files
          - mDiffFit_00000051/output_files
          - mDiffFit_00000052/output_files
          - mDiffFit_00000053/output_files
          - mDiffFit_00000054/output_files
          - mDiffFit_00000055/output_files
          - mDiffFit_00000056/output_files
      command: {default: "wfbench --name mConcatFit_00000057 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000057_outfile_0057\": 21276596}' --input-files '[\"mDiffFit_00000055_outfile_0055\", \"mDiffFit_00000046_outfile_0046\", \"mDiffFit_00000048_outfile_0048\", \"mDiffFit_00000042_outfile_0042\", \"mDiffFit_00000053_outfile_0053\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000056_outfile_0056\", \"mDiffFit_00000054_outfile_0054\", \"mDiffFit_00000049_outfile_0049\", \"mDiffFit_00000047_outfile_0047\", \"mDiffFit_00000052_outfile_0052\", \"mDiffFit_00000051_outfile_0051\", \"mDiffFit_00000050_outfile_0050\", \"mDiffFit_00000045_outfile_0045\", \"mDiffFit_00000043_outfile_0043\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000057"
      output_filenames: {default: ['mConcatFit_00000057_outfile_0057']}
    out: [out, err, output_files]

  mImgtbl_00000066:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000059/output_files
          - mBackground_00000060/output_files
          - mBackground_00000061/output_files
          - mBackground_00000062/output_files
          - mBackground_00000063/output_files
          - mBackground_00000064/output_files
          - mBackground_00000065/output_files
      command: {default: "wfbench --name mImgtbl_00000066 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000066_outfile_0066\": 21276596}' --input-files '[\"mBackground_00000059_outfile_0059\", \"mBackground_00000061_outfile_0061\", \"mBackground_00000063_outfile_0063\", \"mBackground_00000060_outfile_0060\", \"mBackground_00000064_outfile_0064\", \"mBackground_00000065_outfile_0065\", \"mBackground_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000066"
      output_filenames: {default: ['mImgtbl_00000066_outfile_0066']}
    out: [out, err, output_files]

  mConcatFit_00000091:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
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
          - mDiffFit_00000172/output_files
          - mDiffFit_00000176/output_files
          - mDiffFit_00000177/output_files
          - mDiffFit_00000178/output_files
          - mDiffFit_00000181/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000184/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000186/output_files
          - mDiffFit_00000193/output_files
          - mDiffFit_00000195/output_files
      command: {default: "wfbench --name mConcatFit_00000091 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000091_outfile_0091\": 21276596}' --input-files '[\"mDiffFit_00000078_outfile_0078\", \"mDiffFit_00000081_outfile_0081\", \"mDiffFit_00000079_outfile_0079\", \"mDiffFit_00000182_outfile_0182\", \"mDiffFit_00000087_outfile_0087\", \"mDiffFit_00000084_outfile_0084\", \"mDiffFit_00000082_outfile_0082\", \"mDiffFit_00000090_outfile_0090\", \"mDiffFit_00000089_outfile_0089\", \"mDiffFit_00000184_outfile_0184\", \"mDiffFit_00000186_outfile_0186\", \"mDiffFit_00000181_outfile_0181\", \"mDiffFit_00000080_outfile_0080\", \"mDiffFit_00000077_outfile_0077\", \"mDiffFit_00000172_outfile_0172\", \"mDiffFit_00000076_outfile_0076\", \"mDiffFit_00000176_outfile_0176\", \"mDiffFit_00000085_outfile_0085\", \"mDiffFit_00000193_outfile_0193\", \"mDiffFit_00000178_outfile_0178\", \"mDiffFit_00000086_outfile_0086\", \"mDiffFit_00000195_outfile_0195\", \"mDiffFit_00000083_outfile_0083\", \"mDiffFit_00000185_outfile_0185\", \"mDiffFit_00000088_outfile_0088\", \"mDiffFit_00000177_outfile_0177\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000091"
      output_filenames: {default: ['mConcatFit_00000091_outfile_0091']}
    out: [out, err, output_files]

  mImgtbl_00000100:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000093/output_files
          - mBackground_00000094/output_files
          - mBackground_00000095/output_files
          - mBackground_00000096/output_files
          - mBackground_00000097/output_files
          - mBackground_00000098/output_files
          - mBackground_00000099/output_files
          - mBackground_00000173/output_files
          - mBackground_00000174/output_files
          - mBackground_00000183/output_files
          - mBackground_00000192/output_files
      command: {default: "wfbench --name mImgtbl_00000100 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000100_outfile_0100\": 21276596}' --input-files '[\"mBackground_00000173_outfile_0173\", \"mBackground_00000095_outfile_0095\", \"mBackground_00000099_outfile_0099\", \"mBackground_00000192_outfile_0192\", \"mBackground_00000097_outfile_0097\", \"mBackground_00000098_outfile_0098\", \"mBackground_00000174_outfile_0174\", \"mBackground_00000096_outfile_0096\", \"mBackground_00000183_outfile_0183\", \"mBackground_00000093_outfile_0093\", \"mBackground_00000094_outfile_0094\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000100"
      output_filenames: {default: ['mImgtbl_00000100_outfile_0100']}
    out: [out, err, output_files]

  mConcatFit_00000113:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000104/output_files
          - mDiffFit_00000106/output_files
          - mDiffFit_00000109/output_files
          - mDiffFit_00000111/output_files
          - mDiffFit_00000112/output_files
          - mDiffFit_00000116/output_files
          - mDiffFit_00000117/output_files
          - mDiffFit_00000118/output_files
          - mDiffFit_00000122/output_files
          - mDiffFit_00000125/output_files
          - mDiffFit_00000126/output_files
          - mDiffFit_00000129/output_files
          - mDiffFit_00000131/output_files
          - mDiffFit_00000132/output_files
          - mDiffFit_00000134/output_files
      command: {default: "wfbench --name mConcatFit_00000113 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000113_outfile_0113\": 21276596}' --input-files '[\"mDiffFit_00000109_outfile_0109\", \"mDiffFit_00000126_outfile_0126\", \"mDiffFit_00000106_outfile_0106\", \"mDiffFit_00000116_outfile_0116\", \"mDiffFit_00000125_outfile_0125\", \"mDiffFit_00000111_outfile_0111\", \"mDiffFit_00000118_outfile_0118\", \"mDiffFit_00000122_outfile_0122\", \"mDiffFit_00000104_outfile_0104\", \"mDiffFit_00000132_outfile_0132\", \"mDiffFit_00000131_outfile_0131\", \"mDiffFit_00000134_outfile_0134\", \"mDiffFit_00000129_outfile_0129\", \"mDiffFit_00000112_outfile_0112\", \"mDiffFit_00000117_outfile_0117\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000113"
      output_filenames: {default: ['mConcatFit_00000113_outfile_0113']}
    out: [out, err, output_files]

  mImgtbl_00000119:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000108/output_files
          - mBackground_00000115/output_files
          - mBackground_00000120/output_files
          - mBackground_00000123/output_files
          - mBackground_00000127/output_files
          - mBackground_00000135/output_files
          - mBackground_00000137/output_files
      command: {default: "wfbench --name mImgtbl_00000119 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000119_outfile_0119\": 21276596}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000123_outfile_0123\", \"mBackground_00000137_outfile_0137\", \"mBackground_00000127_outfile_0127\", \"mBackground_00000135_outfile_0135\", \"mBackground_00000120_outfile_0120\", \"mBackground_00000115_outfile_0115\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000119"
      output_filenames: {default: ['mImgtbl_00000119_outfile_0119']}
    out: [out, err, output_files]

  mConcatFit_00000147:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000138/output_files
          - mDiffFit_00000140/output_files
          - mDiffFit_00000143/output_files
          - mDiffFit_00000145/output_files
          - mDiffFit_00000146/output_files
          - mDiffFit_00000150/output_files
          - mDiffFit_00000151/output_files
          - mDiffFit_00000152/output_files
          - mDiffFit_00000156/output_files
          - mDiffFit_00000159/output_files
          - mDiffFit_00000160/output_files
          - mDiffFit_00000163/output_files
          - mDiffFit_00000165/output_files
          - mDiffFit_00000166/output_files
          - mDiffFit_00000168/output_files
      command: {default: "wfbench --name mConcatFit_00000147 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000147_outfile_0147\": 21276596}' --input-files '[\"mDiffFit_00000146_outfile_0146\", \"mDiffFit_00000159_outfile_0159\", \"mDiffFit_00000168_outfile_0168\", \"mDiffFit_00000151_outfile_0151\", \"mDiffFit_00000145_outfile_0145\", \"mDiffFit_00000150_outfile_0150\", \"mDiffFit_00000152_outfile_0152\", \"mDiffFit_00000160_outfile_0160\", \"mDiffFit_00000165_outfile_0165\", \"mDiffFit_00000163_outfile_0163\", \"mDiffFit_00000156_outfile_0156\", \"mDiffFit_00000138_outfile_0138\", \"mDiffFit_00000140_outfile_0140\", \"mDiffFit_00000143_outfile_0143\", \"mDiffFit_00000166_outfile_0166\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000147"
      output_filenames: {default: ['mConcatFit_00000147_outfile_0147']}
    out: [out, err, output_files]

  mImgtbl_00000153:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000142/output_files
          - mBackground_00000149/output_files
          - mBackground_00000154/output_files
          - mBackground_00000157/output_files
          - mBackground_00000161/output_files
          - mBackground_00000169/output_files
          - mBackground_00000171/output_files
      command: {default: "wfbench --name mImgtbl_00000153 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000153_outfile_0153\": 21276596}' --input-files '[\"mBackground_00000161_outfile_0161\", \"mBackground_00000157_outfile_0157\", \"mBackground_00000169_outfile_0169\", \"mBackground_00000142_outfile_0142\", \"mBackground_00000154_outfile_0154\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000149_outfile_0149\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000153"
      output_filenames: {default: ['mImgtbl_00000153_outfile_0153']}
    out: [out, err, output_files]

  mAdd_00000033:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000025/output_files
          - mBackground_00000026/output_files
          - mBackground_00000027/output_files
          - mBackground_00000028/output_files
          - mBackground_00000029/output_files
          - mBackground_00000030/output_files
          - mBackground_00000031/output_files
          - mImgtbl_00000032/output_files
          - mBackground_00000191/output_files
      command: {default: "wfbench --name mAdd_00000033 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000033_outfile_0033\": 21276596}' --input-files '[\"mImgtbl_00000032_outfile_0032\", \"mBackground_00000028_outfile_0028\", \"mBackground_00000025_outfile_0025\", \"mBackground_00000030_outfile_0030\", \"mBackground_00000026_outfile_0026\", \"mBackground_00000027_outfile_0027\", \"mBackground_00000029_outfile_0029\", \"mBackground_00000031_outfile_0031\", \"mBackground_00000191_outfile_0191\"]'"}
      step_name:
        valueFrom: "mAdd_00000033"
      output_filenames: {default: ['mAdd_00000033_outfile_0033']}
    out: [out, err, output_files]

  mAdd_00000067:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000059/output_files
          - mBackground_00000060/output_files
          - mBackground_00000061/output_files
          - mBackground_00000062/output_files
          - mBackground_00000063/output_files
          - mBackground_00000064/output_files
          - mBackground_00000065/output_files
          - mImgtbl_00000066/output_files
      command: {default: "wfbench --name mAdd_00000067 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000067_outfile_0067\": 21276596}' --input-files '[\"mBackground_00000059_outfile_0059\", \"mBackground_00000061_outfile_0061\", \"mBackground_00000063_outfile_0063\", \"mBackground_00000060_outfile_0060\", \"mBackground_00000064_outfile_0064\", \"mBackground_00000065_outfile_0065\", \"mImgtbl_00000066_outfile_0066\", \"mBackground_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mAdd_00000067"
      output_filenames: {default: ['mAdd_00000067_outfile_0067']}
    out: [out, err, output_files]

  mAdd_00000101:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000093/output_files
          - mBackground_00000094/output_files
          - mBackground_00000095/output_files
          - mBackground_00000096/output_files
          - mBackground_00000097/output_files
          - mBackground_00000098/output_files
          - mBackground_00000099/output_files
          - mImgtbl_00000100/output_files
          - mBackground_00000173/output_files
          - mBackground_00000174/output_files
          - mBackground_00000183/output_files
          - mBackground_00000192/output_files
      command: {default: "wfbench --name mAdd_00000101 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000101_outfile_0101\": 21276596}' --input-files '[\"mBackground_00000173_outfile_0173\", \"mBackground_00000095_outfile_0095\", \"mBackground_00000099_outfile_0099\", \"mImgtbl_00000100_outfile_0100\", \"mBackground_00000192_outfile_0192\", \"mBackground_00000097_outfile_0097\", \"mBackground_00000098_outfile_0098\", \"mBackground_00000174_outfile_0174\", \"mBackground_00000096_outfile_0096\", \"mBackground_00000183_outfile_0183\", \"mBackground_00000093_outfile_0093\", \"mBackground_00000094_outfile_0094\"]'"}
      step_name:
        valueFrom: "mAdd_00000101"
      output_filenames: {default: ['mAdd_00000101_outfile_0101']}
    out: [out, err, output_files]

  mAdd_00000124:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000108/output_files
          - mBackground_00000115/output_files
          - mImgtbl_00000119/output_files
          - mBackground_00000120/output_files
          - mBackground_00000123/output_files
          - mBackground_00000127/output_files
          - mBackground_00000135/output_files
          - mBackground_00000137/output_files
      command: {default: "wfbench --name mAdd_00000124 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000124_outfile_0124\": 21276596}' --input-files '[\"mBackground_00000108_outfile_0108\", \"mBackground_00000123_outfile_0123\", \"mBackground_00000137_outfile_0137\", \"mBackground_00000127_outfile_0127\", \"mBackground_00000135_outfile_0135\", \"mImgtbl_00000119_outfile_0119\", \"mBackground_00000120_outfile_0120\", \"mBackground_00000115_outfile_0115\"]'"}
      step_name:
        valueFrom: "mAdd_00000124"
      output_filenames: {default: ['mAdd_00000124_outfile_0124']}
    out: [out, err, output_files]

  mAdd_00000158:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000142/output_files
          - mBackground_00000149/output_files
          - mImgtbl_00000153/output_files
          - mBackground_00000154/output_files
          - mBackground_00000157/output_files
          - mBackground_00000161/output_files
          - mBackground_00000169/output_files
          - mBackground_00000171/output_files
      command: {default: "wfbench --name mAdd_00000158 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000158_outfile_0158\": 21276596}' --input-files '[\"mBackground_00000161_outfile_0161\", \"mBackground_00000157_outfile_0157\", \"mBackground_00000169_outfile_0169\", \"mImgtbl_00000153_outfile_0153\", \"mBackground_00000142_outfile_0142\", \"mBackground_00000154_outfile_0154\", \"mBackground_00000171_outfile_0171\", \"mBackground_00000149_outfile_0149\"]'"}
      step_name:
        valueFrom: "mAdd_00000158"
      output_filenames: {default: ['mAdd_00000158_outfile_0158']}
    out: [out, err, output_files]

  mBgModel_00000024:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000023/output_files
      command: {default: "wfbench --name mBgModel_00000024 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000024_outfile_0024\": 21276596}' --input-files '[\"mConcatFit_00000023_outfile_0023\"]'"}
      step_name:
        valueFrom: "mBgModel_00000024"
      output_filenames: {default: ['mBgModel_00000024_outfile_0024']}
    out: [out, err, output_files]

  mBgModel_00000058:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000057/output_files
      command: {default: "wfbench --name mBgModel_00000058 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000058_outfile_0058\": 21276596}' --input-files '[\"mConcatFit_00000057_outfile_0057\"]'"}
      step_name:
        valueFrom: "mBgModel_00000058"
      output_filenames: {default: ['mBgModel_00000058_outfile_0058']}
    out: [out, err, output_files]

  mBgModel_00000092:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000091/output_files
      command: {default: "wfbench --name mBgModel_00000092 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000092_outfile_0092\": 21276596}' --input-files '[\"mConcatFit_00000091_outfile_0091\"]'"}
      step_name:
        valueFrom: "mBgModel_00000092"
      output_filenames: {default: ['mBgModel_00000092_outfile_0092']}
    out: [out, err, output_files]

  mBgModel_00000128:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000113/output_files
      command: {default: "wfbench --name mBgModel_00000128 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000128_outfile_0128\": 21276596}' --input-files '[\"mConcatFit_00000113_outfile_0113\"]'"}
      step_name:
        valueFrom: "mBgModel_00000128"
      output_filenames: {default: ['mBgModel_00000128_outfile_0128']}
    out: [out, err, output_files]

  mBgModel_00000162:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000147/output_files
      command: {default: "wfbench --name mBgModel_00000162 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000162_outfile_0162\": 21276596}' --input-files '[\"mConcatFit_00000147_outfile_0147\"]'"}
      step_name:
        valueFrom: "mBgModel_00000162"
      output_filenames: {default: ['mBgModel_00000162_outfile_0162']}
    out: [out, err, output_files]

  mBackground_00000025:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000025 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000025_outfile_0025\": 21276596}' --input-files '[\"mProject_00000001_outfile_0001\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000025"
      output_filenames: {default: ['mBackground_00000025_outfile_0025']}
    out: [out, err, output_files]

  mBackground_00000026:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000026 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000026_outfile_0026\": 21276596}' --input-files '[\"mProject_00000002_outfile_0002\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000026"
      output_filenames: {default: ['mBackground_00000026_outfile_0026']}
    out: [out, err, output_files]

  mBackground_00000027:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000027 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000027_outfile_0027\": 21276596}' --input-files '[\"mProject_00000003_outfile_0003\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000027"
      output_filenames: {default: ['mBackground_00000027_outfile_0027']}
    out: [out, err, output_files]

  mBackground_00000028:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000028 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000028_outfile_0028\": 21276596}' --input-files '[\"mBgModel_00000024_outfile_0024\", \"mProject_00000004_outfile_0004\"]'"}
      step_name:
        valueFrom: "mBackground_00000028"
      output_filenames: {default: ['mBackground_00000028_outfile_0028']}
    out: [out, err, output_files]

  mBackground_00000029:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000005/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000029 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000029_outfile_0029\": 21276596}' --input-files '[\"mProject_00000005_outfile_0005\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000029"
      output_filenames: {default: ['mBackground_00000029_outfile_0029']}
    out: [out, err, output_files]

  mBackground_00000030:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000006/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000030 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000030_outfile_0030\": 21276596}' --input-files '[\"mProject_00000006_outfile_0006\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000030"
      output_filenames: {default: ['mBackground_00000030_outfile_0030']}
    out: [out, err, output_files]

  mBackground_00000031:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000007/output_files
          - mBgModel_00000024/output_files
      command: {default: "wfbench --name mBackground_00000031 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000031_outfile_0031\": 21276596}' --input-files '[\"mBgModel_00000024_outfile_0024\", \"mProject_00000007_outfile_0007\"]'"}
      step_name:
        valueFrom: "mBackground_00000031"
      output_filenames: {default: ['mBackground_00000031_outfile_0031']}
    out: [out, err, output_files]

  mBackground_00000059:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000035/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000059 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000059_outfile_0059\": 21276596}' --input-files '[\"mProject_00000035_outfile_0035\", \"mBgModel_00000058_outfile_0058\"]'"}
      step_name:
        valueFrom: "mBackground_00000059"
      output_filenames: {default: ['mBackground_00000059_outfile_0059']}
    out: [out, err, output_files]

  mBackground_00000060:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000036/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000060 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000060_outfile_0060\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000036_outfile_0036\"]'"}
      step_name:
        valueFrom: "mBackground_00000060"
      output_filenames: {default: ['mBackground_00000060_outfile_0060']}
    out: [out, err, output_files]

  mBackground_00000061:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000037/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000061 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000061_outfile_0061\": 21276596}' --input-files '[\"mProject_00000037_outfile_0037\", \"mBgModel_00000058_outfile_0058\"]'"}
      step_name:
        valueFrom: "mBackground_00000061"
      output_filenames: {default: ['mBackground_00000061_outfile_0061']}
    out: [out, err, output_files]

  mBackground_00000062:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000038/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000062 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000062_outfile_0062\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000038_outfile_0038\"]'"}
      step_name:
        valueFrom: "mBackground_00000062"
      output_filenames: {default: ['mBackground_00000062_outfile_0062']}
    out: [out, err, output_files]

  mBackground_00000063:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000039/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000063 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000063_outfile_0063\": 21276596}' --input-files '[\"mProject_00000039_outfile_0039\", \"mBgModel_00000058_outfile_0058\"]'"}
      step_name:
        valueFrom: "mBackground_00000063"
      output_filenames: {default: ['mBackground_00000063_outfile_0063']}
    out: [out, err, output_files]

  mBackground_00000064:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000040/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000064 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000064_outfile_0064\": 21276596}' --input-files '[\"mBgModel_00000058_outfile_0058\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mBackground_00000064"
      output_filenames: {default: ['mBackground_00000064_outfile_0064']}
    out: [out, err, output_files]

  mBackground_00000065:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000041/output_files
          - mBgModel_00000058/output_files
      command: {default: "wfbench --name mBackground_00000065 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000065_outfile_0065\": 21276596}' --input-files '[\"mProject_00000041_outfile_0041\", \"mBgModel_00000058_outfile_0058\"]'"}
      step_name:
        valueFrom: "mBackground_00000065"
      output_filenames: {default: ['mBackground_00000065_outfile_0065']}
    out: [out, err, output_files]

  mBackground_00000093:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000069/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000093 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000093_outfile_0093\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000069_outfile_0069\"]'"}
      step_name:
        valueFrom: "mBackground_00000093"
      output_filenames: {default: ['mBackground_00000093_outfile_0093']}
    out: [out, err, output_files]

  mBackground_00000094:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000070/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000094 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000094_outfile_0094\": 21276596}' --input-files '[\"mProject_00000070_outfile_0070\", \"mBgModel_00000092_outfile_0092\"]'"}
      step_name:
        valueFrom: "mBackground_00000094"
      output_filenames: {default: ['mBackground_00000094_outfile_0094']}
    out: [out, err, output_files]

  mBackground_00000095:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000071/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000095 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000095_outfile_0095\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000071_outfile_0071\"]'"}
      step_name:
        valueFrom: "mBackground_00000095"
      output_filenames: {default: ['mBackground_00000095_outfile_0095']}
    out: [out, err, output_files]

  mBackground_00000096:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000072/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000096 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000096_outfile_0096\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000072_outfile_0072\"]'"}
      step_name:
        valueFrom: "mBackground_00000096"
      output_filenames: {default: ['mBackground_00000096_outfile_0096']}
    out: [out, err, output_files]

  mBackground_00000097:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000073/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000097 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000097_outfile_0097\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000073_outfile_0073\"]'"}
      step_name:
        valueFrom: "mBackground_00000097"
      output_filenames: {default: ['mBackground_00000097_outfile_0097']}
    out: [out, err, output_files]

  mBackground_00000098:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000074/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000098 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000098_outfile_0098\": 21276596}' --input-files '[\"mProject_00000074_outfile_0074\", \"mBgModel_00000092_outfile_0092\"]'"}
      step_name:
        valueFrom: "mBackground_00000098"
      output_filenames: {default: ['mBackground_00000098_outfile_0098']}
    out: [out, err, output_files]

  mBackground_00000099:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000075/output_files
          - mBgModel_00000092/output_files
      command: {default: "wfbench --name mBackground_00000099 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000099_outfile_0099\": 21276596}' --input-files '[\"mProject_00000075_outfile_0075\", \"mBgModel_00000092_outfile_0092\"]'"}
      step_name:
        valueFrom: "mBackground_00000099"
      output_filenames: {default: ['mBackground_00000099_outfile_0099']}
    out: [out, err, output_files]

  mBackground_00000137:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000105/output_files
          - mBgModel_00000128/output_files
      command: {default: "wfbench --name mBackground_00000137 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000137_outfile_0137\": 21276596}' --input-files '[\"mProject_00000105_outfile_0105\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000137"
      output_filenames: {default: ['mBackground_00000137_outfile_0137']}
    out: [out, err, output_files]

  mBackground_00000127:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000110/output_files
          - mBgModel_00000128/output_files
      command: {default: "wfbench --name mBackground_00000127 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000127_outfile_0127\": 21276596}' --input-files '[\"mProject_00000110_outfile_0110\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000127"
      output_filenames: {default: ['mBackground_00000127_outfile_0127']}
    out: [out, err, output_files]

  mBackground_00000108:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000114/output_files
          - mBgModel_00000128/output_files
      command: {default: "wfbench --name mBackground_00000108 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000108_outfile_0108\": 21276596}' --input-files '[\"mProject_00000114_outfile_0114\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000108"
      output_filenames: {default: ['mBackground_00000108_outfile_0108']}
    out: [out, err, output_files]

  mBackground_00000115:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000121/output_files
          - mBgModel_00000128/output_files
      command: {default: "wfbench --name mBackground_00000115 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000115_outfile_0115\": 21276596}' --input-files '[\"mProject_00000121_outfile_0121\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000115"
      output_filenames: {default: ['mBackground_00000115_outfile_0115']}
    out: [out, err, output_files]

  mBackground_00000120:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000128/output_files
          - mProject_00000130/output_files
      command: {default: "wfbench --name mBackground_00000120 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000120_outfile_0120\": 21276596}' --input-files '[\"mProject_00000130_outfile_0130\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000120"
      output_filenames: {default: ['mBackground_00000120_outfile_0120']}
    out: [out, err, output_files]

  mBackground_00000123:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000128/output_files
          - mProject_00000133/output_files
      command: {default: "wfbench --name mBackground_00000123 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000123_outfile_0123\": 21276596}' --input-files '[\"mProject_00000133_outfile_0133\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000123"
      output_filenames: {default: ['mBackground_00000123_outfile_0123']}
    out: [out, err, output_files]

  mBackground_00000135:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000128/output_files
          - mProject_00000136/output_files
      command: {default: "wfbench --name mBackground_00000135 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000135_outfile_0135\": 21276596}' --input-files '[\"mProject_00000136_outfile_0136\", \"mBgModel_00000128_outfile_0128\"]'"}
      step_name:
        valueFrom: "mBackground_00000135"
      output_filenames: {default: ['mBackground_00000135_outfile_0135']}
    out: [out, err, output_files]

  mBackground_00000171:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000139/output_files
          - mBgModel_00000162/output_files
      command: {default: "wfbench --name mBackground_00000171 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000171_outfile_0171\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000139_outfile_0139\"]'"}
      step_name:
        valueFrom: "mBackground_00000171"
      output_filenames: {default: ['mBackground_00000171_outfile_0171']}
    out: [out, err, output_files]

  mBackground_00000161:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000144/output_files
          - mBgModel_00000162/output_files
      command: {default: "wfbench --name mBackground_00000161 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000161_outfile_0161\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000144_outfile_0144\"]'"}
      step_name:
        valueFrom: "mBackground_00000161"
      output_filenames: {default: ['mBackground_00000161_outfile_0161']}
    out: [out, err, output_files]

  mBackground_00000142:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000148/output_files
          - mBgModel_00000162/output_files
      command: {default: "wfbench --name mBackground_00000142 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000142_outfile_0142\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000148_outfile_0148\"]'"}
      step_name:
        valueFrom: "mBackground_00000142"
      output_filenames: {default: ['mBackground_00000142_outfile_0142']}
    out: [out, err, output_files]

  mBackground_00000149:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000155/output_files
          - mBgModel_00000162/output_files
      command: {default: "wfbench --name mBackground_00000149 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000149_outfile_0149\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000155_outfile_0155\"]'"}
      step_name:
        valueFrom: "mBackground_00000149"
      output_filenames: {default: ['mBackground_00000149_outfile_0149']}
    out: [out, err, output_files]

  mBackground_00000154:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000162/output_files
          - mProject_00000164/output_files
      command: {default: "wfbench --name mBackground_00000154 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000154_outfile_0154\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000164_outfile_0164\"]'"}
      step_name:
        valueFrom: "mBackground_00000154"
      output_filenames: {default: ['mBackground_00000154_outfile_0154']}
    out: [out, err, output_files]

  mBackground_00000157:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000162/output_files
          - mProject_00000167/output_files
      command: {default: "wfbench --name mBackground_00000157 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000157_outfile_0157\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000167_outfile_0167\"]'"}
      step_name:
        valueFrom: "mBackground_00000157"
      output_filenames: {default: ['mBackground_00000157_outfile_0157']}
    out: [out, err, output_files]

  mBackground_00000169:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000162/output_files
          - mProject_00000170/output_files
      command: {default: "wfbench --name mBackground_00000169 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000169_outfile_0169\": 21276596}' --input-files '[\"mBgModel_00000162_outfile_0162\", \"mProject_00000170_outfile_0170\"]'"}
      step_name:
        valueFrom: "mBackground_00000169"
      output_filenames: {default: ['mBackground_00000169_outfile_0169']}
    out: [out, err, output_files]

  mBackground_00000174:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000092/output_files
          - mProject_00000175/output_files
      command: {default: "wfbench --name mBackground_00000174 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000174_outfile_0174\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000175_outfile_0175\"]'"}
      step_name:
        valueFrom: "mBackground_00000174"
      output_filenames: {default: ['mBackground_00000174_outfile_0174']}
    out: [out, err, output_files]

  mBackground_00000173:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000092/output_files
          - mProject_00000179/output_files
      command: {default: "wfbench --name mBackground_00000173 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000173_outfile_0173\": 21276596}' --input-files '[\"mProject_00000179_outfile_0179\", \"mBgModel_00000092_outfile_0092\"]'"}
      step_name:
        valueFrom: "mBackground_00000173"
      output_filenames: {default: ['mBackground_00000173_outfile_0173']}
    out: [out, err, output_files]

  mBackground_00000183:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000092/output_files
          - mProject_00000180/output_files
      command: {default: "wfbench --name mBackground_00000183 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000183_outfile_0183\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000180_outfile_0180\"]'"}
      step_name:
        valueFrom: "mBackground_00000183"
      output_filenames: {default: ['mBackground_00000183_outfile_0183']}
    out: [out, err, output_files]

  mBackground_00000191:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000024/output_files
          - mProject_00000188/output_files
      command: {default: "wfbench --name mBackground_00000191 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000191_outfile_0191\": 21276596}' --input-files '[\"mProject_00000188_outfile_0188\", \"mBgModel_00000024_outfile_0024\"]'"}
      step_name:
        valueFrom: "mBackground_00000191"
      output_filenames: {default: ['mBackground_00000191_outfile_0191']}
    out: [out, err, output_files]

  mBackground_00000192:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000092/output_files
          - mProject_00000194/output_files
      command: {default: "wfbench --name mBackground_00000192 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000192_outfile_0192\": 21276596}' --input-files '[\"mBgModel_00000092_outfile_0092\", \"mProject_00000194_outfile_0194\"]'"}
      step_name:
        valueFrom: "mBackground_00000192"
      output_filenames: {default: ['mBackground_00000192_outfile_0192']}
    out: [out, err, output_files]

  mViewer_00000034:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000033/output_files
      command: {default: "wfbench --name mViewer_00000034 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000034_outfile_0034\": 21276596}' --input-files '[\"mAdd_00000033_outfile_0033\"]'"}
      step_name:
        valueFrom: "mViewer_00000034"
      output_filenames: {default: ['mViewer_00000034_outfile_0034']}
    out: [out, err, output_files]

  mViewer_00000103:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000033/output_files
          - mAdd_00000067/output_files
          - mAdd_00000101/output_files
          - mAdd_00000124/output_files
          - mAdd_00000158/output_files
      command: {default: "wfbench --name mViewer_00000103 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000103_outfile_0103\": 21276596}' --input-files '[\"mAdd_00000158_outfile_0158\", \"mAdd_00000101_outfile_0101\", \"mAdd_00000124_outfile_0124\", \"mAdd_00000067_outfile_0067\", \"mAdd_00000033_outfile_0033\"]'"}
      step_name:
        valueFrom: "mViewer_00000103"
      output_filenames: {default: ['mViewer_00000103_outfile_0103']}
    out: [out, err, output_files]

  mViewer_00000068:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000067/output_files
      command: {default: "wfbench --name mViewer_00000068 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000068_outfile_0068\": 21276596}' --input-files '[\"mAdd_00000067_outfile_0067\"]'"}
      step_name:
        valueFrom: "mViewer_00000068"
      output_filenames: {default: ['mViewer_00000068_outfile_0068']}
    out: [out, err, output_files]

  mViewer_00000102:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000101/output_files
      command: {default: "wfbench --name mViewer_00000102 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000102_outfile_0102\": 21276596}' --input-files '[\"mAdd_00000101_outfile_0101\"]'"}
      step_name:
        valueFrom: "mViewer_00000102"
      output_filenames: {default: ['mViewer_00000102_outfile_0102']}
    out: [out, err, output_files]

  mViewer_00000107:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000124/output_files
      command: {default: "wfbench --name mViewer_00000107 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000107_outfile_0107\": 21276596}' --input-files '[\"mAdd_00000124_outfile_0124\"]'"}
      step_name:
        valueFrom: "mViewer_00000107"
      output_filenames: {default: ['mViewer_00000107_outfile_0107']}
    out: [out, err, output_files]

  mViewer_00000141:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000158/output_files
      command: {default: "wfbench --name mViewer_00000141 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000141_outfile_0141\": 21276596}' --input-files '[\"mAdd_00000158_outfile_0158\"]'"}
      step_name:
        valueFrom: "mViewer_00000141"
      output_filenames: {default: ['mViewer_00000141_outfile_0141']}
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
          - mProject_00000035/output_files
          - mProject_00000036/output_files
          - mProject_00000037/output_files
          - mProject_00000038/output_files
          - mProject_00000039/output_files
          - mProject_00000040/output_files
          - mProject_00000041/output_files
          - mProject_00000069/output_files
          - mProject_00000070/output_files
          - mProject_00000071/output_files
          - mProject_00000072/output_files
          - mProject_00000073/output_files
          - mProject_00000074/output_files
          - mProject_00000075/output_files
          - mProject_00000105/output_files
          - mProject_00000110/output_files
          - mProject_00000114/output_files
          - mProject_00000121/output_files
          - mProject_00000130/output_files
          - mProject_00000133/output_files
          - mProject_00000136/output_files
          - mProject_00000139/output_files
          - mProject_00000144/output_files
          - mProject_00000148/output_files
          - mProject_00000155/output_files
          - mProject_00000164/output_files
          - mProject_00000167/output_files
          - mProject_00000170/output_files
          - mProject_00000175/output_files
          - mProject_00000179/output_files
          - mProject_00000180/output_files
          - mProject_00000188/output_files
          - mProject_00000194/output_files
          - mDiffFit_00000008/output_files
          - mDiffFit_00000009/output_files
          - mDiffFit_00000010/output_files
          - mDiffFit_00000011/output_files
          - mDiffFit_00000012/output_files
          - mDiffFit_00000013/output_files
          - mDiffFit_00000014/output_files
          - mDiffFit_00000015/output_files
          - mDiffFit_00000016/output_files
          - mDiffFit_00000190/output_files
          - mDiffFit_00000017/output_files
          - mDiffFit_00000018/output_files
          - mDiffFit_00000019/output_files
          - mDiffFit_00000020/output_files
          - mDiffFit_00000189/output_files
          - mDiffFit_00000021/output_files
          - mDiffFit_00000022/output_files
          - mDiffFit_00000187/output_files
          - mDiffFit_00000042/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000046/output_files
          - mDiffFit_00000047/output_files
          - mDiffFit_00000048/output_files
          - mDiffFit_00000049/output_files
          - mDiffFit_00000050/output_files
          - mDiffFit_00000051/output_files
          - mDiffFit_00000052/output_files
          - mDiffFit_00000053/output_files
          - mDiffFit_00000054/output_files
          - mDiffFit_00000055/output_files
          - mDiffFit_00000056/output_files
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
          - mDiffFit_00000176/output_files
          - mDiffFit_00000182/output_files
          - mDiffFit_00000186/output_files
          - mDiffFit_00000193/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000172/output_files
          - mDiffFit_00000177/output_files
          - mDiffFit_00000184/output_files
          - mDiffFit_00000195/output_files
          - mDiffFit_00000104/output_files
          - mDiffFit_00000111/output_files
          - mDiffFit_00000132/output_files
          - mDiffFit_00000134/output_files
          - mDiffFit_00000112/output_files
          - mDiffFit_00000129/output_files
          - mDiffFit_00000118/output_files
          - mDiffFit_00000116/output_files
          - mDiffFit_00000109/output_files
          - mDiffFit_00000106/output_files
          - mDiffFit_00000125/output_files
          - mDiffFit_00000122/output_files
          - mDiffFit_00000126/output_files
          - mDiffFit_00000131/output_files
          - mDiffFit_00000117/output_files
          - mDiffFit_00000138/output_files
          - mDiffFit_00000145/output_files
          - mDiffFit_00000166/output_files
          - mDiffFit_00000168/output_files
          - mDiffFit_00000146/output_files
          - mDiffFit_00000163/output_files
          - mDiffFit_00000152/output_files
          - mDiffFit_00000150/output_files
          - mDiffFit_00000143/output_files
          - mDiffFit_00000140/output_files
          - mDiffFit_00000159/output_files
          - mDiffFit_00000156/output_files
          - mDiffFit_00000160/output_files
          - mDiffFit_00000165/output_files
          - mDiffFit_00000151/output_files
          - mDiffFit_00000185/output_files
          - mDiffFit_00000178/output_files
          - mDiffFit_00000181/output_files
          - mConcatFit_00000023/output_files
          - mImgtbl_00000032/output_files
          - mConcatFit_00000057/output_files
          - mImgtbl_00000066/output_files
          - mConcatFit_00000091/output_files
          - mImgtbl_00000100/output_files
          - mConcatFit_00000113/output_files
          - mImgtbl_00000119/output_files
          - mConcatFit_00000147/output_files
          - mImgtbl_00000153/output_files
          - mAdd_00000033/output_files
          - mAdd_00000067/output_files
          - mAdd_00000101/output_files
          - mAdd_00000124/output_files
          - mAdd_00000158/output_files
          - mBgModel_00000024/output_files
          - mBgModel_00000058/output_files
          - mBgModel_00000092/output_files
          - mBgModel_00000128/output_files
          - mBgModel_00000162/output_files
          - mBackground_00000025/output_files
          - mBackground_00000026/output_files
          - mBackground_00000027/output_files
          - mBackground_00000028/output_files
          - mBackground_00000029/output_files
          - mBackground_00000030/output_files
          - mBackground_00000031/output_files
          - mBackground_00000059/output_files
          - mBackground_00000060/output_files
          - mBackground_00000061/output_files
          - mBackground_00000062/output_files
          - mBackground_00000063/output_files
          - mBackground_00000064/output_files
          - mBackground_00000065/output_files
          - mBackground_00000093/output_files
          - mBackground_00000094/output_files
          - mBackground_00000095/output_files
          - mBackground_00000096/output_files
          - mBackground_00000097/output_files
          - mBackground_00000098/output_files
          - mBackground_00000099/output_files
          - mBackground_00000137/output_files
          - mBackground_00000127/output_files
          - mBackground_00000108/output_files
          - mBackground_00000115/output_files
          - mBackground_00000120/output_files
          - mBackground_00000123/output_files
          - mBackground_00000135/output_files
          - mBackground_00000171/output_files
          - mBackground_00000161/output_files
          - mBackground_00000142/output_files
          - mBackground_00000149/output_files
          - mBackground_00000154/output_files
          - mBackground_00000157/output_files
          - mBackground_00000169/output_files
          - mBackground_00000174/output_files
          - mBackground_00000173/output_files
          - mBackground_00000183/output_files
          - mBackground_00000191/output_files
          - mBackground_00000192/output_files
          - mViewer_00000034/output_files
          - mViewer_00000103/output_files
          - mViewer_00000068/output_files
          - mViewer_00000102/output_files
          - mViewer_00000107/output_files
          - mViewer_00000141/output_files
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
          - mProject_00000035/out
          - mProject_00000035/err
          - mProject_00000036/out
          - mProject_00000036/err
          - mProject_00000037/out
          - mProject_00000037/err
          - mProject_00000038/out
          - mProject_00000038/err
          - mProject_00000039/out
          - mProject_00000039/err
          - mProject_00000040/out
          - mProject_00000040/err
          - mProject_00000041/out
          - mProject_00000041/err
          - mProject_00000069/out
          - mProject_00000069/err
          - mProject_00000070/out
          - mProject_00000070/err
          - mProject_00000071/out
          - mProject_00000071/err
          - mProject_00000072/out
          - mProject_00000072/err
          - mProject_00000073/out
          - mProject_00000073/err
          - mProject_00000074/out
          - mProject_00000074/err
          - mProject_00000075/out
          - mProject_00000075/err
          - mProject_00000105/out
          - mProject_00000105/err
          - mProject_00000110/out
          - mProject_00000110/err
          - mProject_00000114/out
          - mProject_00000114/err
          - mProject_00000121/out
          - mProject_00000121/err
          - mProject_00000130/out
          - mProject_00000130/err
          - mProject_00000133/out
          - mProject_00000133/err
          - mProject_00000136/out
          - mProject_00000136/err
          - mProject_00000139/out
          - mProject_00000139/err
          - mProject_00000144/out
          - mProject_00000144/err
          - mProject_00000148/out
          - mProject_00000148/err
          - mProject_00000155/out
          - mProject_00000155/err
          - mProject_00000164/out
          - mProject_00000164/err
          - mProject_00000167/out
          - mProject_00000167/err
          - mProject_00000170/out
          - mProject_00000170/err
          - mProject_00000175/out
          - mProject_00000175/err
          - mProject_00000179/out
          - mProject_00000179/err
          - mProject_00000180/out
          - mProject_00000180/err
          - mProject_00000188/out
          - mProject_00000188/err
          - mProject_00000194/out
          - mProject_00000194/err
          - mDiffFit_00000008/out
          - mDiffFit_00000008/err
          - mDiffFit_00000009/out
          - mDiffFit_00000009/err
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
          - mDiffFit_00000190/out
          - mDiffFit_00000190/err
          - mDiffFit_00000017/out
          - mDiffFit_00000017/err
          - mDiffFit_00000018/out
          - mDiffFit_00000018/err
          - mDiffFit_00000019/out
          - mDiffFit_00000019/err
          - mDiffFit_00000020/out
          - mDiffFit_00000020/err
          - mDiffFit_00000189/out
          - mDiffFit_00000189/err
          - mDiffFit_00000021/out
          - mDiffFit_00000021/err
          - mDiffFit_00000022/out
          - mDiffFit_00000022/err
          - mDiffFit_00000187/out
          - mDiffFit_00000187/err
          - mDiffFit_00000042/out
          - mDiffFit_00000042/err
          - mDiffFit_00000043/out
          - mDiffFit_00000043/err
          - mDiffFit_00000044/out
          - mDiffFit_00000044/err
          - mDiffFit_00000045/out
          - mDiffFit_00000045/err
          - mDiffFit_00000046/out
          - mDiffFit_00000046/err
          - mDiffFit_00000047/out
          - mDiffFit_00000047/err
          - mDiffFit_00000048/out
          - mDiffFit_00000048/err
          - mDiffFit_00000049/out
          - mDiffFit_00000049/err
          - mDiffFit_00000050/out
          - mDiffFit_00000050/err
          - mDiffFit_00000051/out
          - mDiffFit_00000051/err
          - mDiffFit_00000052/out
          - mDiffFit_00000052/err
          - mDiffFit_00000053/out
          - mDiffFit_00000053/err
          - mDiffFit_00000054/out
          - mDiffFit_00000054/err
          - mDiffFit_00000055/out
          - mDiffFit_00000055/err
          - mDiffFit_00000056/out
          - mDiffFit_00000056/err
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
          - mDiffFit_00000176/out
          - mDiffFit_00000176/err
          - mDiffFit_00000182/out
          - mDiffFit_00000182/err
          - mDiffFit_00000186/out
          - mDiffFit_00000186/err
          - mDiffFit_00000193/out
          - mDiffFit_00000193/err
          - mDiffFit_00000090/out
          - mDiffFit_00000090/err
          - mDiffFit_00000172/out
          - mDiffFit_00000172/err
          - mDiffFit_00000177/out
          - mDiffFit_00000177/err
          - mDiffFit_00000184/out
          - mDiffFit_00000184/err
          - mDiffFit_00000195/out
          - mDiffFit_00000195/err
          - mDiffFit_00000104/out
          - mDiffFit_00000104/err
          - mDiffFit_00000111/out
          - mDiffFit_00000111/err
          - mDiffFit_00000132/out
          - mDiffFit_00000132/err
          - mDiffFit_00000134/out
          - mDiffFit_00000134/err
          - mDiffFit_00000112/out
          - mDiffFit_00000112/err
          - mDiffFit_00000129/out
          - mDiffFit_00000129/err
          - mDiffFit_00000118/out
          - mDiffFit_00000118/err
          - mDiffFit_00000116/out
          - mDiffFit_00000116/err
          - mDiffFit_00000109/out
          - mDiffFit_00000109/err
          - mDiffFit_00000106/out
          - mDiffFit_00000106/err
          - mDiffFit_00000125/out
          - mDiffFit_00000125/err
          - mDiffFit_00000122/out
          - mDiffFit_00000122/err
          - mDiffFit_00000126/out
          - mDiffFit_00000126/err
          - mDiffFit_00000131/out
          - mDiffFit_00000131/err
          - mDiffFit_00000117/out
          - mDiffFit_00000117/err
          - mDiffFit_00000138/out
          - mDiffFit_00000138/err
          - mDiffFit_00000145/out
          - mDiffFit_00000145/err
          - mDiffFit_00000166/out
          - mDiffFit_00000166/err
          - mDiffFit_00000168/out
          - mDiffFit_00000168/err
          - mDiffFit_00000146/out
          - mDiffFit_00000146/err
          - mDiffFit_00000163/out
          - mDiffFit_00000163/err
          - mDiffFit_00000152/out
          - mDiffFit_00000152/err
          - mDiffFit_00000150/out
          - mDiffFit_00000150/err
          - mDiffFit_00000143/out
          - mDiffFit_00000143/err
          - mDiffFit_00000140/out
          - mDiffFit_00000140/err
          - mDiffFit_00000159/out
          - mDiffFit_00000159/err
          - mDiffFit_00000156/out
          - mDiffFit_00000156/err
          - mDiffFit_00000160/out
          - mDiffFit_00000160/err
          - mDiffFit_00000165/out
          - mDiffFit_00000165/err
          - mDiffFit_00000151/out
          - mDiffFit_00000151/err
          - mDiffFit_00000185/out
          - mDiffFit_00000185/err
          - mDiffFit_00000178/out
          - mDiffFit_00000178/err
          - mDiffFit_00000181/out
          - mDiffFit_00000181/err
          - mConcatFit_00000023/out
          - mConcatFit_00000023/err
          - mImgtbl_00000032/out
          - mImgtbl_00000032/err
          - mConcatFit_00000057/out
          - mConcatFit_00000057/err
          - mImgtbl_00000066/out
          - mImgtbl_00000066/err
          - mConcatFit_00000091/out
          - mConcatFit_00000091/err
          - mImgtbl_00000100/out
          - mImgtbl_00000100/err
          - mConcatFit_00000113/out
          - mConcatFit_00000113/err
          - mImgtbl_00000119/out
          - mImgtbl_00000119/err
          - mConcatFit_00000147/out
          - mConcatFit_00000147/err
          - mImgtbl_00000153/out
          - mImgtbl_00000153/err
          - mAdd_00000033/out
          - mAdd_00000033/err
          - mAdd_00000067/out
          - mAdd_00000067/err
          - mAdd_00000101/out
          - mAdd_00000101/err
          - mAdd_00000124/out
          - mAdd_00000124/err
          - mAdd_00000158/out
          - mAdd_00000158/err
          - mBgModel_00000024/out
          - mBgModel_00000024/err
          - mBgModel_00000058/out
          - mBgModel_00000058/err
          - mBgModel_00000092/out
          - mBgModel_00000092/err
          - mBgModel_00000128/out
          - mBgModel_00000128/err
          - mBgModel_00000162/out
          - mBgModel_00000162/err
          - mBackground_00000025/out
          - mBackground_00000025/err
          - mBackground_00000026/out
          - mBackground_00000026/err
          - mBackground_00000027/out
          - mBackground_00000027/err
          - mBackground_00000028/out
          - mBackground_00000028/err
          - mBackground_00000029/out
          - mBackground_00000029/err
          - mBackground_00000030/out
          - mBackground_00000030/err
          - mBackground_00000031/out
          - mBackground_00000031/err
          - mBackground_00000059/out
          - mBackground_00000059/err
          - mBackground_00000060/out
          - mBackground_00000060/err
          - mBackground_00000061/out
          - mBackground_00000061/err
          - mBackground_00000062/out
          - mBackground_00000062/err
          - mBackground_00000063/out
          - mBackground_00000063/err
          - mBackground_00000064/out
          - mBackground_00000064/err
          - mBackground_00000065/out
          - mBackground_00000065/err
          - mBackground_00000093/out
          - mBackground_00000093/err
          - mBackground_00000094/out
          - mBackground_00000094/err
          - mBackground_00000095/out
          - mBackground_00000095/err
          - mBackground_00000096/out
          - mBackground_00000096/err
          - mBackground_00000097/out
          - mBackground_00000097/err
          - mBackground_00000098/out
          - mBackground_00000098/err
          - mBackground_00000099/out
          - mBackground_00000099/err
          - mBackground_00000137/out
          - mBackground_00000137/err
          - mBackground_00000127/out
          - mBackground_00000127/err
          - mBackground_00000108/out
          - mBackground_00000108/err
          - mBackground_00000115/out
          - mBackground_00000115/err
          - mBackground_00000120/out
          - mBackground_00000120/err
          - mBackground_00000123/out
          - mBackground_00000123/err
          - mBackground_00000135/out
          - mBackground_00000135/err
          - mBackground_00000171/out
          - mBackground_00000171/err
          - mBackground_00000161/out
          - mBackground_00000161/err
          - mBackground_00000142/out
          - mBackground_00000142/err
          - mBackground_00000149/out
          - mBackground_00000149/err
          - mBackground_00000154/out
          - mBackground_00000154/err
          - mBackground_00000157/out
          - mBackground_00000157/err
          - mBackground_00000169/out
          - mBackground_00000169/err
          - mBackground_00000174/out
          - mBackground_00000174/err
          - mBackground_00000173/out
          - mBackground_00000173/err
          - mBackground_00000183/out
          - mBackground_00000183/err
          - mBackground_00000191/out
          - mBackground_00000191/err
          - mBackground_00000192/out
          - mBackground_00000192/err
          - mViewer_00000034/out
          - mViewer_00000034/err
          - mViewer_00000103/out
          - mViewer_00000103/err
          - mViewer_00000068/out
          - mViewer_00000068/err
          - mViewer_00000102/out
          - mViewer_00000102/err
          - mViewer_00000107/out
          - mViewer_00000107/err
          - mViewer_00000141/out
          - mViewer_00000141/err
    out: [out]
id: main
