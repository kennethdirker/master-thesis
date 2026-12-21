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
  mProject_00000020_input:
    type: File[]
  mProject_00000021_input:
    type: File[]
  mProject_00000022_input:
    type: File[]
  mProject_00000023_input:
    type: File[]
  mProject_00000039_input:
    type: File[]
  mProject_00000040_input:
    type: File[]
  mProject_00000041_input:
    type: File[]
  mProject_00000042_input:
    type: File[]
  mProject_00000060_input:
    type: File[]
  mProject_00000066_input:
    type: File[]
  mProject_00000069_input:
    type: File[]
  mProject_00000076_input:
    type: File[]
  mProject_00000079_input:
    type: File[]
  mProject_00000082_input:
    type: File[]
  mProject_00000087_input:
    type: File[]
  mProject_00000093_input:
    type: File[]
  mProject_00000094_input:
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
      command: {default: "wfbench --name mProject_00000001 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000001_outfile_0001\": 84745763}' --input-files '[\"workflow_infile_0001\"]'"}
      step_name:
        valueFrom: "mProject_00000001"
      output_filenames: {default: ['mProject_00000001_outfile_0001']}
    out: [out, err, output_files]

  mProject_00000002:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000002_input
      command: {default: "wfbench --name mProject_00000002 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000002_outfile_0002\": 84745763}' --input-files '[\"workflow_infile_0002\"]'"}
      step_name:
        valueFrom: "mProject_00000002"
      output_filenames: {default: ['mProject_00000002_outfile_0002']}
    out: [out, err, output_files]

  mProject_00000003:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000003_input
      command: {default: "wfbench --name mProject_00000003 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000003_outfile_0003\": 84745763}' --input-files '[\"workflow_infile_0003\"]'"}
      step_name:
        valueFrom: "mProject_00000003"
      output_filenames: {default: ['mProject_00000003_outfile_0003']}
    out: [out, err, output_files]

  mProject_00000004:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000004_input
      command: {default: "wfbench --name mProject_00000004 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000004_outfile_0004\": 84745763}' --input-files '[\"workflow_infile_0004\"]'"}
      step_name:
        valueFrom: "mProject_00000004"
      output_filenames: {default: ['mProject_00000004_outfile_0004']}
    out: [out, err, output_files]

  mProject_00000020:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000020_input
      command: {default: "wfbench --name mProject_00000020 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000020_outfile_0020\": 84745763}' --input-files '[\"workflow_infile_0005\"]'"}
      step_name:
        valueFrom: "mProject_00000020"
      output_filenames: {default: ['mProject_00000020_outfile_0020']}
    out: [out, err, output_files]

  mProject_00000021:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000021_input
      command: {default: "wfbench --name mProject_00000021 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000021_outfile_0021\": 84745763}' --input-files '[\"workflow_infile_0006\"]'"}
      step_name:
        valueFrom: "mProject_00000021"
      output_filenames: {default: ['mProject_00000021_outfile_0021']}
    out: [out, err, output_files]

  mProject_00000022:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000022_input
      command: {default: "wfbench --name mProject_00000022 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000022_outfile_0022\": 84745763}' --input-files '[\"workflow_infile_0007\"]'"}
      step_name:
        valueFrom: "mProject_00000022"
      output_filenames: {default: ['mProject_00000022_outfile_0022']}
    out: [out, err, output_files]

  mProject_00000023:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000023_input
      command: {default: "wfbench --name mProject_00000023 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000023_outfile_0023\": 84745763}' --input-files '[\"workflow_infile_0008\"]'"}
      step_name:
        valueFrom: "mProject_00000023"
      output_filenames: {default: ['mProject_00000023_outfile_0023']}
    out: [out, err, output_files]

  mProject_00000039:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000039_input
      command: {default: "wfbench --name mProject_00000039 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000039_outfile_0039\": 84745763}' --input-files '[\"workflow_infile_0009\"]'"}
      step_name:
        valueFrom: "mProject_00000039"
      output_filenames: {default: ['mProject_00000039_outfile_0039']}
    out: [out, err, output_files]

  mProject_00000040:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000040_input
      command: {default: "wfbench --name mProject_00000040 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000040_outfile_0040\": 84745763}' --input-files '[\"workflow_infile_0010\"]'"}
      step_name:
        valueFrom: "mProject_00000040"
      output_filenames: {default: ['mProject_00000040_outfile_0040']}
    out: [out, err, output_files]

  mProject_00000041:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000041_input
      command: {default: "wfbench --name mProject_00000041 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000041_outfile_0041\": 84745763}' --input-files '[\"workflow_infile_0011\"]'"}
      step_name:
        valueFrom: "mProject_00000041"
      output_filenames: {default: ['mProject_00000041_outfile_0041']}
    out: [out, err, output_files]

  mProject_00000042:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000042_input
      command: {default: "wfbench --name mProject_00000042 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000042_outfile_0042\": 84745763}' --input-files '[\"workflow_infile_0012\"]'"}
      step_name:
        valueFrom: "mProject_00000042"
      output_filenames: {default: ['mProject_00000042_outfile_0042']}
    out: [out, err, output_files]

  mProject_00000060:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000060_input
      command: {default: "wfbench --name mProject_00000060 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000060_outfile_0060\": 84745763}' --input-files '[\"workflow_infile_0013\"]'"}
      step_name:
        valueFrom: "mProject_00000060"
      output_filenames: {default: ['mProject_00000060_outfile_0060']}
    out: [out, err, output_files]

  mProject_00000066:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000066_input
      command: {default: "wfbench --name mProject_00000066 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000066_outfile_0066\": 84745763}' --input-files '[\"workflow_infile_0014\"]'"}
      step_name:
        valueFrom: "mProject_00000066"
      output_filenames: {default: ['mProject_00000066_outfile_0066']}
    out: [out, err, output_files]

  mProject_00000069:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000069_input
      command: {default: "wfbench --name mProject_00000069 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000069_outfile_0069\": 84745763}' --input-files '[\"workflow_infile_0015\"]'"}
      step_name:
        valueFrom: "mProject_00000069"
      output_filenames: {default: ['mProject_00000069_outfile_0069']}
    out: [out, err, output_files]

  mProject_00000076:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000076_input
      command: {default: "wfbench --name mProject_00000076 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000076_outfile_0076\": 84745763}' --input-files '[\"workflow_infile_0016\"]'"}
      step_name:
        valueFrom: "mProject_00000076"
      output_filenames: {default: ['mProject_00000076_outfile_0076']}
    out: [out, err, output_files]

  mProject_00000079:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000079_input
      command: {default: "wfbench --name mProject_00000079 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000079_outfile_0079\": 84745763}' --input-files '[\"workflow_infile_0017\"]'"}
      step_name:
        valueFrom: "mProject_00000079"
      output_filenames: {default: ['mProject_00000079_outfile_0079']}
    out: [out, err, output_files]

  mProject_00000082:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000082_input
      command: {default: "wfbench --name mProject_00000082 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000082_outfile_0082\": 84745763}' --input-files '[\"workflow_infile_0018\"]'"}
      step_name:
        valueFrom: "mProject_00000082"
      output_filenames: {default: ['mProject_00000082_outfile_0082']}
    out: [out, err, output_files]

  mProject_00000087:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000087_input
      command: {default: "wfbench --name mProject_00000087 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000087_outfile_0087\": 84745763}' --input-files '[\"workflow_infile_0019\"]'"}
      step_name:
        valueFrom: "mProject_00000087"
      output_filenames: {default: ['mProject_00000087_outfile_0087']}
    out: [out, err, output_files]

  mProject_00000093:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000093_input
      command: {default: "wfbench --name mProject_00000093 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000093_outfile_0093\": 84745763}' --input-files '[\"workflow_infile_0020\"]'"}
      step_name:
        valueFrom: "mProject_00000093"
      output_filenames: {default: ['mProject_00000093_outfile_0093']}
    out: [out, err, output_files]

  mProject_00000094:
    run: clt/shell.cwl
    in:
      input_files: mProject_00000094_input
      command: {default: "wfbench --name mProject_00000094 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mProject_00000094_outfile_0094\": 84745763}' --input-files '[\"workflow_infile_0021\"]'"}
      step_name:
        valueFrom: "mProject_00000094"
      output_filenames: {default: ['mProject_00000094_outfile_0094']}
    out: [out, err, output_files]

  mDiffFit_00000005:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000002/output_files
      command: {default: "wfbench --name mDiffFit_00000005 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000005_outfile_0005\": 84745763}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000005"
      output_filenames: {default: ['mDiffFit_00000005_outfile_0005']}
    out: [out, err, output_files]

  mDiffFit_00000006:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000006 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000006_outfile_0006\": 84745763}' --input-files '[\"mProject_00000001_outfile_0001\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000006"
      output_filenames: {default: ['mDiffFit_00000006_outfile_0006']}
    out: [out, err, output_files]

  mDiffFit_00000007:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mProject_00000004/output_files
          - mProject_00000093/output_files
      command: {default: "wfbench --name mDiffFit_00000007 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000007_outfile_0007\": 84745763}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000001_outfile_0001\", \"mProject_00000093_outfile_0093\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000007"
      output_filenames: {default: ['mDiffFit_00000007_outfile_0007']}
    out: [out, err, output_files]

  mDiffFit_00000008:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000003/output_files
      command: {default: "wfbench --name mDiffFit_00000008 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000008_outfile_0008\": 84745763}' --input-files '[\"mProject_00000003_outfile_0003\", \"mProject_00000002_outfile_0002\"]'"}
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
          - mProject_00000002/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000009 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000009_outfile_0009\": 84745763}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000009"
      output_filenames: {default: ['mDiffFit_00000009_outfile_0009']}
    out: [out, err, output_files]

  mDiffFit_00000090:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mProject_00000093/output_files
      command: {default: "wfbench --name mDiffFit_00000090 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000090_outfile_0090\": 84745763}' --input-files '[\"mProject_00000093_outfile_0093\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000090"
      output_filenames: {default: ['mDiffFit_00000090_outfile_0090']}
    out: [out, err, output_files]

  mDiffFit_00000010:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000004/output_files
      command: {default: "wfbench --name mDiffFit_00000010 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000010_outfile_0010\": 84745763}' --input-files '[\"mProject_00000004_outfile_0004\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000010"
      output_filenames: {default: ['mDiffFit_00000010_outfile_0010']}
    out: [out, err, output_files]

  mDiffFit_00000092:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mProject_00000093/output_files
      command: {default: "wfbench --name mDiffFit_00000092 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000092_outfile_0092\": 84745763}' --input-files '[\"mProject_00000093_outfile_0093\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000092"
      output_filenames: {default: ['mDiffFit_00000092_outfile_0092']}
    out: [out, err, output_files]

  mDiffFit_00000024:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000020/output_files
          - mProject_00000021/output_files
          - mProject_00000087/output_files
      command: {default: "wfbench --name mDiffFit_00000024 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000024_outfile_0024\": 84745763}' --input-files '[\"mProject_00000087_outfile_0087\", \"mProject_00000021_outfile_0021\", \"mProject_00000020_outfile_0020\"]'"}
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
          - mProject_00000020/output_files
          - mProject_00000022/output_files
          - mProject_00000079/output_files
      command: {default: "wfbench --name mDiffFit_00000025 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000025_outfile_0025\": 84745763}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000079_outfile_0079\", \"mProject_00000020_outfile_0020\"]'"}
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
          - mProject_00000020/output_files
          - mProject_00000023/output_files
      command: {default: "wfbench --name mDiffFit_00000026 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000026_outfile_0026\": 84745763}' --input-files '[\"mProject_00000023_outfile_0023\", \"mProject_00000020_outfile_0020\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000026"
      output_filenames: {default: ['mDiffFit_00000026_outfile_0026']}
    out: [out, err, output_files]

  mDiffFit_00000095:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000020/output_files
          - mProject_00000079/output_files
          - mProject_00000094/output_files
      command: {default: "wfbench --name mDiffFit_00000095 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000095_outfile_0095\": 84745763}' --input-files '[\"mProject_00000094_outfile_0094\", \"mProject_00000079_outfile_0079\", \"mProject_00000020_outfile_0020\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000095"
      output_filenames: {default: ['mDiffFit_00000095_outfile_0095']}
    out: [out, err, output_files]

  mDiffFit_00000027:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000021/output_files
          - mProject_00000022/output_files
      command: {default: "wfbench --name mDiffFit_00000027 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000027_outfile_0027\": 84745763}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000021_outfile_0021\"]'"}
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
          - mProject_00000021/output_files
          - mProject_00000023/output_files
      command: {default: "wfbench --name mDiffFit_00000028 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000028_outfile_0028\": 84745763}' --input-files '[\"mProject_00000023_outfile_0023\", \"mProject_00000021_outfile_0021\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000028"
      output_filenames: {default: ['mDiffFit_00000028_outfile_0028']}
    out: [out, err, output_files]

  mDiffFit_00000080:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000021/output_files
          - mProject_00000079/output_files
          - mProject_00000087/output_files
      command: {default: "wfbench --name mDiffFit_00000080 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000080_outfile_0080\": 84745763}' --input-files '[\"mProject_00000087_outfile_0087\", \"mProject_00000021_outfile_0021\", \"mProject_00000079_outfile_0079\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000080"
      output_filenames: {default: ['mDiffFit_00000080_outfile_0080']}
    out: [out, err, output_files]

  mDiffFit_00000096:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000021/output_files
          - mProject_00000094/output_files
      command: {default: "wfbench --name mDiffFit_00000096 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000096_outfile_0096\": 84745763}' --input-files '[\"mProject_00000094_outfile_0094\", \"mProject_00000021_outfile_0021\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000096"
      output_filenames: {default: ['mDiffFit_00000096_outfile_0096']}
    out: [out, err, output_files]

  mDiffFit_00000029:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000022/output_files
          - mProject_00000023/output_files
          - mProject_00000094/output_files
      command: {default: "wfbench --name mDiffFit_00000029 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000029_outfile_0029\": 84745763}' --input-files '[\"mProject_00000022_outfile_0022\", \"mProject_00000023_outfile_0023\", \"mProject_00000094_outfile_0094\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000029"
      output_filenames: {default: ['mDiffFit_00000029_outfile_0029']}
    out: [out, err, output_files]

  mDiffFit_00000089:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000022/output_files
          - mProject_00000087/output_files
          - mProject_00000094/output_files
      command: {default: "wfbench --name mDiffFit_00000089 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000089_outfile_0089\": 84745763}' --input-files '[\"mProject_00000087_outfile_0087\", \"mProject_00000022_outfile_0022\", \"mProject_00000094_outfile_0094\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000089"
      output_filenames: {default: ['mDiffFit_00000089_outfile_0089']}
    out: [out, err, output_files]

  mDiffFit_00000078:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000023/output_files
          - mProject_00000079/output_files
      command: {default: "wfbench --name mDiffFit_00000078 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000078_outfile_0078\": 84745763}' --input-files '[\"mProject_00000023_outfile_0023\", \"mProject_00000079_outfile_0079\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000078"
      output_filenames: {default: ['mDiffFit_00000078_outfile_0078']}
    out: [out, err, output_files]

  mDiffFit_00000088:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000023/output_files
          - mProject_00000087/output_files
      command: {default: "wfbench --name mDiffFit_00000088 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000088_outfile_0088\": 84745763}' --input-files '[\"mProject_00000087_outfile_0087\", \"mProject_00000023_outfile_0023\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000088"
      output_filenames: {default: ['mDiffFit_00000088_outfile_0088']}
    out: [out, err, output_files]

  mDiffFit_00000043:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000039/output_files
          - mProject_00000040/output_files
      command: {default: "wfbench --name mDiffFit_00000043 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000043_outfile_0043\": 84745763}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000040_outfile_0040\"]'"}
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
          - mProject_00000039/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000044 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000044_outfile_0044\": 84745763}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000041_outfile_0041\"]'"}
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
          - mProject_00000039/output_files
          - mProject_00000042/output_files
          - mProject_00000082/output_files
      command: {default: "wfbench --name mDiffFit_00000045 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000045_outfile_0045\": 84745763}' --input-files '[\"mProject_00000039_outfile_0039\", \"mProject_00000082_outfile_0082\", \"mProject_00000042_outfile_0042\"]'"}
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
          - mProject_00000040/output_files
          - mProject_00000041/output_files
      command: {default: "wfbench --name mDiffFit_00000046 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000046_outfile_0046\": 84745763}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000040_outfile_0040\"]'"}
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
          - mProject_00000040/output_files
          - mProject_00000042/output_files
      command: {default: "wfbench --name mDiffFit_00000047 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000047_outfile_0047\": 84745763}' --input-files '[\"mProject_00000040_outfile_0040\", \"mProject_00000042_outfile_0042\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000047"
      output_filenames: {default: ['mDiffFit_00000047_outfile_0047']}
    out: [out, err, output_files]

  mDiffFit_00000085:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000040/output_files
          - mProject_00000082/output_files
      command: {default: "wfbench --name mDiffFit_00000085 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000085_outfile_0085\": 84745763}' --input-files '[\"mProject_00000082_outfile_0082\", \"mProject_00000040_outfile_0040\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000085"
      output_filenames: {default: ['mDiffFit_00000085_outfile_0085']}
    out: [out, err, output_files]

  mDiffFit_00000048:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000041/output_files
          - mProject_00000042/output_files
      command: {default: "wfbench --name mDiffFit_00000048 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000048_outfile_0048\": 84745763}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000042_outfile_0042\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000048"
      output_filenames: {default: ['mDiffFit_00000048_outfile_0048']}
    out: [out, err, output_files]

  mDiffFit_00000084:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000041/output_files
          - mProject_00000082/output_files
      command: {default: "wfbench --name mDiffFit_00000084 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000084_outfile_0084\": 84745763}' --input-files '[\"mProject_00000041_outfile_0041\", \"mProject_00000082_outfile_0082\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000084"
      output_filenames: {default: ['mDiffFit_00000084_outfile_0084']}
    out: [out, err, output_files]

  mDiffFit_00000072:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mDiffFit_00000072 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000072_outfile_0072\": 84745763}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000060_outfile_0060\"]'"}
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
          - mProject_00000076/output_files
      command: {default: "wfbench --name mDiffFit_00000073 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000073_outfile_0073\": 84745763}' --input-files '[\"mProject_00000076_outfile_0076\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000073"
      output_filenames: {default: ['mDiffFit_00000073_outfile_0073']}
    out: [out, err, output_files]

  mDiffFit_00000065:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mProject_00000069/output_files
      command: {default: "wfbench --name mDiffFit_00000065 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000065_outfile_0065\": 84745763}' --input-files '[\"mProject_00000060_outfile_0060\", \"mProject_00000069_outfile_0069\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000065"
      output_filenames: {default: ['mDiffFit_00000065_outfile_0065']}
    out: [out, err, output_files]

  mDiffFit_00000061:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000076/output_files
      command: {default: "wfbench --name mDiffFit_00000061 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000061_outfile_0061\": 84745763}' --input-files '[\"mProject_00000076_outfile_0076\", \"mProject_00000066_outfile_0066\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000061"
      output_filenames: {default: ['mDiffFit_00000061_outfile_0061']}
    out: [out, err, output_files]

  mDiffFit_00000063:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000066/output_files
          - mProject_00000069/output_files
      command: {default: "wfbench --name mDiffFit_00000063 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000063_outfile_0063\": 84745763}' --input-files '[\"mProject_00000066_outfile_0066\", \"mProject_00000069_outfile_0069\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000063"
      output_filenames: {default: ['mDiffFit_00000063_outfile_0063']}
    out: [out, err, output_files]

  mDiffFit_00000067:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000069/output_files
          - mProject_00000076/output_files
      command: {default: "wfbench --name mDiffFit_00000067 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mDiffFit_00000067_outfile_0067\": 84745763}' --input-files '[\"mProject_00000076_outfile_0076\", \"mProject_00000069_outfile_0069\"]'"}
      step_name:
        valueFrom: "mDiffFit_00000067"
      output_filenames: {default: ['mDiffFit_00000067_outfile_0067']}
    out: [out, err, output_files]

  mConcatFit_00000011:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000005/output_files
          - mDiffFit_00000006/output_files
          - mDiffFit_00000007/output_files
          - mDiffFit_00000008/output_files
          - mDiffFit_00000009/output_files
          - mDiffFit_00000010/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000092/output_files
      command: {default: "wfbench --name mConcatFit_00000011 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000011_outfile_0011\": 84745763}' --input-files '[\"mDiffFit_00000005_outfile_0005\", \"mDiffFit_00000008_outfile_0008\", \"mDiffFit_00000010_outfile_0010\", \"mDiffFit_00000090_outfile_0090\", \"mDiffFit_00000092_outfile_0092\", \"mDiffFit_00000009_outfile_0009\", \"mDiffFit_00000007_outfile_0007\", \"mDiffFit_00000006_outfile_0006\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000011"
      output_filenames: {default: ['mConcatFit_00000011_outfile_0011']}
    out: [out, err, output_files]

  mImgtbl_00000017:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000013/output_files
          - mBackground_00000014/output_files
          - mBackground_00000015/output_files
          - mBackground_00000016/output_files
          - mBackground_00000091/output_files
      command: {default: "wfbench --name mImgtbl_00000017 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000017_outfile_0017\": 84745763}' --input-files '[\"mBackground_00000015_outfile_0015\", \"mBackground_00000013_outfile_0013\", \"mBackground_00000091_outfile_0091\", \"mBackground_00000014_outfile_0014\", \"mBackground_00000016_outfile_0016\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000017"
      output_filenames: {default: ['mImgtbl_00000017_outfile_0017']}
    out: [out, err, output_files]

  mConcatFit_00000030:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000024/output_files
          - mDiffFit_00000025/output_files
          - mDiffFit_00000026/output_files
          - mDiffFit_00000027/output_files
          - mDiffFit_00000028/output_files
          - mDiffFit_00000029/output_files
          - mDiffFit_00000078/output_files
          - mDiffFit_00000080/output_files
          - mDiffFit_00000088/output_files
          - mDiffFit_00000089/output_files
          - mDiffFit_00000095/output_files
          - mDiffFit_00000096/output_files
      command: {default: "wfbench --name mConcatFit_00000030 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000030_outfile_0030\": 84745763}' --input-files '[\"mDiffFit_00000026_outfile_0026\", \"mDiffFit_00000028_outfile_0028\", \"mDiffFit_00000095_outfile_0095\", \"mDiffFit_00000027_outfile_0027\", \"mDiffFit_00000089_outfile_0089\", \"mDiffFit_00000096_outfile_0096\", \"mDiffFit_00000029_outfile_0029\", \"mDiffFit_00000024_outfile_0024\", \"mDiffFit_00000088_outfile_0088\", \"mDiffFit_00000080_outfile_0080\", \"mDiffFit_00000025_outfile_0025\", \"mDiffFit_00000078_outfile_0078\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000030"
      output_filenames: {default: ['mConcatFit_00000030_outfile_0030']}
    out: [out, err, output_files]

  mImgtbl_00000036:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000032/output_files
          - mBackground_00000033/output_files
          - mBackground_00000034/output_files
          - mBackground_00000035/output_files
          - mBackground_00000081/output_files
          - mBackground_00000086/output_files
          - mBackground_00000097/output_files
      command: {default: "wfbench --name mImgtbl_00000036 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000036_outfile_0036\": 84745763}' --input-files '[\"mBackground_00000097_outfile_0097\", \"mBackground_00000034_outfile_0034\", \"mBackground_00000086_outfile_0086\", \"mBackground_00000032_outfile_0032\", \"mBackground_00000033_outfile_0033\", \"mBackground_00000081_outfile_0081\", \"mBackground_00000035_outfile_0035\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000036"
      output_filenames: {default: ['mImgtbl_00000036_outfile_0036']}
    out: [out, err, output_files]

  mConcatFit_00000049:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000046/output_files
          - mDiffFit_00000047/output_files
          - mDiffFit_00000048/output_files
          - mDiffFit_00000084/output_files
          - mDiffFit_00000085/output_files
      command: {default: "wfbench --name mConcatFit_00000049 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000049_outfile_0049\": 84745763}' --input-files '[\"mDiffFit_00000084_outfile_0084\", \"mDiffFit_00000043_outfile_0043\", \"mDiffFit_00000085_outfile_0085\", \"mDiffFit_00000046_outfile_0046\", \"mDiffFit_00000044_outfile_0044\", \"mDiffFit_00000048_outfile_0048\", \"mDiffFit_00000045_outfile_0045\", \"mDiffFit_00000047_outfile_0047\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000049"
      output_filenames: {default: ['mConcatFit_00000049_outfile_0049']}
    out: [out, err, output_files]

  mImgtbl_00000055:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mBackground_00000083/output_files
      command: {default: "wfbench --name mImgtbl_00000055 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000055_outfile_0055\": 84745763}' --input-files '[\"mBackground_00000083_outfile_0083\", \"mBackground_00000051_outfile_0051\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000052_outfile_0052\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000055"
      output_filenames: {default: ['mImgtbl_00000055_outfile_0055']}
    out: [out, err, output_files]

  mConcatFit_00000071:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mDiffFit_00000061/output_files
          - mDiffFit_00000063/output_files
          - mDiffFit_00000065/output_files
          - mDiffFit_00000067/output_files
          - mDiffFit_00000072/output_files
          - mDiffFit_00000073/output_files
      command: {default: "wfbench --name mConcatFit_00000071 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mConcatFit_00000071_outfile_0071\": 84745763}' --input-files '[\"mDiffFit_00000061_outfile_0061\", \"mDiffFit_00000072_outfile_0072\", \"mDiffFit_00000065_outfile_0065\", \"mDiffFit_00000067_outfile_0067\", \"mDiffFit_00000063_outfile_0063\", \"mDiffFit_00000073_outfile_0073\"]'"}
      step_name:
        valueFrom: "mConcatFit_00000071"
      output_filenames: {default: ['mConcatFit_00000071_outfile_0071']}
    out: [out, err, output_files]

  mImgtbl_00000059:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000064/output_files
          - mBackground_00000068/output_files
          - mBackground_00000070/output_files
          - mBackground_00000075/output_files
      command: {default: "wfbench --name mImgtbl_00000059 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mImgtbl_00000059_outfile_0059\": 84745763}' --input-files '[\"mBackground_00000064_outfile_0064\", \"mBackground_00000070_outfile_0070\", \"mBackground_00000068_outfile_0068\", \"mBackground_00000075_outfile_0075\"]'"}
      step_name:
        valueFrom: "mImgtbl_00000059"
      output_filenames: {default: ['mImgtbl_00000059_outfile_0059']}
    out: [out, err, output_files]

  mAdd_00000018:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000013/output_files
          - mBackground_00000014/output_files
          - mBackground_00000015/output_files
          - mBackground_00000016/output_files
          - mImgtbl_00000017/output_files
          - mBackground_00000091/output_files
      command: {default: "wfbench --name mAdd_00000018 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000018_outfile_0018\": 84745763}' --input-files '[\"mBackground_00000015_outfile_0015\", \"mBackground_00000013_outfile_0013\", \"mBackground_00000091_outfile_0091\", \"mBackground_00000014_outfile_0014\", \"mBackground_00000016_outfile_0016\", \"mImgtbl_00000017_outfile_0017\"]'"}
      step_name:
        valueFrom: "mAdd_00000018"
      output_filenames: {default: ['mAdd_00000018_outfile_0018']}
    out: [out, err, output_files]

  mAdd_00000037:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000032/output_files
          - mBackground_00000033/output_files
          - mBackground_00000034/output_files
          - mBackground_00000035/output_files
          - mImgtbl_00000036/output_files
          - mBackground_00000081/output_files
          - mBackground_00000086/output_files
          - mBackground_00000097/output_files
      command: {default: "wfbench --name mAdd_00000037 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000037_outfile_0037\": 84745763}' --input-files '[\"mBackground_00000097_outfile_0097\", \"mImgtbl_00000036_outfile_0036\", \"mBackground_00000034_outfile_0034\", \"mBackground_00000086_outfile_0086\", \"mBackground_00000032_outfile_0032\", \"mBackground_00000033_outfile_0033\", \"mBackground_00000081_outfile_0081\", \"mBackground_00000035_outfile_0035\"]'"}
      step_name:
        valueFrom: "mAdd_00000037"
      output_filenames: {default: ['mAdd_00000037_outfile_0037']}
    out: [out, err, output_files]

  mAdd_00000056:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mImgtbl_00000055/output_files
          - mBackground_00000083/output_files
      command: {default: "wfbench --name mAdd_00000056 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000056_outfile_0056\": 84745763}' --input-files '[\"mBackground_00000083_outfile_0083\", \"mBackground_00000051_outfile_0051\", \"mImgtbl_00000055_outfile_0055\", \"mBackground_00000054_outfile_0054\", \"mBackground_00000053_outfile_0053\", \"mBackground_00000052_outfile_0052\"]'"}
      step_name:
        valueFrom: "mAdd_00000056"
      output_filenames: {default: ['mAdd_00000056_outfile_0056']}
    out: [out, err, output_files]

  mAdd_00000077:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mImgtbl_00000059/output_files
          - mBackground_00000064/output_files
          - mBackground_00000068/output_files
          - mBackground_00000070/output_files
          - mBackground_00000075/output_files
      command: {default: "wfbench --name mAdd_00000077 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mAdd_00000077_outfile_0077\": 84745763}' --input-files '[\"mBackground_00000070_outfile_0070\", \"mImgtbl_00000059_outfile_0059\", \"mBackground_00000068_outfile_0068\", \"mBackground_00000075_outfile_0075\", \"mBackground_00000064_outfile_0064\"]'"}
      step_name:
        valueFrom: "mAdd_00000077"
      output_filenames: {default: ['mAdd_00000077_outfile_0077']}
    out: [out, err, output_files]

  mBgModel_00000012:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000011/output_files
      command: {default: "wfbench --name mBgModel_00000012 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000012_outfile_0012\": 84745763}' --input-files '[\"mConcatFit_00000011_outfile_0011\"]'"}
      step_name:
        valueFrom: "mBgModel_00000012"
      output_filenames: {default: ['mBgModel_00000012_outfile_0012']}
    out: [out, err, output_files]

  mBgModel_00000031:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000030/output_files
      command: {default: "wfbench --name mBgModel_00000031 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000031_outfile_0031\": 84745763}' --input-files '[\"mConcatFit_00000030_outfile_0030\"]'"}
      step_name:
        valueFrom: "mBgModel_00000031"
      output_filenames: {default: ['mBgModel_00000031_outfile_0031']}
    out: [out, err, output_files]

  mBgModel_00000050:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000049/output_files
      command: {default: "wfbench --name mBgModel_00000050 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000050_outfile_0050\": 84745763}' --input-files '[\"mConcatFit_00000049_outfile_0049\"]'"}
      step_name:
        valueFrom: "mBgModel_00000050"
      output_filenames: {default: ['mBgModel_00000050_outfile_0050']}
    out: [out, err, output_files]

  mBgModel_00000062:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mConcatFit_00000071/output_files
      command: {default: "wfbench --name mBgModel_00000062 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBgModel_00000062_outfile_0062\": 84745763}' --input-files '[\"mConcatFit_00000071_outfile_0071\"]'"}
      step_name:
        valueFrom: "mBgModel_00000062"
      output_filenames: {default: ['mBgModel_00000062_outfile_0062']}
    out: [out, err, output_files]

  mBackground_00000013:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000001/output_files
          - mBgModel_00000012/output_files
      command: {default: "wfbench --name mBackground_00000013 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000013_outfile_0013\": 84745763}' --input-files '[\"mBgModel_00000012_outfile_0012\", \"mProject_00000001_outfile_0001\"]'"}
      step_name:
        valueFrom: "mBackground_00000013"
      output_filenames: {default: ['mBackground_00000013_outfile_0013']}
    out: [out, err, output_files]

  mBackground_00000014:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000002/output_files
          - mBgModel_00000012/output_files
      command: {default: "wfbench --name mBackground_00000014 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000014_outfile_0014\": 84745763}' --input-files '[\"mBgModel_00000012_outfile_0012\", \"mProject_00000002_outfile_0002\"]'"}
      step_name:
        valueFrom: "mBackground_00000014"
      output_filenames: {default: ['mBackground_00000014_outfile_0014']}
    out: [out, err, output_files]

  mBackground_00000015:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000003/output_files
          - mBgModel_00000012/output_files
      command: {default: "wfbench --name mBackground_00000015 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000015_outfile_0015\": 84745763}' --input-files '[\"mBgModel_00000012_outfile_0012\", \"mProject_00000003_outfile_0003\"]'"}
      step_name:
        valueFrom: "mBackground_00000015"
      output_filenames: {default: ['mBackground_00000015_outfile_0015']}
    out: [out, err, output_files]

  mBackground_00000016:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000004/output_files
          - mBgModel_00000012/output_files
      command: {default: "wfbench --name mBackground_00000016 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000016_outfile_0016\": 84745763}' --input-files '[\"mProject_00000004_outfile_0004\", \"mBgModel_00000012_outfile_0012\"]'"}
      step_name:
        valueFrom: "mBackground_00000016"
      output_filenames: {default: ['mBackground_00000016_outfile_0016']}
    out: [out, err, output_files]

  mBackground_00000032:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000020/output_files
          - mBgModel_00000031/output_files
      command: {default: "wfbench --name mBackground_00000032 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000032_outfile_0032\": 84745763}' --input-files '[\"mBgModel_00000031_outfile_0031\", \"mProject_00000020_outfile_0020\"]'"}
      step_name:
        valueFrom: "mBackground_00000032"
      output_filenames: {default: ['mBackground_00000032_outfile_0032']}
    out: [out, err, output_files]

  mBackground_00000033:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000021/output_files
          - mBgModel_00000031/output_files
      command: {default: "wfbench --name mBackground_00000033 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000033_outfile_0033\": 84745763}' --input-files '[\"mProject_00000021_outfile_0021\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000033"
      output_filenames: {default: ['mBackground_00000033_outfile_0033']}
    out: [out, err, output_files]

  mBackground_00000034:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000022/output_files
          - mBgModel_00000031/output_files
      command: {default: "wfbench --name mBackground_00000034 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000034_outfile_0034\": 84745763}' --input-files '[\"mProject_00000022_outfile_0022\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000034"
      output_filenames: {default: ['mBackground_00000034_outfile_0034']}
    out: [out, err, output_files]

  mBackground_00000035:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000023/output_files
          - mBgModel_00000031/output_files
      command: {default: "wfbench --name mBackground_00000035 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000035_outfile_0035\": 84745763}' --input-files '[\"mProject_00000023_outfile_0023\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000035"
      output_filenames: {default: ['mBackground_00000035_outfile_0035']}
    out: [out, err, output_files]

  mBackground_00000051:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000039/output_files
          - mBgModel_00000050/output_files
      command: {default: "wfbench --name mBackground_00000051 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000051_outfile_0051\": 84745763}' --input-files '[\"mProject_00000039_outfile_0039\", \"mBgModel_00000050_outfile_0050\"]'"}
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
          - mProject_00000040/output_files
          - mBgModel_00000050/output_files
      command: {default: "wfbench --name mBackground_00000052 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000052_outfile_0052\": 84745763}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000040_outfile_0040\"]'"}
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
          - mProject_00000041/output_files
          - mBgModel_00000050/output_files
      command: {default: "wfbench --name mBackground_00000053 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000053_outfile_0053\": 84745763}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000041_outfile_0041\"]'"}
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
          - mProject_00000042/output_files
          - mBgModel_00000050/output_files
      command: {default: "wfbench --name mBackground_00000054 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000054_outfile_0054\": 84745763}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000042_outfile_0042\"]'"}
      step_name:
        valueFrom: "mBackground_00000054"
      output_filenames: {default: ['mBackground_00000054_outfile_0054']}
    out: [out, err, output_files]

  mBackground_00000064:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mProject_00000060/output_files
          - mBgModel_00000062/output_files
      command: {default: "wfbench --name mBackground_00000064 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000064_outfile_0064\": 84745763}' --input-files '[\"mBgModel_00000062_outfile_0062\", \"mProject_00000060_outfile_0060\"]'"}
      step_name:
        valueFrom: "mBackground_00000064"
      output_filenames: {default: ['mBackground_00000064_outfile_0064']}
    out: [out, err, output_files]

  mBackground_00000068:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000062/output_files
          - mProject_00000066/output_files
      command: {default: "wfbench --name mBackground_00000068 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000068_outfile_0068\": 84745763}' --input-files '[\"mProject_00000066_outfile_0066\", \"mBgModel_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mBackground_00000068"
      output_filenames: {default: ['mBackground_00000068_outfile_0068']}
    out: [out, err, output_files]

  mBackground_00000070:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000062/output_files
          - mProject_00000069/output_files
      command: {default: "wfbench --name mBackground_00000070 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000070_outfile_0070\": 84745763}' --input-files '[\"mBgModel_00000062_outfile_0062\", \"mProject_00000069_outfile_0069\"]'"}
      step_name:
        valueFrom: "mBackground_00000070"
      output_filenames: {default: ['mBackground_00000070_outfile_0070']}
    out: [out, err, output_files]

  mBackground_00000075:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000062/output_files
          - mProject_00000076/output_files
      command: {default: "wfbench --name mBackground_00000075 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000075_outfile_0075\": 84745763}' --input-files '[\"mProject_00000076_outfile_0076\", \"mBgModel_00000062_outfile_0062\"]'"}
      step_name:
        valueFrom: "mBackground_00000075"
      output_filenames: {default: ['mBackground_00000075_outfile_0075']}
    out: [out, err, output_files]

  mBackground_00000081:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000031/output_files
          - mProject_00000079/output_files
      command: {default: "wfbench --name mBackground_00000081 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000081_outfile_0081\": 84745763}' --input-files '[\"mProject_00000079_outfile_0079\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000081"
      output_filenames: {default: ['mBackground_00000081_outfile_0081']}
    out: [out, err, output_files]

  mBackground_00000083:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000050/output_files
          - mProject_00000082/output_files
      command: {default: "wfbench --name mBackground_00000083 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000083_outfile_0083\": 84745763}' --input-files '[\"mBgModel_00000050_outfile_0050\", \"mProject_00000082_outfile_0082\"]'"}
      step_name:
        valueFrom: "mBackground_00000083"
      output_filenames: {default: ['mBackground_00000083_outfile_0083']}
    out: [out, err, output_files]

  mBackground_00000086:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000031/output_files
          - mProject_00000087/output_files
      command: {default: "wfbench --name mBackground_00000086 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000086_outfile_0086\": 84745763}' --input-files '[\"mProject_00000087_outfile_0087\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000086"
      output_filenames: {default: ['mBackground_00000086_outfile_0086']}
    out: [out, err, output_files]

  mBackground_00000091:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000012/output_files
          - mProject_00000093/output_files
      command: {default: "wfbench --name mBackground_00000091 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000091_outfile_0091\": 84745763}' --input-files '[\"mProject_00000093_outfile_0093\", \"mBgModel_00000012_outfile_0012\"]'"}
      step_name:
        valueFrom: "mBackground_00000091"
      output_filenames: {default: ['mBackground_00000091_outfile_0091']}
    out: [out, err, output_files]

  mBackground_00000097:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mBgModel_00000031/output_files
          - mProject_00000094/output_files
      command: {default: "wfbench --name mBackground_00000097 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mBackground_00000097_outfile_0097\": 84745763}' --input-files '[\"mProject_00000094_outfile_0094\", \"mBgModel_00000031_outfile_0031\"]'"}
      step_name:
        valueFrom: "mBackground_00000097"
      output_filenames: {default: ['mBackground_00000097_outfile_0097']}
    out: [out, err, output_files]

  mViewer_00000019:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000018/output_files
      command: {default: "wfbench --name mViewer_00000019 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000019_outfile_0019\": 84745763}' --input-files '[\"mAdd_00000018_outfile_0018\"]'"}
      step_name:
        valueFrom: "mViewer_00000019"
      output_filenames: {default: ['mViewer_00000019_outfile_0019']}
    out: [out, err, output_files]

  mViewer_00000058:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000018/output_files
          - mAdd_00000037/output_files
          - mAdd_00000056/output_files
          - mAdd_00000077/output_files
      command: {default: "wfbench --name mViewer_00000058 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000058_outfile_0058\": 84745763}' --input-files '[\"mAdd_00000056_outfile_0056\", \"mAdd_00000077_outfile_0077\", \"mAdd_00000037_outfile_0037\", \"mAdd_00000018_outfile_0018\"]'"}
      step_name:
        valueFrom: "mViewer_00000058"
      output_filenames: {default: ['mViewer_00000058_outfile_0058']}
    out: [out, err, output_files]

  mViewer_00000038:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000037/output_files
      command: {default: "wfbench --name mViewer_00000038 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000038_outfile_0038\": 84745763}' --input-files '[\"mAdd_00000037_outfile_0037\"]'"}
      step_name:
        valueFrom: "mViewer_00000038"
      output_filenames: {default: ['mViewer_00000038_outfile_0038']}
    out: [out, err, output_files]

  mViewer_00000057:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000056/output_files
      command: {default: "wfbench --name mViewer_00000057 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000057_outfile_0057\": 84745763}' --input-files '[\"mAdd_00000056_outfile_0056\"]'"}
      step_name:
        valueFrom: "mViewer_00000057"
      output_filenames: {default: ['mViewer_00000057_outfile_0057']}
    out: [out, err, output_files]

  mViewer_00000074:
    run: clt/shell.cwl
    in:
      input_files:
        linkMerge: merge_flattened
        source:
          - mAdd_00000077/output_files
      command: {default: "wfbench --name mViewer_00000074 --percent-cpu 0.6 --cpu-work 60 --num-chunks 10 --output-files '{\"mViewer_00000074_outfile_0074\": 84745763}' --input-files '[\"mAdd_00000077_outfile_0077\"]'"}
      step_name:
        valueFrom: "mViewer_00000074"
      output_filenames: {default: ['mViewer_00000074_outfile_0074']}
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
          - mProject_00000020/output_files
          - mProject_00000021/output_files
          - mProject_00000022/output_files
          - mProject_00000023/output_files
          - mProject_00000039/output_files
          - mProject_00000040/output_files
          - mProject_00000041/output_files
          - mProject_00000042/output_files
          - mProject_00000060/output_files
          - mProject_00000066/output_files
          - mProject_00000069/output_files
          - mProject_00000076/output_files
          - mProject_00000079/output_files
          - mProject_00000082/output_files
          - mProject_00000087/output_files
          - mProject_00000093/output_files
          - mProject_00000094/output_files
          - mDiffFit_00000005/output_files
          - mDiffFit_00000006/output_files
          - mDiffFit_00000007/output_files
          - mDiffFit_00000008/output_files
          - mDiffFit_00000009/output_files
          - mDiffFit_00000090/output_files
          - mDiffFit_00000010/output_files
          - mDiffFit_00000092/output_files
          - mDiffFit_00000024/output_files
          - mDiffFit_00000025/output_files
          - mDiffFit_00000026/output_files
          - mDiffFit_00000095/output_files
          - mDiffFit_00000027/output_files
          - mDiffFit_00000028/output_files
          - mDiffFit_00000080/output_files
          - mDiffFit_00000096/output_files
          - mDiffFit_00000029/output_files
          - mDiffFit_00000089/output_files
          - mDiffFit_00000078/output_files
          - mDiffFit_00000088/output_files
          - mDiffFit_00000043/output_files
          - mDiffFit_00000044/output_files
          - mDiffFit_00000045/output_files
          - mDiffFit_00000046/output_files
          - mDiffFit_00000047/output_files
          - mDiffFit_00000085/output_files
          - mDiffFit_00000048/output_files
          - mDiffFit_00000084/output_files
          - mDiffFit_00000072/output_files
          - mDiffFit_00000073/output_files
          - mDiffFit_00000065/output_files
          - mDiffFit_00000061/output_files
          - mDiffFit_00000063/output_files
          - mDiffFit_00000067/output_files
          - mConcatFit_00000011/output_files
          - mImgtbl_00000017/output_files
          - mConcatFit_00000030/output_files
          - mImgtbl_00000036/output_files
          - mConcatFit_00000049/output_files
          - mImgtbl_00000055/output_files
          - mConcatFit_00000071/output_files
          - mImgtbl_00000059/output_files
          - mAdd_00000018/output_files
          - mAdd_00000037/output_files
          - mAdd_00000056/output_files
          - mAdd_00000077/output_files
          - mBgModel_00000012/output_files
          - mBgModel_00000031/output_files
          - mBgModel_00000050/output_files
          - mBgModel_00000062/output_files
          - mBackground_00000013/output_files
          - mBackground_00000014/output_files
          - mBackground_00000015/output_files
          - mBackground_00000016/output_files
          - mBackground_00000032/output_files
          - mBackground_00000033/output_files
          - mBackground_00000034/output_files
          - mBackground_00000035/output_files
          - mBackground_00000051/output_files
          - mBackground_00000052/output_files
          - mBackground_00000053/output_files
          - mBackground_00000054/output_files
          - mBackground_00000064/output_files
          - mBackground_00000068/output_files
          - mBackground_00000070/output_files
          - mBackground_00000075/output_files
          - mBackground_00000081/output_files
          - mBackground_00000083/output_files
          - mBackground_00000086/output_files
          - mBackground_00000091/output_files
          - mBackground_00000097/output_files
          - mViewer_00000019/output_files
          - mViewer_00000058/output_files
          - mViewer_00000038/output_files
          - mViewer_00000057/output_files
          - mViewer_00000074/output_files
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
          - mProject_00000020/out
          - mProject_00000020/err
          - mProject_00000021/out
          - mProject_00000021/err
          - mProject_00000022/out
          - mProject_00000022/err
          - mProject_00000023/out
          - mProject_00000023/err
          - mProject_00000039/out
          - mProject_00000039/err
          - mProject_00000040/out
          - mProject_00000040/err
          - mProject_00000041/out
          - mProject_00000041/err
          - mProject_00000042/out
          - mProject_00000042/err
          - mProject_00000060/out
          - mProject_00000060/err
          - mProject_00000066/out
          - mProject_00000066/err
          - mProject_00000069/out
          - mProject_00000069/err
          - mProject_00000076/out
          - mProject_00000076/err
          - mProject_00000079/out
          - mProject_00000079/err
          - mProject_00000082/out
          - mProject_00000082/err
          - mProject_00000087/out
          - mProject_00000087/err
          - mProject_00000093/out
          - mProject_00000093/err
          - mProject_00000094/out
          - mProject_00000094/err
          - mDiffFit_00000005/out
          - mDiffFit_00000005/err
          - mDiffFit_00000006/out
          - mDiffFit_00000006/err
          - mDiffFit_00000007/out
          - mDiffFit_00000007/err
          - mDiffFit_00000008/out
          - mDiffFit_00000008/err
          - mDiffFit_00000009/out
          - mDiffFit_00000009/err
          - mDiffFit_00000090/out
          - mDiffFit_00000090/err
          - mDiffFit_00000010/out
          - mDiffFit_00000010/err
          - mDiffFit_00000092/out
          - mDiffFit_00000092/err
          - mDiffFit_00000024/out
          - mDiffFit_00000024/err
          - mDiffFit_00000025/out
          - mDiffFit_00000025/err
          - mDiffFit_00000026/out
          - mDiffFit_00000026/err
          - mDiffFit_00000095/out
          - mDiffFit_00000095/err
          - mDiffFit_00000027/out
          - mDiffFit_00000027/err
          - mDiffFit_00000028/out
          - mDiffFit_00000028/err
          - mDiffFit_00000080/out
          - mDiffFit_00000080/err
          - mDiffFit_00000096/out
          - mDiffFit_00000096/err
          - mDiffFit_00000029/out
          - mDiffFit_00000029/err
          - mDiffFit_00000089/out
          - mDiffFit_00000089/err
          - mDiffFit_00000078/out
          - mDiffFit_00000078/err
          - mDiffFit_00000088/out
          - mDiffFit_00000088/err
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
          - mDiffFit_00000085/out
          - mDiffFit_00000085/err
          - mDiffFit_00000048/out
          - mDiffFit_00000048/err
          - mDiffFit_00000084/out
          - mDiffFit_00000084/err
          - mDiffFit_00000072/out
          - mDiffFit_00000072/err
          - mDiffFit_00000073/out
          - mDiffFit_00000073/err
          - mDiffFit_00000065/out
          - mDiffFit_00000065/err
          - mDiffFit_00000061/out
          - mDiffFit_00000061/err
          - mDiffFit_00000063/out
          - mDiffFit_00000063/err
          - mDiffFit_00000067/out
          - mDiffFit_00000067/err
          - mConcatFit_00000011/out
          - mConcatFit_00000011/err
          - mImgtbl_00000017/out
          - mImgtbl_00000017/err
          - mConcatFit_00000030/out
          - mConcatFit_00000030/err
          - mImgtbl_00000036/out
          - mImgtbl_00000036/err
          - mConcatFit_00000049/out
          - mConcatFit_00000049/err
          - mImgtbl_00000055/out
          - mImgtbl_00000055/err
          - mConcatFit_00000071/out
          - mConcatFit_00000071/err
          - mImgtbl_00000059/out
          - mImgtbl_00000059/err
          - mAdd_00000018/out
          - mAdd_00000018/err
          - mAdd_00000037/out
          - mAdd_00000037/err
          - mAdd_00000056/out
          - mAdd_00000056/err
          - mAdd_00000077/out
          - mAdd_00000077/err
          - mBgModel_00000012/out
          - mBgModel_00000012/err
          - mBgModel_00000031/out
          - mBgModel_00000031/err
          - mBgModel_00000050/out
          - mBgModel_00000050/err
          - mBgModel_00000062/out
          - mBgModel_00000062/err
          - mBackground_00000013/out
          - mBackground_00000013/err
          - mBackground_00000014/out
          - mBackground_00000014/err
          - mBackground_00000015/out
          - mBackground_00000015/err
          - mBackground_00000016/out
          - mBackground_00000016/err
          - mBackground_00000032/out
          - mBackground_00000032/err
          - mBackground_00000033/out
          - mBackground_00000033/err
          - mBackground_00000034/out
          - mBackground_00000034/err
          - mBackground_00000035/out
          - mBackground_00000035/err
          - mBackground_00000051/out
          - mBackground_00000051/err
          - mBackground_00000052/out
          - mBackground_00000052/err
          - mBackground_00000053/out
          - mBackground_00000053/err
          - mBackground_00000054/out
          - mBackground_00000054/err
          - mBackground_00000064/out
          - mBackground_00000064/err
          - mBackground_00000068/out
          - mBackground_00000068/err
          - mBackground_00000070/out
          - mBackground_00000070/err
          - mBackground_00000075/out
          - mBackground_00000075/err
          - mBackground_00000081/out
          - mBackground_00000081/err
          - mBackground_00000083/out
          - mBackground_00000083/err
          - mBackground_00000086/out
          - mBackground_00000086/err
          - mBackground_00000091/out
          - mBackground_00000091/err
          - mBackground_00000097/out
          - mBackground_00000097/err
          - mViewer_00000019/out
          - mViewer_00000019/err
          - mViewer_00000058/out
          - mViewer_00000058/err
          - mViewer_00000038/out
          - mViewer_00000038/err
          - mViewer_00000057/out
          - mViewer_00000057/err
          - mViewer_00000074/out
          - mViewer_00000074/err
    out: [out]
