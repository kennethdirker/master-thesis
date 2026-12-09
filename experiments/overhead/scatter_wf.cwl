class: Workflow
cwlVersion: v1.2
id: scatter_no_op_wf
inputs: 
    - id: range
      type: int[]
outputs:
    - id: output_int
      type: int[]
      outputSource: scatter_step/output_int
steps:
  - id: scatter_step
    in:
        - id: input_int
          source: range
    out: [output_int]
    run: noop.cwl
    scatter:
      - input_int
requirements:
  - class: ScatterFeatureRequirement
