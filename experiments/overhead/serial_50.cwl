class: Workflow
cwlVersion: v1.2
id: serial_no_op_wf
inputs: 
    - id: i
      type: int
      default: 10
outputs:
    - id: output_int
      type: int
      outputSource:
        - step50/output_int
steps:
  - id: step1
    in:
        - id: input_int
          source: i
    out: [output_int]
    run: noop.cwl
  - id: step2
    in:
        - id: input_int
          source: step1/output_int
    out: [output_int]
    run: noop.cwl
  - id: step3
    in:
        - id: input_int
          source: step2/output_int
    out: [output_int]
    run: noop.cwl
  - id: step4
    in:
        - id: input_int
          source: step3/output_int
    out: [output_int]
    run: noop.cwl
  - id: step5
    in:
        - id: input_int
          source: step4/output_int
    out: [output_int]
    run: noop.cwl
  - id: step6
    in:
        - id: input_int
          source: step5/output_int
    out: [output_int]
    run: noop.cwl
  - id: step7
    in:
        - id: input_int
          source: step6/output_int
    out: [output_int]
    run: noop.cwl
  - id: step8
    in:
        - id: input_int
          source: step7/output_int
    out: [output_int]
    run: noop.cwl
  - id: step9
    in:
        - id: input_int
          source: step8/output_int
    out: [output_int]
    run: noop.cwl
  - id: step10
    in:
        - id: input_int
          source: step9/output_int
    out: [output_int]
    run: noop.cwl
  - id: step11
    in:
        - id: input_int
          source: step10/output_int
    out: [output_int]
    run: noop.cwl
  - id: step12
    in:
        - id: input_int
          source: step11/output_int
    out: [output_int]
    run: noop.cwl
  - id: step13
    in:
        - id: input_int
          source: step12/output_int
    out: [output_int]
    run: noop.cwl
  - id: step14
    in:
        - id: input_int
          source: step13/output_int
    out: [output_int]
    run: noop.cwl
  - id: step15
    in:
        - id: input_int
          source: step14/output_int
    out: [output_int]
    run: noop.cwl
  - id: step16
    in:
        - id: input_int
          source: step15/output_int
    out: [output_int]
    run: noop.cwl
  - id: step17
    in:
        - id: input_int
          source: step16/output_int
    out: [output_int]
    run: noop.cwl
  - id: step18
    in:
        - id: input_int
          source: step17/output_int
    out: [output_int]
    run: noop.cwl
  - id: step19
    in:
        - id: input_int
          source: step18/output_int
    out: [output_int]
    run: noop.cwl
  - id: step20
    in:
        - id: input_int
          source: step19/output_int
    out: [output_int]
    run: noop.cwl
  - id: step21
    in:
        - id: input_int
          source: step20/output_int
    out: [output_int]
    run: noop.cwl
  - id: step22
    in:
        - id: input_int
          source: step21/output_int
    out: [output_int]
    run: noop.cwl
  - id: step23
    in:
        - id: input_int
          source: step22/output_int
    out: [output_int]
    run: noop.cwl
  - id: step24
    in:
        - id: input_int
          source: step23/output_int
    out: [output_int]
    run: noop.cwl
  - id: step25
    in:
        - id: input_int
          source: step24/output_int
    out: [output_int]
    run: noop.cwl
  - id: step26
    in:
        - id: input_int
          source: step25/output_int
    out: [output_int]
    run: noop.cwl
  - id: step27
    in:
        - id: input_int
          source: step26/output_int
    out: [output_int]
    run: noop.cwl
  - id: step28
    in:
        - id: input_int
          source: step27/output_int
    out: [output_int]
    run: noop.cwl
  - id: step29
    in:
        - id: input_int
          source: step28/output_int
    out: [output_int]
    run: noop.cwl
  - id: step30
    in:
        - id: input_int
          source: step29/output_int
    out: [output_int]
    run: noop.cwl
  - id: step31
    in:
        - id: input_int
          source: step30/output_int
    out: [output_int]
    run: noop.cwl
  - id: step32
    in:
        - id: input_int
          source: step31/output_int
    out: [output_int]
    run: noop.cwl
  - id: step33
    in:
        - id: input_int
          source: step32/output_int
    out: [output_int]
    run: noop.cwl
  - id: step34
    in:
        - id: input_int
          source: step33/output_int
    out: [output_int]
    run: noop.cwl
  - id: step35
    in:
        - id: input_int
          source: step34/output_int
    out: [output_int]
    run: noop.cwl
  - id: step36
    in:
        - id: input_int
          source: step35/output_int
    out: [output_int]
    run: noop.cwl
  - id: step37
    in:
        - id: input_int
          source: step36/output_int
    out: [output_int]
    run: noop.cwl
  - id: step38
    in:
        - id: input_int
          source: step37/output_int
    out: [output_int]
    run: noop.cwl
  - id: step39
    in:
        - id: input_int
          source: step38/output_int
    out: [output_int]
    run: noop.cwl
  - id: step40
    in:
        - id: input_int
          source: step39/output_int
    out: [output_int]
    run: noop.cwl
  - id: step41
    in:
        - id: input_int
          source: step40/output_int
    out: [output_int]
    run: noop.cwl
  - id: step42
    in:
        - id: input_int
          source: step41/output_int
    out: [output_int]
    run: noop.cwl
  - id: step43
    in:
        - id: input_int
          source: step42/output_int
    out: [output_int]
    run: noop.cwl
  - id: step44
    in:
        - id: input_int
          source: step43/output_int
    out: [output_int]
    run: noop.cwl
  - id: step45
    in:
        - id: input_int
          source: step44/output_int
    out: [output_int]
    run: noop.cwl
  - id: step46
    in:
        - id: input_int
          source: step45/output_int
    out: [output_int]
    run: noop.cwl
  - id: step47
    in:
        - id: input_int
          source: step46/output_int
    out: [output_int]
    run: noop.cwl
  - id: step48
    in:
        - id: input_int
          source: step47/output_int
    out: [output_int]
    run: noop.cwl
  - id: step49
    in:
        - id: input_int
          source: step48/output_int
    out: [output_int]
    run: noop.cwl
  - id: step50
    in:
        - id: input_int
          source: step49/output_int
    out: [output_int]
    run: noop.cwl
