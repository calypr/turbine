cwlVersion: v1.0
$graph:
  - id: '#main'
    class: CommandLineTool
    baseCommand: ["sh", "-c"]
    requirements:
      DockerRequirement:
        dockerPull: alpine:3.20
    inputs:
      message:
        type: string
        inputBinding:
          position: 1
          prefix: "-c"
          separate: false
    arguments:
      - valueFrom: |
          test -f /etc/alpine-release && echo $(inputs.message) > $(runtime.outdir)/output.txt
    outputs:
      output:
        type: File
        outputBinding:
          glob: output.txt
