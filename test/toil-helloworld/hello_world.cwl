cwlVersion: v1.0
class: CommandLineTool
baseCommand: ["sh", "-c"]
# Note: no DockerRequirement. Under the TES batch system each step's command
# runs inside the Toil appliance image (the runner image, python:3.12-based),
# which provides sh/echo/cp. Omitting the DockerRequirement keeps the worker
# self-contained (no separate ubuntu image pull needed in the TES container).
inputs:
  message:
    type: string
    inputBinding:
      position: 1
      prefix: "-c"
      separate: false
arguments:
  - valueFrom: |
      echo $(inputs.message) > /tmp/output.txt && cp /tmp/output.txt $(runtime.outdir)/output.txt
outputs:
  output:
    type: File
    outputBinding:
      glob: output.txt
