# Legacy Ultralytics benchmark archive

Archived 2026-08-14 during the production OpenVINO cutover.

These files supported the retired `.pt`/Ultralytics, ONNX, and TorchScript
comparison harness. They are not imported by the running monitor and are kept
only as historical implementation evidence. Reusing them requires a separate
tooling environment with their original pinned Torch and Ultralytics
dependencies; they are intentionally excluded from the production dependency
and test contracts.
