# 20-UE / 4-gNB on-prem city

A count=20 city with a populated roster and the commission/operator templates
the native backend needs. Every JSON file at this level and in `commission/` is
produced by [`generate.py`](generate.py); `operator/` holds hand-maintained host
templates.

The city, profiles, runtime and UE positions feed the compiler. The commission directory contains the identity mapping, registration profile and subscriber credentials. The operator directory describes the direct AI providers and generated scenario resources.

Use the [deployment instructions](../../../../README.md#on-prem-deployment) for materialization, setup and destruction. The backend reads the generated environment and launches 20 resident UEs across the four cells.
