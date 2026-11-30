# poison

Discrete-event simulator and `moto` differential test for Amazon SQS + AWS Lambda batch failure amplification ("poison pill" messages).

## What is in this repo

- `poisonpill/model.py` — Discrete-event simulator of an SQS standard queue feeding a Lambda batch consumer (`batch_fail`, `batch_fail_idem`, and `partial` / `ReportBatchItemFailures` strategies; `fifo`, `shuffle`, and `fifo_back3` hand-out orders).
- `poisonpill/experiments.py` — Experiment runners printing Markdown tables for load regimes (`regimes`), closed-form comparison (`theory`), and parameter sweeps (`knobs`).
- `poisonpill/moto_check.py` — Differential test driving a real `boto3` SQS client against `moto` and comparing every message's final state and receive count with `poisonpill.model`.
- `poisonpill/render.py` — Matplotlib figure generators from simulation output.
- `tests/test_model.py` — 21 unit and regression tests for the simulator and closed form.
- `tests/test_moto_diff.py` — 12 differential test cases against `moto`.

## Quick start

```bash
python -m venv .venv
source .venv/bin/activate
pip install pytest boto3 moto matplotlib
```

Run the experiments:

```bash
python -m poisonpill.experiments regimes
python -m poisonpill.experiments theory
python -m poisonpill.experiments knobs
```

Run the differential test against `moto`:

```bash
python -m poisonpill.moto_check
```

Run the test suite:

```bash
python -m pytest -q
```

