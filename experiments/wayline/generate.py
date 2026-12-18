#!/usr/bin/env python3
"""Convert datasets to Wayline templates: edit the calls below, then run this.

Each call converts one graph with its own settings (see Config in
saga_exec/backends/wayline/convert.py). SAGA itself runs in the cluster
(spec.scheduler saga/<alg>); here the same request is also scheduled offline
through Wayline's bridge for comparison (prediction.json).

Run from the repo root:  uv run python experiments/wayline/generate.py
(the bridge runs with PYTHONHASHSEED=0 on its own; no need to set it)
The last argument is where its output goes, so use subfolders to organize them.
"""
from pathlib import Path

from saga_exec.backends.wayline.convert import Config, convert
from saga_exec.testbed import load_testbed

ROOT = Path(__file__).resolve().parents[2]   # repo root
GRAPHS = ROOT / "graphs"
OUT = ROOT / "results" / "wayline"

# Slurm's speeds (machines.yaml) and hash rate, so both systems get the same schedules and work.
HASH_RATE = load_testbed().hash_rate("slurm")

for scheduler in ("heft", "cpop"):
    for mode in ("sleep", "cpu"):
        convert(GRAPHS / "smoke.json", Config(scheduler=scheduler, mode=mode, hash_rate=HASH_RATE), OUT)

# E3: the same WfCommons graphs Slurm ran (experiments/slurm/e3/).
for graph in sorted(GRAPHS.glob("e3-*.json")):
    for scheduler in ("heft", "cpop"):
        for mode in ("sleep", "cpu"):
            cfg = Config(scheduler=scheduler, mode=mode, hash_rate=HASH_RATE, memory="1536Mi")
            convert(graph, cfg, OUT / "e3")

# Batch 2: long tasks (about 60 s on average), real compute only.
# The graphs come from make_long_graphs.py.
for graph in sorted(GRAPHS.glob("long-*.json")):
    for scheduler in ("heft", "cpop"):
        cfg = Config(scheduler=scheduler, mode="cpu", hash_rate=HASH_RATE, memory="1536Mi")
        convert(graph, cfg, OUT / "long")
