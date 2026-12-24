"""Write batch 2's Slurm run files (long tasks) to experiments/slurm/long/runs/.

    uv run python experiments/slurm/make_long_runs.py

One run file per graphs/long-*.json and scheduler, with the same settings as the
E3 run files. Same graphs, schedulers and mode as batch 2 on Wayline
(experiments/wayline/generate.py), so both systems get the same schedules.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNS = ROOT / "experiments" / "slurm" / "long" / "runs"

RUNS.mkdir(parents=True, exist_ok=True)
for graph in sorted((ROOT / "graphs").glob("long-*.json")):
    for scheduler in ("heft", "cpop"):
        spec = {
            "instance": f"graphs/{graph.name}",
            "scheduler": scheduler,
            "enact_order": "order",
            "sec_per_cost": 1.0,
            "bytes_per_size": 1.0,
            "mode": "cpu",
            "transport": "direct",
            "mem": "2G",
        }
        path = RUNS / f"{graph.stem}-{scheduler}.json"
        path.write_text(json.dumps(spec, indent=2) + "\n")
        print(f"wrote {path.relative_to(ROOT)}")
