#!/usr/bin/env python3
"""Write batch 2's graphs (long tasks) to graphs/long-*.json.

    uv run python experiments/wayline/make_long_graphs.py <folder with the December graphs>

The E3 graphs keep their shape and file sizes; only the tasks get 30x longer
(mean 2 s -> 60 s). srasearch is scaled to a quarter, as in December.
"""
import json
import sys
from pathlib import Path

GRAPHS = Path(__file__).resolve().parents[2] / "graphs"
DECEMBER = Path(sys.argv[1])

# new name: (source file, task-time factor, file-size factor)
LONG = {
    "long-srasearch": (DECEMBER / "srasearch-10a.json", 0.25, 0.25),
    "long-1000genome": (DECEMBER / "1000genome-2ch-100k.json", 1, 1),
    "long-epigenomics-l": (GRAPHS / "e3-epigenomics-l-g2-lo.json", 30, 1),
    "long-genome-l": (GRAPHS / "e3-genome-l-g2-lo.json", 30, 1),
    "long-montage-l": (GRAPHS / "e3-montage-l-g2-lo.json", 30, 1),
}

for name, (path, time_factor, size_factor) in LONG.items():
    graph = json.loads(path.read_text())
    new = {
        "name": name,
        "source": f"{path.name}, task times x{time_factor}, file sizes x{size_factor}",
        "tasks": {task: cost * time_factor for task, cost in graph["tasks"].items()},
        "edges": [[a, b, size * size_factor] for a, b, size in graph["edges"]],
    }
    (GRAPHS / f"{name}.json").write_text(json.dumps(new, indent=2) + "\n")
    mean = sum(new["tasks"].values()) / len(new["tasks"])
    print(f"{name}: {len(new['tasks'])} tasks, mean {mean:.0f} s")