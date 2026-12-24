import json
from pathlib import Path

here = Path(__file__).parent
out = here / "runs-sleep"
out.mkdir(exist_ok=True)

for f in (here / "runs").glob("*.json"):
    spec = json.loads(f.read_text())
    spec["mode"] = "sleep"
    (out / f.name).write_text(json.dumps(spec, indent=2) + "\n")