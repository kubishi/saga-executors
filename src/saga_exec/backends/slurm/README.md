# saga-slurm cheat sheet

How SAGA schedules run on Slurm (cse-lambda1 + cse-isha): the commands, what the
code does, and where things end up. Run everything from `~/saga-executors`.

## Everyday commands

Start long jobs inside tmux. Anything running straight in the terminal dies when
the VPN drops.

```bash
tmux new -s e3          # new session; Ctrl+B then D leaves it running
tmux attach -t e3       # come back to it
tmux ls                 # list sessions
```

**One run**

```bash
uv run saga-slurm experiments/slurm/long/runs/long-srasearch-heft.json
```

Dry run (nothing submitted): copy a run file, add `"dry_run": true` to the copy,
and run the copy. It prints the `job.sbatch` it would submit.

**A batch** (`experiments/slurm/e3/run_matrix.py`, keeps a manifest, can resume)

```bash
uv run python experiments/slurm/e3/run_matrix.py --subset full --reps 10 \
    --runs experiments/slurm/e3/runs-sleep \
    --manifest results/e3/runs-sleep-10.csv
```

| flag | meaning |
|---|---|
| `--runs` | folder of run files, as a path from the repo root (default `experiments/slurm/e3/runs`) |
| `--manifest` | CSV with one row per finished run. New batch = new name; same name = resume |
| `--subset` | `full` = every file. `core` (the default) skips the large-graph 10 s cells |
| `--reps` | repetitions (default 3) |
| `--list` | print what would run, then exit |
| `--estimate` | offline time estimate, then exit |
| `--validate` | offline dry run of every file, then exit |

- **Resume:** run the exact same command again. A run whose row says `ok` (and
  whose `actual.json` exists) is skipped.
- `run_matrix.py` only picks run files whose graph is listed in
  `experiments/slurm/e3/graphs.json`. For other folders (such as `long/runs`),
  move the `if subset == "full": return True` check to the top of `in_subset`,
  or use a plain loop:

```bash
for rep in $(seq 1 10); do
    for f in $(ls experiments/slurm/long/runs/*.json | shuf); do
        echo "=== rep $rep $f"
        uv run saga-slurm "$f"
    done
done 2>&1 | tee -a ~/batch2.log
```

(The loop has no manifest: if it's interrupted, it starts again from rep 1.)

**Slurm itself**

```bash
squeue -u "$USER"       # my jobs that are running or waiting
scancel <JOBID>         # cancel one
sinfo                   # both nodes should be "idle" or "mix"
```

## Rules learned the hard way

- **`uv run`, not `python3`.** saga's code is installed only in
  `saga-executors/.venv`. `python3` is whatever venv is active, and VS Code likes
  to activate other ones.
- **One batch at a time.** Every batch uses the same 14 cores, so two at once
  skew each other's timings.
- **No `git pull` during a batch.** Every run starts a fresh Python that loads the
  code from disk, so a pull changes the code for the rest of the batch.
- **cpu and sleep in separate manifests.** `analysis/e3_analyze.py` doesn't split
  results by mode.
- **`git add <files>`, not `git add .`** `results/` is ignored by git, but
  `long/runs/` and personal test run files are not.

## What `saga-slurm` does

`pyproject.toml` maps the command `saga-slurm` to `main()` in `saga_slurm.py`.

1. **Schedule** (`saga_slurm.py`, `prepare()`): load the run file, the graph
   (`graphs/*.json`) and `testbed/machines.yaml`, and ask SAGA for a schedule.
   SAGA treats each machine as 14 cores that run one task at a time. The result
   is a plan: each task's machine, predicted start and place in that machine's
   order.
2. **Build one sbatch** (`allocation.py`, `allocation_files()`): one job for the
   whole workflow, not one per task. `run_allocation()` submits it, waits for it,
   and reads the results. On Ctrl+C or an error, it cancels its own job.
3. **Run the tasks** (`driver.py`, inside the job, on lambda1): the driver starts
   a task when all its parent tasks have finished and, with
   `enact_order: order`, the task before it on that machine has started. Each
   task is one `srun` step (`step_command()`) on SAGA's chosen machine, using one
   core. The step runs `task/task.py`: read inputs, sleep or hash for the task's
   runtime, write outputs.
4. **Compare** (`saga_slurm.py`, `main()`): actual vs. predicted start and end
   times, saved to the run folder (below).

## The sbatch

```
#SBATCH --nodes=2
#SBATCH --nodelist=cse-isha,cse-lambda1   # machines the plan uses (lambda1 always)
#SBATCH --ntasks-per-node=14              # "slots": tasks that can run at once per machine
#SBATCH --cpus-per-task=2                 # 1 core = 2 Slurm "CPUs" (hyperthreads)
#SBATCH --mem=...                         # slots x mem, plus room for the driver and data server

srun ... python driver.py plan.json       # the job itself only starts the driver
```

- **slots** = the smaller of: the most tasks assigned to one machine, or 14 ÷ `cpus`.
- **Each task step:** `srun --nodelist=<machine> --cpus-per-task=2 --mem=<mem> --exact`.
- **Cores 4–17** are not chosen in this code. Slurm's own config (`slurm.conf`
  CpuSpecList and cgroups) hands out only those cores. The code asks for
  "2 CPUs" and Slurm picks which core.

## Run file settings

The full list with defaults is `RUN_DEFAULTS` in `saga_slurm.py`.

| setting | meaning |
|---|---|
| `instance` | the graph, e.g. `graphs/e3-montage-s-g2-lo.json` |
| `scheduler` | `heft`, `cpop`, ... |
| `enact_order` | `order` = also follow SAGA's order on each machine; `none` = placement only |
| `mode` | `sleep` (task sleeps runtime ÷ speed) or `cpu` (task computes runtime × hash_rate sha256 hashes) |
| `transport` | `direct` (default: local `/tmp` + a data server per machine) or `shared_fs` (NFS) |
| `cpus` | whole cores per task (1 core = 2 Slurm CPUs) |
| `mem` | memory per task. Always set, or Slurm gives the job the whole node |
| `sec_per_cost`, `bytes_per_size` | scale the graph's costs to seconds and sizes to bytes |
| `dry_run` | print the job without submitting it |

## Where results go

- **`~/slurm-logs/saga/<run_id>/`**, where `run_id` is the start time (e.g.
  `20261223-225516`). The main files are explained in the next section. The
  rest:
  - `job.sbatch`, `plan.json`: what was submitted
  - `driver.log`: the driver's log
  - `results.json`: the driver's raw measurements
  - `<task>.out`: each task's own output
  - `clock-*.log`: raw clock checks
- **Manifest** (e.g. `results/e3/runs-10reps.csv`): one row per run, holding
  `run_file`, `rep`, `run_id`, `status`, `started`, `finished`, `seconds` and
  `note`. The `run_id` links the row to its folder above.
- **`results/<exp>/logs/<run file>-rep<N>.log`**: saga-slurm's output for that
  run. Look here when a row says `failed`.

## The output files of one run

All times are seconds from the start of the run. The example numbers are from
`20261224-183524` (`long-srasearch-heft`, 22 tasks).

**`prediction.json`: what SAGA planned, before anything ran**

| key | contents |
|---|---|
| `makespan` | predicted total time (251.46 s) |
| `meta` | how it was predicted: scheduler, SAGA version, 14 cores per machine |
| `tasks` | per task: SAGA's core (e.g. `cse-lambda1/c7`, SAGA's own numbering), machine, start, end |
| `order` | per machine, the order tasks start in. `enact_order: order` makes the real run follow it |
| `request` / `response` | the raw message sent to SAGA (graph, machines, bandwidths) and SAGA's raw answer |

**`actual.json`: what really happened, measured**

| key | contents |
|---|---|
| `t0` | time zero = the moment the first task started |
| `makespan` | real total time (256.58 s) |
| `tasks` | per task: the real core (`cse-lambda1 core5`), start and end, and the phases `input_read`, `compute` (the hashing), `handoff` (writing outputs). Also `inputs_ready` (when its last input was available) and `delay` (from inputs ready to the task starting). `times` holds every timestamp |
| `edges` | per dependency: bytes, machines and cores, `kind` (`intra` = same machine, `inter` = across machines), and `decomposition`, which splits the gap between two tasks into parts (e.g. 0.137 s gap, of which 0.134 s waiting for Slurm to launch the next task) |
| `clocks` | each machine's clock at the start and end, to check they agree (measurement only) |

**`compare.json`: prediction and reality side by side**

| key | contents |
|---|---|
| `makespan` | SAGA vs actual, and `actual_task_minus_saga` (+5.11 s) |
| `order` | SAGA's start order vs the real one on each machine, to check the order was followed |
| `tasks` | per task: `saga` vs `actual` (machine, core, start, end), `same_machine`, `actual_minus_saga` |
| `edges` | per dependency: SAGA's predicted transfer time vs the measured one |

**`summary.json`: the one-file record of the run**

| key | contents |
|---|---|
| `run_file`, `run_settings` | which run file, plus a copy of its contents in case the file is edited later |
| `instance` | the whole graph: task costs and edges |
| `predicted_makespan`, `makespan`, `mean_delay` | the headline numbers |
| `mode`, `hash_rate`, `transport` | the settings used |
| `tasks` | a flat list with one row per task, predicted and actual next to each other (the table printed at the end of a run) |
| `transfers` | data pulled across machines (empty when every task ran on one machine) |

**`gantt.png`**: the same comparison as a picture, SAGA's plan on top and the
real run below. Rows in the top half are SAGA's cores (`cse-isha/c3`). Rows in
the bottom half are the real cores Slurm picked (`cse-isha core5`), so the two
don't need to line up.

## Machines

| | cse-lambda1 | cse-isha |
|---|---|---|
| speed (calibrated) | 1.0 | 0.7734 |
| Slurm cores | 4–17 (14) | 4–17 (14) |
| Kubernetes cores (Nick) | 18–31 | 18–31 |

- cpu-mode hash rate at speed 1.0: 5,217,596.5 sha256/s.
- Calibration is in `testbed/machines.yaml`. Cluster setup is in
  `testbed/slurm/README.md`.

## Experiments

| | question | folder |
|---|---|---|
| E0 | extra time per task that Slurm adds (sleep, no data) | `experiments/slurm/e0/` |
| E1 | machine speeds (cpu) | `experiments/slurm/e1/` |
| E2 | data speed between machines | see `NOTES.md` |
| E3 | real WfCommons workflows, cpu and sleep, matched with Kubernetes | `experiments/slurm/e3/runs/`, `runs-sleep/` |
| Batch 2 | long-task workflows, cpu only | `experiments/slurm/long/runs/` (make with `make_long_runs.py`) |
| Batch 3 | data-heavy workflows | settings from Nick |

Findings so far: `experiments/slurm/NOTES.md`. E3 design: `experiments/slurm/e3/README.md`.
