# Simulation: does a skew balance, and how fast?

Ranger's balancers are pure functions, so they can be run through hundreds of
rebalancing rounds in a second, without a database, against any synthetic
load skew. `pkg/balancer/sim` does that, `ranger sim` puts a command line on
it, and a closed-loop test drives the real control plane the same way. This
page explains what is measured, gives the results for the built-in scenario
matrix, and turns them into tuning advice.

## Running it

```bash
ranger sim                                          # the whole scenario catalog (~40s)
ranger sim --list                                   # what the catalog contains
ranger sim --scenario 'zipf-*' --scenario 'hotkey-30/*'
ranger sim --workload zipf --zipf-s 1.1 --tasks 200 --replicas 2 --rounds 80
ranger sim --workload hotkey --hot-fraction 0.2 --balancer weighted-move,uniform
ranger sim --scenario 'zipf-1.0/t100/*' --param move_churn=0.2 --trace /tmp/trace.csv
ranger sim --workload uniform --noise-rate 100 --param min_imbalance=1.3 --json
```

| Task                  | Runs                                                                                                                     |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `task sim -- <flags>` | `ranger sim` with your flags                                                                                             |
| `task sim:matrix`     | the whole catalog, weighted-move against `uniform`, as the markdown table below                                          |
| `task sim:test`       | the equilibrium property tests at full catalog sizes (`task test` runs them shrunk to 20 tasks, under the race detector) |
| `task sim:e2e`        | the closed-loop test through the real control plane (about a minute)                                                     |

Output is a table by default; `--json` (everything, recoveries included),
`--csv` and `--markdown` are the alternatives, and `--trace FILE` writes every
run's per-round trace (imbalance, the balancer's own estimate, churn, ranges,
disturbances) as CSV for plotting. Custom scenarios take `--workload`
(`uniform`, `zipf`, `hotkey`, `hotrange`, `hotspot`) and the knobs `--zipf-s`,
`--keys`, `--hot-fraction`, `--hot-width`, `--shift-every`, `--tasks`,
`--replicas`, `--rounds`, `--capacities 1,2,4`, `--join-at/--join-frac`,
`--leave-at/--leave-frac`, `--noise-rate`, `--window-rounds` and `--seed`.
`--balancer a,b` compares balancers; `--param key=value` sets balancer
parameters (a parameter no selected balancer accepts is an error). The
command needs no configuration, database or network.

## What one round is

A round is one `rebalance_interval`. The simulator does what the control plane
does each interval:

1. Membership changes at the start of a round run a **membership-only** step
   (ranges of departed tasks move to the coldest task; nothing else), as the
   assigner does the moment a task joins or leaves.
2. Load is **measured on the assignment tasks were serving** during the
   previous round — the only one the control plane can measure — and **one
   round late** in time: a hotspot that moves at round _r_ is first seen by
   round _r+1_'s rebalance.
3. Optionally, measurements are **noisy**: each replica reports a
   Poisson-sampled request count instead of its exact load (`--noise-rate` is
   requests per task per round), and the balancer may see several rounds of
   measurements averaged (`--window-rounds`, the control plane's load window).
4. The balancer runs; its result is checked against the balancer contract,
   stamped with a generation and `Since`, and becomes the next assignment.

Every figure below is computed from the workload's **true** load on the
resulting assignment, never from what the balancer believed.

## Definitions

The analysis (`sim.Analyze`) reads a series of samples: sample 0 is the
bootstrap assignment, sample _i_ the state after the _i_-th rebalance. It is
pure and deterministic, and the closed-loop test feeds it measured samples
from the real system.

- **Imbalance**: max over tasks of load/capacity, over the mean (1 is perfect).
- **Rounds to target**: the first _i_ after which imbalance stays at or below
  the target (default **1.10**) for **K** consecutive samples (default **5**).
  0 means the bootstrap was already balanced; "never" means not confirmed
  before the run ended.
- **Lower bound**: no balancer can split a key. The hottest key, with load
  _h_, lives in one range whose load its _R_ = min(max*replicas, tasks)
  replicas share equally, so some task carries at least \_h/R*. For equal
  capacities the best possible imbalance is
  `max(1, hottestKeyLoad / meanTaskLoad / R)`. With unequal capacities the
  bound puts the hot key's replicas on the largest tasks and fills the
  smallest tasks first (`sim.LowerBound` documents the derivation). Continuous
  workloads (a hot range) have bound 1.
- **Rounds to achievable**: rounds to target against
  `max(target, 1.05 × lower bound)` — a convergence time for scenarios whose
  hottest key makes 1.10 impossible.
- **Rounds to steady**: the first _i_ after which each of the next K rounds
  moves at most **0.1%** of the key space. It catches a plateau above target.
- **Final / bound**: final imbalance over the lower bound. 1.000 means the
  plateau is optimal.
- **Cumulative churn**: key churn (the fraction of the key space whose owners
  changed) summed over the rounds until steady state. A key that moves twice
  counts twice.
- **Oscillation**: an assignment that recurs identically after rounds that
  changed it (a limit cycle), or churn that comes back (twice or more) after
  steady state while imbalance reverses direction by at least 0.01 twice or
  more, or a run that never settles and see-saws.
- **Replicated / peak R**: how many ranges the final assignment holds on more
  than `min_replicas` replicas (replicated for load), and the most replicas
  any range had during the run. `--trace` has them per round
  (`replicated_ranges`, `extra_replicas`, `max_range_replicas`).
- **Recoveries**: the series is cut at every disturbance (a hotspot move, a
  join or leave). For each, the rounds to re-reach target and to settle again,
  counted from the disturbance. The table shows `<count>x: <worst rounds to
target>/<worst rounds to steady>`.

## The scenario matrix

The catalog (`sim.Catalog()`, `ranger sim --list`) runs 100 tasks for 60 rounds
with max_replicas 1 and 3 unless the name says otherwise (`hotkey-30` and
`hotkey-cooling` also run with 8):

| Scenario                 | Workload                                                                            |
| ------------------------ | ----------------------------------------------------------------------------------- |
| `uniform`                | even load; the bootstrap is already balanced                                        |
| `zipf-<s>`               | Zipf over 100,000 keys, s ∈ {0.6, 0.8, 1.0, 1.2, 1.5}, 5% of load as a uniform tail |
| `hotkey-<p>`             | one key carries p% of load (10, 30, 50)                                             |
| `hotkey-cooling`         | one key carries 30% of load until round 30, then no more than any other             |
| `hotrange`               | half the load on 0.1% of the key space                                              |
| `hotspot-shift`          | the same, moving every 10 rounds                                                    |
| `capacity-mixed`         | Zipf 0.8 over tasks of capacity 1×, 2× and 4×                                       |
| `scale-out`              | Zipf 0.8; 50% more tasks join at round 20                                           |
| `failure`                | Zipf 0.8; 20% of tasks leave at round 20                                            |
| `zipf-0.8/t10`, `/t1000` | size scaling                                                                        |
| `*-noisy`                | measurements sampled at 1,000 requests per task per round (`-noisy-low`: 100)       |

Results with weighted-move's defaults against the load-blind `uniform`
balancer (`task sim:matrix`, seed-deterministic, so re-running prints the same
numbers):

| scenario                  | balancer      | tasks    | repl | initial | →target | →achievable | →steady | final  | bound  | final/bound | cum churn | max churn | osc | recoveries  | replicated | peak R |
| ------------------------- | ------------- | -------- | ---- | ------- | ------- | ----------- | ------- | ------ | ------ | ----------- | --------- | --------- | --- | ----------- | ---------- | ------ |
| uniform/t100/r1           | weighted-move | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform/t100/r1           | uniform       | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform/t100/r3           | weighted-move | 100      | 3    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform/t100/r3           | uniform       | 100      | 3    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.6/t100/r1          | weighted-move | 100      | 1    | 1.45    | 1       | 1           | 1       | 1.049  | 1.000  | 1.049       | 0.0088    | 0.0088    | no  | -           | 0          | 1      |
| zipf-0.6/t100/r1          | uniform       | 100      | 1    | 1.49    | never   | never       | 0       | 1.488  | 1.000  | 1.488       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.6/t100/r3          | weighted-move | 100      | 3    | 1.45    | 1       | 1           | 1       | 1.049  | 1.000  | 1.049       | 0.0088    | 0.0088    | no  | -           | 0          | 1      |
| zipf-0.6/t100/r3          | uniform       | 100      | 3    | 1.49    | never   | never       | 0       | 1.488  | 1.000  | 1.488       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.8/t100/r1          | weighted-move | 100      | 1    | 3.08    | never   | 1           | 3       | 2.085  | 2.085  | 1.000       | 0.0206    | 0.0104    | no  | -           | 0          | 1      |
| zipf-0.8/t100/r1          | uniform       | 100      | 1    | 3.35    | never   | never       | 0       | 3.347  | 2.085  | 1.605       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.8/t100/r3          | weighted-move | 100      | 3    | 3.08    | 1       | 1           | 1       | 1.050  | 1.000  | 1.050       | 0.0380    | 0.0380    | no  | -           | 2          | 3      |
| zipf-0.8/t100/r3          | uniform       | 100      | 3    | 3.35    | never   | never       | 0       | 3.347  | 1.000  | 3.347       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.0/t100/r1          | weighted-move | 100      | 1    | 8.64    | never   | 1           | 1       | 7.865  | 7.858  | 1.001       | 0.0102    | 0.0102    | no  | -           | 0          | 1      |
| zipf-1.0/t100/r1          | uniform       | 100      | 1    | 9.35    | never   | never       | 0       | 9.348  | 7.858  | 1.190       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.0/t100/r3          | weighted-move | 100      | 3    | 8.64    | never   | 1           | 2       | 2.622  | 2.619  | 1.001       | 0.0328    | 0.0314    | no  | -           | 7          | 3      |
| zipf-1.0/t100/r3          | uniform       | 100      | 3    | 9.35    | never   | never       | 0       | 9.348  | 2.619  | 3.569       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.2/t100/r1          | weighted-move | 100      | 1    | 19.14   | never   | 0           | 1       | 18.661 | 18.658 | 1.000       | 0.0102    | 0.0102    | no  | -           | 0          | 1      |
| zipf-1.2/t100/r1          | uniform       | 100      | 1    | 20.21   | never   | never       | 0       | 20.206 | 18.658 | 1.083       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.2/t100/r3          | weighted-move | 100      | 3    | 19.14   | never   | 1           | 2       | 6.221  | 6.219  | 1.000       | 0.0344    | 0.0322    | no  | -           | 11         | 3      |
| zipf-1.2/t100/r3          | uniform       | 100      | 3    | 20.21   | never   | never       | 0       | 20.206 | 6.219  | 3.249       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.5/t100/r1          | weighted-move | 100      | 1    | 36.64   | never   | 0           | 0       | 36.644 | 36.454 | 1.005       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.5/t100/r1          | uniform       | 100      | 1    | 37.63   | never   | 0           | 0       | 37.634 | 36.454 | 1.032       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.5/t100/r3          | weighted-move | 100      | 3    | 36.64   | never   | 1           | 2       | 12.152 | 12.151 | 1.000       | 0.0344    | 0.0322    | no  | -           | 11         | 3      |
| zipf-1.5/t100/r3          | uniform       | 100      | 3    | 37.63   | never   | never       | 0       | 37.634 | 12.151 | 3.097       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-10/t100/r1         | weighted-move | 100      | 1    | 10.90   | never   | 1           | 1       | 10.018 | 10.000 | 1.002       | 0.0098    | 0.0098    | no  | -           | 0          | 1      |
| hotkey-10/t100/r1         | uniform       | 100      | 1    | 10.90   | never   | never       | 0       | 10.900 | 10.000 | 1.090       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-10/t100/r3         | weighted-move | 100      | 3    | 10.90   | never   | 1           | 1       | 3.339  | 3.333  | 1.002       | 0.0300    | 0.0300    | no  | -           | 1          | 3      |
| hotkey-10/t100/r3         | uniform       | 100      | 3    | 10.90   | never   | never       | 0       | 10.900 | 3.333  | 3.270       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-30/t100/r1         | weighted-move | 100      | 1    | 30.70   | never   | 0           | 1       | 30.014 | 30.000 | 1.000       | 0.0098    | 0.0098    | no  | -           | 0          | 1      |
| hotkey-30/t100/r1         | uniform       | 100      | 1    | 30.70   | never   | 0           | 0       | 30.700 | 30.000 | 1.023       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-30/t100/r3         | weighted-move | 100      | 3    | 30.70   | never   | 1           | 1       | 10.005 | 10.000 | 1.000       | 0.0300    | 0.0300    | no  | -           | 1          | 3      |
| hotkey-30/t100/r3         | uniform       | 100      | 3    | 30.70   | never   | never       | 0       | 30.700 | 10.000 | 3.070       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-50/t100/r1         | weighted-move | 100      | 1    | 50.50   | never   | 0           | 1       | 50.010 | 50.000 | 1.000       | 0.0098    | 0.0098    | no  | -           | 0          | 1      |
| hotkey-50/t100/r1         | uniform       | 100      | 1    | 50.50   | never   | 0           | 0       | 50.500 | 50.000 | 1.010       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-50/t100/r3         | weighted-move | 100      | 3    | 50.50   | never   | 1           | 1       | 16.670 | 16.667 | 1.000       | 0.0300    | 0.0300    | no  | -           | 1          | 3      |
| hotkey-50/t100/r3         | uniform       | 100      | 3    | 50.50   | never   | never       | 0       | 50.500 | 16.667 | 3.030       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-cooling/t100/r1    | weighted-move | 100      | 1    | 30.70   | never   | 0           | 1       | 1.020  | 1.000  | 1.020       | 0.0098    | 0.0098    | no  | 1x: 1/0     | 0          | 1      |
| hotkey-cooling/t100/r1    | uniform       | 100      | 1    | 30.70   | never   | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | 1x: 1/0     | 0          | 1      |
| hotkey-cooling/t100/r3    | weighted-move | 100      | 3    | 30.70   | never   | 1           | 1       | 1.040  | 1.000  | 1.040       | 0.0300    | 0.0300    | no  | 1x: 1/0     | 0          | 3      |
| hotkey-cooling/t100/r3    | uniform       | 100      | 3    | 30.70   | never   | never       | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | 1x: 1/0     | 0          | 1      |
| hotrange/t100/r1          | weighted-move | 100      | 1    | 10.50   | 2       | 2           | 2       | 1.050  | 1.000  | 1.050       | 0.0417    | 0.0392    | no  | -           | 0          | 1      |
| hotrange/t100/r1          | uniform       | 100      | 1    | 44.42   | never   | never       | 0       | 44.418 | 1.000  | 44.418      | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotrange/t100/r3          | weighted-move | 100      | 3    | 10.50   | 2       | 2           | 2       | 1.050  | 1.000  | 1.050       | 0.0916    | 0.0890    | no  | -           | 0          | 3      |
| hotrange/t100/r3          | uniform       | 100      | 3    | 44.42   | never   | never       | 0       | 44.418 | 1.000  | 44.418      | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotspot-shift/t100/r1     | weighted-move | 100      | 1    | 10.50   | 2       | 2           | 1       | 1.049  | 1.000  | 1.049       | 0.0392    | 0.0392    | no  | 5x: 3/3     | 0          | 1      |
| hotspot-shift/t100/r1     | uniform       | 100      | 1    | 50.03   | never   | never       | 0       | 43.128 | 1.000  | 43.128      | 0.0000    | 0.0000    | no  | 5x: never/0 | 0          | 1      |
| hotspot-shift/t100/r3     | weighted-move | 100      | 3    | 10.50   | 2       | 2           | 2       | 1.050  | 1.000  | 1.050       | 0.0900    | 0.0888    | no  | 5x: 3/3     | 0          | 3      |
| hotspot-shift/t100/r3     | uniform       | 100      | 3    | 50.03   | never   | never       | 0       | 43.128 | 1.000  | 43.128      | 0.0000    | 0.0000    | no  | 5x: never/0 | 0          | 1      |
| capacity-mixed/t100/r1    | weighted-move | 100      | 1    | 5.16    | never   | 1           | 2       | 1.156  | 1.112  | 1.040       | 0.0448    | 0.0342    | no  | -           | 0          | 1      |
| capacity-mixed/t100/r1    | uniform       | 100      | 1    | 4.05    | never   | never       | 0       | 4.049  | 1.112  | 3.642       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| capacity-mixed/t100/r3    | weighted-move | 100      | 3    | 5.16    | 1       | 1           | 1       | 1.050  | 1.000  | 1.050       | 0.0444    | 0.0444    | no  | -           | 1          | 2      |
| capacity-mixed/t100/r3    | uniform       | 100      | 3    | 4.05    | never   | never       | 0       | 4.049  | 1.000  | 4.049       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| scale-out/t100/r1         | weighted-move | 100->150 | 1    | 3.08    | never   | 1           | 3       | 3.128  | 3.128  | 1.000       | 0.0206    | 0.0104    | no  | 1x: never/0 | 0          | 1      |
| scale-out/t100/r1         | uniform       | 100->150 | 1    | 3.35    | never   | never       | 0       | 5.020  | 3.128  | 1.605       | 0.0000    | 0.0000    | no  | 1x: never/0 | 0          | 1      |
| scale-out/t100/r3         | weighted-move | 100->150 | 3    | 3.08    | 1       | 1           | 1       | 1.049  | 1.043  | 1.007       | 0.0380    | 0.0748    | no  | 1x: 2/2     | 4          | 3      |
| scale-out/t100/r3         | uniform       | 100->150 | 3    | 3.35    | never   | never       | 0       | 5.020  | 1.043  | 4.816       | 0.0000    | 0.0000    | no  | 1x: never/0 | 0          | 1      |
| failure/t100/r1           | weighted-move | 100->80  | 1    | 3.08    | never   | 1           | 3       | 1.668  | 1.668  | 1.000       | 0.0206    | 0.2021    | no  | 1x: never/2 | 0          | 1      |
| failure/t100/r1           | uniform       | 100->80  | 1    | 3.35    | never   | never       | 0       | 3.080  | 1.668  | 1.847       | 0.0000    | 0.2000    | no  | 1x: never/1 | 0          | 1      |
| failure/t100/r3           | weighted-move | 100->80  | 3    | 3.08    | 1       | 1           | 1       | 1.046  | 1.000  | 1.046       | 0.0380    | 0.1988    | no  | 1x: 2/2     | 2          | 3      |
| failure/t100/r3           | uniform       | 100->80  | 3    | 3.35    | never   | never       | 0       | 3.080  | 1.000  | 3.080       | 0.0000    | 0.2000    | no  | 1x: never/1 | 0          | 1      |
| hotkey-30/t100/r8         | weighted-move | 100      | 8    | 30.70   | never   | 1           | 1       | 3.752  | 3.750  | 1.000       | 0.0800    | 0.0800    | no  | -           | 1          | 8      |
| hotkey-30/t100/r8         | uniform       | 100      | 8    | 30.70   | never   | never       | 0       | 30.700 | 3.750  | 8.187       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-cooling/t100/r8    | weighted-move | 100      | 8    | 30.70   | never   | 1           | 1       | 1.040  | 1.000  | 1.040       | 0.0800    | 0.0800    | no  | 1x: 1/2     | 0          | 8      |
| hotkey-cooling/t100/r8    | uniform       | 100      | 8    | 30.70   | never   | never       | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | 1x: 1/0     | 0          | 1      |
| zipf-0.8/t10/r1           | weighted-move | 10       | 1    | 1.18    | 1       | 1           | 1       | 1.044  | 1.000  | 1.044       | 0.0120    | 0.0120    | no  | -           | 0          | 1      |
| zipf-0.8/t10/r1           | uniform       | 10       | 1    | 1.22    | never   | never       | 0       | 1.222  | 1.000  | 1.222       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.8/t10/r3           | weighted-move | 10       | 3    | 1.18    | 1       | 1           | 1       | 1.044  | 1.000  | 1.044       | 0.0120    | 0.0120    | no  | -           | 0          | 1      |
| zipf-0.8/t10/r3           | uniform       | 10       | 3    | 1.22    | never   | never       | 0       | 1.222  | 1.000  | 1.222       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.8/t1000/r1         | weighted-move | 1000     | 1    | 21.56   | never   | 0           | 1       | 20.872 | 20.850 | 1.001       | 0.0010    | 0.0010    | no  | -           | 0          | 1      |
| zipf-0.8/t1000/r1         | uniform       | 1000     | 1    | 22.87   | never   | never       | 0       | 22.874 | 20.850 | 1.097       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-0.8/t1000/r3         | weighted-move | 1000     | 3    | 21.56   | never   | 1           | 1       | 6.965  | 6.950  | 1.002       | 0.0039    | 0.0039    | no  | -           | 44         | 3      |
| zipf-0.8/t1000/r3         | uniform       | 1000     | 3    | 22.87   | never   | never       | 0       | 22.874 | 6.950  | 3.291       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform-noisy/t100/r1     | weighted-move | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform-noisy/t100/r1     | uniform       | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| zipf-1.0-noisy/t100/r1    | weighted-move | 100      | 1    | 8.64    | never   | 1           | 1       | 7.893  | 7.858  | 1.005       | 0.0092    | 0.0092    | no  | -           | 0          | 1      |
| zipf-1.0-noisy/t100/r1    | uniform       | 100      | 1    | 9.35    | never   | never       | 0       | 9.348  | 7.858  | 1.190       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| hotkey-30-noisy/t100/r1   | weighted-move | 100      | 1    | 30.70   | never   | 0           | 1       | 30.014 | 30.000 | 1.000       | 0.0098    | 0.0098    | no  | -           | 0          | 1      |
| hotkey-30-noisy/t100/r1   | uniform       | 100      | 1    | 30.70   | never   | 0           | 0       | 30.700 | 30.000 | 1.023       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform-noisy-low/t100/r1 | weighted-move | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |
| uniform-noisy-low/t100/r1 | uniform       | 100      | 1    | 1.00    | 0       | 0           | 0       | 1.000  | 1.000  | 1.000       | 0.0000    | 0.0000    | no  | -           | 0          | 1      |

## The closed loop through the real system

`TestEquilibriumClosedLoop` (`task sim:e2e`; an `integration`-tagged test in
`internal/app`, so `task test:integration` and `task ci` run it too, on its own
after the other packages: beside them it measures the runner's spare CPU rather
than the balancer) runs the real
control plane on embedded Postgres, with the real composition graph and API
keys, ten real Rangelets and a real Router. A seeded Zipf generator (s = 0.9
over 100,000 keys; the hottest key is 4.5% of load against a 10% fair share,
so the bound is 1.00) sends up to 80,000 requests per wall-clock second.
The Router routes each one and the receiving Rangelet records it. Rebalancing
runs every second with weighted-move's defaults, and heartbeats every 200 ms.
The test uses a 10-second TTL so a busy CI runner does not turn a delayed
heartbeat into a simulated task loss; the task in the final phase leaves by
explicit deregistration. Each round's imbalance is the **actual** share of
requests each task received. The test keeps a 1.15 target for sampled traffic
and watch propagation, and checks that subsequent rounds move at most 2%
of the key space, with at most one correction over the 0.5% steady threshold.

| Phase                             | Rounds to target | Rounds to steady | Seconds to confirm steady |
| --------------------------------- | ---------------- | ---------------- | ------------------------- |
| Bootstrap skew                    | 2                | 1–3              | 6–8                       |
| Hot keys move (`user:` → `acct:`) | 2–3              | 2–10             | 7–15                      |
| One task leaves                   | 1                | 1–3              | 6–8                       |

Five local runs with `-race` and `GOMAXPROCS=2` passed the tighter churn
assertion. Final imbalance was 1.021–1.055; runs took 31–39 seconds each.

## What the results say

**All weighted-move rows finish within 5% of their lower bound**, with no
observed oscillation, including the noisy rows. Both noisy uniform scenarios
are steady from bootstrap with zero churn. A reachable target is reached in
1–2 rounds from the bootstrap and in 2–3 rounds after the catalog's disturbances.

**Hot keys, not the balancer, set the plateau.** With one replica, a key
carrying _p_% of the load pins one task at _p_/(100/N) times the mean:
`hotkey-30` at 100 tasks plateaus at 30.0, exactly its bound. Zipf over 100,000
keys is hot-key-bound at 100 tasks from s = 0.8 upward: the top key carries
2.1% of load at s = 0.8 (bound 2.09) and 36% at s = 1.5. More tasks make it
worse (Zipf 0.8 at 1,000 tasks: bound 20.9), and fewer make it better (at 10
tasks it balances to 1.04). The only cure is **replicas**: max_replicas 3
divides the bound by three (`hotkey-30` 30 → 10, `zipf-1.0` 7.9 → 2.6), eight
by eight (`hotkey-30` → 3.75), and weighted-move finds the replicated optimum
in one round, replicating only the hot ranges ([below](#hot-range-replication)). Hot-key-bound
scenarios report "never" for rounds to target; read rounds to achievable and
final/bound instead.

**Continuous hot spots are fully fixable.** Half the load on 0.1% of the key
space (`hotrange`) starts at imbalance 10.5 and is balanced (1.05) in 2 rounds:
phase 5 splits the hot ranges so phase 4 can spread them. When the hot spot
jumps (`hotspot-shift`), each of its five moves is recovered in 3 rounds,
spending 0.2–5% of the key space.

**Capacity and membership.** `capacity-mixed` balances utilization to within
4% of its bound. After a 50% scale-out, newcomers join idle, so imbalance spikes
for one round and is recovered in 2. After a 20% failure, orphan repair is free
of budget (20% churn, all forced), and balance is back in 2 rounds with
replicas. With one replica, scale-out and failure are bound by Zipf 0.8's hot
key, whose bound rises with the task count.

**Size.** The 1,000-task Zipf 0.8 runs now settle after one round instead of 28. The extra rounds used to spend about 27% cumulative key churn on range
cleanup without a material improvement. Both replica settings still finish
within 0.1% of the lower bound.

## Hot-range replication

With `max_replicas > min_replicas` weighted-move replicates only ranges hotter
than any task can hold, and removes the replicas once they cool
([design](design/hot-range-replication.md)). The catalog shows both halves:

| scenario              | repl | final  | bound  | replicated at the end | peak R | cumulative churn |
| --------------------- | ---- | ------ | ------ | --------------------- | ------ | ---------------- |
| `hotkey-30/t100`      | 1    | 30.014 | 30.000 | 0                     | 1      | 0.0098           |
| `hotkey-30/t100`      | 3    | 10.005 | 10.000 | 1                     | 3      | 0.0300           |
| `hotkey-30/t100`      | 8    | 3.752  | 3.750  | 1                     | 8      | 0.0800           |
| `hotkey-cooling/t100` | 8    | 1.040  | 1.000  | 0                     | 8      | 0.0800           |
| `hotrange/t100`       | 3    | 1.050  | 1.000  | 0 (v0.6.0: 2,505)     | 3      | 0.0900           |
| `hotspot-shift/t100`  | 3    | 1.049  | 1.000  | 0 (v0.6.0: 2,203)     | 3      | 0.0904           |
| `zipf-0.8/t100`       | 3    | 1.050  | 1.000  | 2 (v0.6.0: 384)       | 3      | 0.0384           |

- **Bounded with replicas, not without.** One key with 30% of the load pins
  the job at its bound in every row: 30× the mean with one replica (the bound
  grows with the task count, _p·N_), 10× with three, 3.75× with eight. The
  replicated optimum is reached in the first rebalance.
- **Replicas come and go.** In `hotkey-cooling/t100/r8` the key's range holds
  8 replicas from round 0 to 30; the round after the key cools (load is
  measured one round late) it is back to one, and no range is replicated
  again. The job is steady 2 rounds after the change, at 1.04.
- **Asymmetric.** A continuous hot spot that splitting can fix ends with no
  replicated range; v0.6.0's phase 4 replicated any range it found convenient
  and never took a replica back, leaving thousands. Every `/r1` row of the
  matrix is unchanged, number for number. Heavier skews replicate every key
  hotter than a task's fair share and nothing else: 7 ranges for Zipf 1.0
  at 100 tasks, 11 for Zipf 1.2 and 1.5, 44 for Zipf 0.8 at 1,000 tasks
  (where the fair share is 0.1%).
- **Isolating a key.** Phase 5 keeps halving the hot key's range (11 times a
  round here) until it is one key wide; the cold pieces inherit its replicas
  and lose them the next round. In `hotkey-30/t100/r8` that is 4 rounds with up
  to 2,048 tiny replicated pieces (key churn of order 10⁻⁴), then nothing
  changes.

`ranger sim --workload hotkey --hot-fraction 0.3 --replicas 8 --cool-at 30`
reproduces the cooling run with a per-round trace (`--trace`).

## Findings

The simulator and the closed loop exposed four sources of unnecessary churn.

1. **Load-profile precision bug (fixed).** `balancer.NewLoadProfile` swept
   reported ranges with one running density sum. A one-key range holding a hot
   key is ~10¹⁷ times denser than a wide cold range, so adding and removing its
   density left a rounding residue larger than every cold density after it.
   From there to the end of the key space, ranges were modeled as idle or as
   many times hotter than they were. Weighted-move then merged real load onto
   one task for dozens of rounds: `hotkey-10/t100/r3` went from the optimal 3.3
   to 19.2, and the closed loop sat at 1.2–1.7 for 20+ rounds. The sum is now
   compensated (Neumaier); `TestProfileDensityPrecisionNextToHotKey` pins it.
   This affected the real assigner, not just the simulator.
2. **The balancer saw one heartbeat of load (fixed).** `task_load_reports`
   kept one row per task, overwritten on every heartbeat, so weighted-move
   balanced on the last `heartbeat_interval` (5s) of load whatever the
   `rebalance_interval` (60s). Reports are now a short history (pruned after
   `ranger.load_report_max_age`), and the rangelet load source sums them over
   the job's `rebalance_interval`, or `load_source_params.window`. All tasks
   contribute to the same time span. The source aligns each task's report
   timestamps to its fastest received heartbeat, so delivery jitter doesn't
   create artificial gaps or overlaps. A common divisor lets keys that moved
   mid-window add up correctly.
3. **Sampling noise looked like imbalance.** A perfectly even job of N equal
   tasks measures an imbalance of about `1 + √(2 ln N / λ)` (`sim.NoiseFloor`),
   where λ is the number of requests per task per window. Before sample-aware
   balancing, the two noisy uniform rows churned 11% and 107% over 60 rounds.
   Both now have zero churn. The SDK sends `Range.samples`, the number of
   accepted `RecordLoad` calls, and the source clips counts along with the
   load but does not divide counts by time. Weighted-move triggers at the
   larger of `min_imbalance` and `1 + noise_margin × √(2 ln N / λ)`; for
   unequal capacities it uses the expected count at the smallest task's fair
   share. It also rejects moves whose predicted benefit is smaller than the
   uncertainty of the utilization changes for the range being moved. When
   counts are available, the stopping threshold sits halfway from the trigger
   to 1. This leaves room for the next sample to fluctuate without triggering
   another rebalance. Legacy reports and load sources without counts keep the
   fixed imbalance threshold. The noise estimate assumes independent samples
   with comparable costs; it is not a confidence interval for arbitrary
   distributions of byte or CPU costs.
4. **Paid merges continued after a hot-key plateau.** Previously, if the
   hottest indivisible key kept imbalance above `min_imbalance`, the balancer
   spent `merge_churn` even when it couldn't improve on its last round.
   Weighted-move now discards the paid merge/move result unless projected
   imbalance falls below the trigger or improves by appreciably more than
   floating-point noise (`min_improvement`, 1% relative by default). A move
   that reduces aggregate utilization spread without raising the peak also
   counts, so a tight budget can relieve tied hot tasks one round at a time.
   The balancer keeps ownership-preserving merges and splits to improve measurement resolution
   without moving keys. Membership repair and the hard range-cap path still
   run independently.

## Tuning

Measured with the commands shown (100 tasks unless stated).

| Knob                                                             | Effect on rounds to equilibrium                                                                                                                                                                              | Effect on churn                                                                                                          | Evidence                                                                                              |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `move_churn` (9%)                                                | Binds only when a lot of load must move at once. After a 50% scale-out (Zipf 0.6), recovery takes 9 rounds at 2%, 3 at 9% and 2 at 30%. For the catalog's skews it changes nothing: 2–4% per round suffices. | Per-round churn is capped by it; total churn to recover is the same (17.5% for the scale-out).                           | `ranger sim --workload zipf --zipf-s 0.6 --join-at 20 --join-frac 0.5 --param move_churn=0.02`        |
| `min_imbalance` (1.05)                                           | The final imbalance lands just under it: 1.010, 1.018, 1.049, 1.097 at 1.01, 1.02, 1.05, 1.10. At 1.2 a Zipf-0.6 job is left at 1.196, never reaching a 1.10 target.                                         | Lower costs more: Zipf 0.6 spends 1.7%, 1.3%, 0.9%, 0.3% of the key space.                                               | `ranger sim --scenario 'zipf-0.6/t100/r1' --param min_imbalance=1.01`                                 |
| `noise_aware` (`true`), `noise_margin` (1.5)                     | Raise the trigger by the estimated sampling error when counts are available. A larger margin waits for stronger evidence of a skew.                                                                          | At 100 and 1,000 samples/task, the default removes all churn from the noisy uniform cases.                               | `ranger sim --scenario 'uniform-noisy*'`; compare with `--param noise_aware=false`.                   |
| Load window (`load_source_params.window`, sim `--window-rounds`) | A longer window reacts later: a hot spot move is recovered in 3 rounds with a 1-round window, 9 with an 8-round one.                                                                                         | Averages noise down by √rounds: churn spent chasing noise at λ = 100 drops from 56% to 7% of the key space.              | `TestLongerWindowAveragesNoise`                                                                       |
| `merge_churn` (1%), `min_improvement` (1%)                       | The budget caps the paid merge pass. The improvement guard avoids spending it at a plateau.                                                                                                                  | `zipf-1.0/t100/r3` now settles in 1 round with 3.1% churn, down from 17 rounds and 17.9% churn.                          | `ranger sim --scenario 'zipf-1.0/t100/r3'`; compare with `--param min_improvement=0`.                 |
| `max_replicas`                                                   | Divides the hot-key bound by the replica count. Replicated optima are found in 1–2 rounds.                                                                                                                   | Replicas cost key churn (a new replica loads the range) and memory on every replica.                                     | the matrix, `/r1` vs `/r3` vs `/r8` rows                                                              |
| `replicate_above` (1.0), `unreplicate_below` (0.5)               | Only ranges above `replicate_above` × a task's fair load gain replicas; cooled ones lose them the round after. 0/0 is the paper's ungated phase 4.                                                           | Fewer replicas, slightly more key churn: warm ranges are reassigned rather than replicated (`zipf-0.8/r3` 3.8% vs 2.1%). | `ranger sim --scenario 'hotspot-shift/t100/r3' --param replicate_above=0 --param unreplicate_below=0` |

Rules of thumb:

- **Know your bound first.** If one key carries more than 1/N of the load, no
  setting gets below `hottestShare × N / max_replicas`. Raise `max_replicas`,
  or split the key in the application.
- **Prefer a longer window to a smaller noise margin on quiet jobs.** At
  10,000 requests/s over 100 tasks, a 60-second window yields about 6,000
  observations per task and a noise-aware trigger of about 1.059. At 100
  requests per task per window, the trigger is about 1.455: it prevents
  noisy moves but cannot distinguish a small, genuine skew. Raise
  `load_source_params.window` (up to `load_report_max_age`) if the workload
  changes slowly enough to afford the delay.
- **Leave `move_churn` alone** unless you scale out by large fractions and need
  newcomers loaded faster. It caps per-round disruption, not how far the
  balancer can get.
