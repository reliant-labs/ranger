# Slicer (Adya et al., OSDI 2016) — Implementation Digest for Ranger

Source: "Slicer: Auto-Sharding for Datacenter Applications", Adya, Myers, Howell, Elson, Meek,
Khemani, Fulger, Gu, Bhuvanagiri, Hunter, Peon, Kai, Shraer, Merchant (Google), Lev-Ari (Technion).
OSDI '16, pp. 739–753. https://www.usenix.org/system/files/conference/osdi16/osdi16-adya.pdf

The whole paper was read from the text extracted from the PDF.

**Legend.** Every non-trivial statement carries a tag:

- **[P]** stated directly in the paper (section given as §x.y). Quoted phrases are verbatim.
- **[I]** my inference or interpretation. The paper does not say it.
- **[U]** the paper leaves it unspecified. Ranger has to decide it (collected in §9).

---

## 0. One-paragraph summary

[P] Slicer is a general-purpose sharding service. It splits an application's work, keyed by an
application-chosen key, across the tasks of one job in one datacenter. Its goals are to keep every
key available, keep load imbalance low and keep key churn low (Abstract, §2). It separates a
**control plane** (Assigner: collects signals and computes assignments off the critical path) from
a **data plane** (Clerk and Slicelet libraries that route requests from locally cached
assignments). When the Slicer service is down, requests keep flowing on the last cached
assignment (§4.3). Production figures: 2–7M req/s, >20 services, >100,000 connected client and
server processes. The median Slicer-managed workload uses 63% fewer resources than it would with
static sharding (Abstract, §3, §5.1.2).

---

## 1. Data model

### 1.1 Keys and the hashed keyspace

- [P] The application chooses the key. Keys can be fine-grained (user IDs, URLs, usernames) or
  coarse (one language in the speech recognizer) (§1, §2.1).
- [P] A key is "an atomic unit of work placement". All state for one key lives together on the
  task replicas the key is assigned to (§2.1).
- [P] "Slicer hashes each application key into a **63-bit slice key**; each slice in an assignment
  is a range in this hashed keyspace" (§2.1).
  - [U] The paper does not name the hash function. [I] 63 bits suggests a value that fits a
    _signed_ int64 without going negative (Java service), so the space is `[0, 2^63)`.
  - [I] Slices are half-open ranges `[a, c)`. The paper writes splits as "replace a key range
    [a, c) with two ranges [a, b), [b, c)" (§4.4).
- [P] Because Slicer works on ranges, its workload does not depend on the key count. Applications
  create keys without Slicer on the critical path, there is no limit on key count, and keys never
  need to be enumerated (§2.1).
- [P] Hashing spreads clusters of hot application keys roughly uniformly over the hashed space,
  which simplifies load balancing. The cost is lost locality: scans over adjacent keys become
  scattered (§2.1).
- [P] Mitigation for applications that must scan or preload: with few keys, precompute an index
  `hash → key` at each task. With many keys, prefix the storage primary key with the hashed slice
  key, or add a secondary index (§2.2).
- [P] Future work: unhashed, application-defined keys with range sharding to keep locality (§2.2).
- [P] Slicer does not know which keys exist or how much data they hold. Churn is therefore
  measured as a fraction of the keyspace, not in bytes (§5.1.2).

### 1.2 Slices and assignments

- [P] An **assignment** maps key ranges ("slices") to tasks (§2).
- [P] With **key redundancy**, one slice may be assigned to several tasks. A job has a configured
  minimum and maximum number of tasks per key ("min/max redundancy") (§2.1, §4.4).
- [P] Assignments are distributed in **decoded form**: explicit ranges mapped to tasks, not a
  consistent-hashing seed. This keeps client libraries simple and lets them evolve slowly
  (§4.4.4).
- [P] Initial assignment: "divides the keyspace equally among available tasks" (§4.4).
- [P] Assignment size is bounded by the slice-count targets: merge down toward 50 slices per task,
  split up to at most 150 slices per task (§4.4.1).

### 1.3 Generations / versioning

- [P] Each new assignment gets a **monotonic generation number**. The Assigner writes it back to
  storage "transactionally conditioned on overwriting the previously read value" (CAS) (§4.1).
- [P] In consistent mode, the generation number is the value written into the **guard lease**
  (§4.5).
- [U] The paper does not say whether generations are per job or global, or how big they are.
  [I] Per (job, datacenter), int64.

### 1.4 Tasks / jobs

- [P] A **task** is an application process on a multi-tenant host. A **job** is the set of tasks
  of one application in one datacenter (§2).
- [P] Slicer assigns one job in one datacenter at a time. Applications that run in several
  datacenters pick the datacenter with a higher-level global load balancer, then use Slicer to
  pick a task inside it (§2.3, §4.1).
- [P] Slicer does not add or remove tasks. External mechanisms (sometimes humans) do. Slicer only
  redistributes load among the tasks that are available (§4.4).
- [P] Inputs to the Assigner: job size (provisioning), health, and load signals (Fig. 5).

---

## 2. Architecture

```
                 +-----------+   CAS write / watch    +--------------------+
  signals ----->  | Assigner  | <--------------------> | Store (job state,  |
 (job size,       | (multi-DC,|                        | optimistic CC)     |
  health, load)   | preferred |                        +--------------------+
                  | per job)  |                                 ^  slow polling
                  +-----+-----+                                 |
                        | assignments                  +--------+---------+
                        v                              | Backup Distributor|
                  +-------------+                      +--------+---------+
                  | Distributors|  (tier 2; pull model)          |
                  +------+------+                                |
                         | long-lived watch stream                |
           +-------------+--------------+------------------------+
           v                            v
     Clerk (in clients)          Slicelet (in servers)  ---- RPCs (data plane) ---->
```

### 2.1 Components [P] (§2, §4)

- **Slicer Service** (written in Java): the Assigner, the Distributors and the Backup
  Distributor. Libraries exist in C++, Java and Go.
- **Assigner**: collects signals, runs the sharding algorithm, writes assignments to the store,
  and serves Distributors.
- **Distributors**: a tier that fans assignments out to subscribers. Clerks and Slicelets together
  are called **subscribers**.
- **Backup Distributor**: serves assignments by reading the store directly. It is "simple, slowly
  evolving, and mostly independent of the Distributor and Assigner code base."
- **Clerk**: the client library. Maps key → task addresses.
- **Slicelet**: the server library. Tells the task which slices it has gained or lost, measures
  load per slice, and provides the consistency handle API.
- **Store**: "optimistically-consistent storage" holding the job's assignment.
- **Lease manager** (Chubby): used only in strongly consistent mode, with 3 locks per job (§4.5).

### 2.2 Multiple Assigners and leader selection [P] (§4.1)

- Assigners run in several datacenters. "Any Assigner may generate an assignment for any job in
  any datacenter."
- Convergence protocol: read the stored assignment → generate a new one → give it generation+1 →
  CAS-write it conditioned on the previously read value. If the CAS fails, discard the new
  assignment, re-read, and retry.
- In steady state only one **preferred Assigner** works on a job. Each Assigner periodically polls
  the global load balancer to learn whether it is network-closest to the job, and therefore
  preferred. This is eventually consistent, so two Assigners can briefly both be preferred. They
  then thrash, but CAS prevents divergence.
- Failover: in a test with 2 Assigners, after the active one was killed the other was initialized
  **17.1 s** later (σ = 2.7 s). That delay is the poll period for preferred-Assigner checks
  (§5.2.2).
- [P] The logic that identifies the preferred Assigner lives in the Distributor tier, not in
  subscriber libraries (§4.2).
- [P] A recovering Assigner must be able to read the previous assignment, because a profitable
  reassignment depends on it. This is why stateless consistent hashing was dropped (§4.4.4).

### 2.3 Assignment propagation [P] (§4.2)

- Two-tier tree: Assigner → Distributors → subscribers. Nothing prevents a third tier.
- **Pull model**: a subscriber asks a Distributor for a job's assignment. On a miss, the
  Distributor asks the Assigner, which generates the assignment and distributes it.
- Each Clerk and Slicelet keeps a **long-lived stream** to the Distributor service, routed to the
  nearest available instance by the standard load balancer. [I] This is a watch/subscribe stream
  that pushes new generations.
- Distribution is **asynchronous**. Affinity-mode apps tolerate temporary inconsistency, and
  consistent-mode apps rely on a separate control channel (leases).
- Distributors run in the same datacenters as Assigners and tolerate the WAN traffic, to keep
  administration simple.
- Rejected: peer-to-peer distribution among customer tasks. It would have put too much logic into
  customer binaries.
- Scale claim: "an Assigner can serve 10^4 Distributors, and a Distributor 10^4 subscribers" (§6).
- Latency: 95% of assignments reach subscribers within **1.7 s**, 99% within **5.9 s**, 99.9%
  within **9.0 s** of the Assigner emitting them (Fig. 10).

### 2.4 Caching and failure handling [P] (§4.3)

Degradation ladder, from best to worst:

1. **Normal**: preferred Assigner plus Distributors.
2. **Assigner failover**: any Assigner can take over. Geographic diversity covers machine,
   datacenter and network failures.
3. **Backup Distributor only**: the system becomes **static sharding on slightly stale load and
   health information**. It needs only (1) the linked libraries, (2) the Backup Distributor and
   (3) a valid assignment in persistent storage. It does not react to load or task failure. "A
   stopgap until an on-call engineer restores" the service.
4. **Service-independent mode**: every Slicer component is down. Requests keep flowing on the
   assignment cached in the libraries. The limitations of (3) apply, and in addition new or
   restarted clients cannot initialize.

Other points:

- [P] Fate-shared storage placement is possible but not used in production: store the assignment
  and run an Assigner in the job's own datacenter so the job survives a partition of that
  datacenter.
- [P] Experiment (§5.2.2): the Assigner was killed for 2 h under power-law load on 20 tasks.
  Balance degraded because the assignment stagnated, but it stayed better than uniform static
  sharding. After restore, balance matched pre-failure levels.
- [P] Comparison with Centrifuge: when Centrifuge's manager is down, all leases expire and no RPCs
  flow. Slicer's assignments stay valid (§6).
- [U] The paper does not say how a task reports health, how fast a dead task is detected, or how
  the Clerk combines an assignment with local health. [P] It does say Stubby "selects a healthy
  task from the set of Slicer-provided candidates" and selection fails only if all candidates are
  unhealthy or no assignment is available (§5.1.1).

---

## 3. APIs

### 3.1 Slicelet (server) — Fig. 3 [P]

```java
interface Slicelet {
  boolean isAffinitizedKey(String key);
  Opaque  getSliceKeyHandle(String key);
  boolean isAssignedContinuously(Opaque handle);
}
interface SliceletListener {
  void onChangedSlices(List<Slice> assigned, List<Slice> unassigned);
}
```

- **Ignoring the API entirely is valid.** For example, the Flywheel cache answers whatever
  arrives, and Slicer only improves its hit rate (§2.2).
- `SliceletListener.onChangedSlices` tells the task when slices arrive and leave, so it can
  prefetch and garbage-collect state (e.g. speech models).
- `isAffinitizedKey(key)`: is this key currently assigned to me? Used to detect misrouted
  requests, e.g. to bounce a request when a client retry is cheaper than handling it on the wrong
  server (§2.2, §3.3).
- `getSliceKeyHandle(key)` is called when a request arrives. `isAssignedContinuously(handle)` is
  called **before externalizing the result**. Together they check that the key stayed assigned
  for the whole interval. A check at start and end is not enough, because the key may have been
  unassigned and reassigned in between. A handle may be cached across requests, e.g. for a user's
  inbox during a session. Inspired by Centrifuge.
  - Measured cost: `getSliceKeyHandle` **153 µs**, `isAssignedContinuously` **94 µs** (§5.2.5).
    [I] These are slow for a local call, so they probably involve lease checks or locking. Ranger
    should aim for sub-µs.
  - [I] Handle = (slice or key hash, the assignment generation or lease epoch at acquisition).
    `isAssignedContinuously` is true iff the slice has never left this task's held, lease-valid
    assignment since that point.
- **Custom load**: "An extension to the API of Figure 3 lets tasks report a custom load metric."
  [U] Its signature is not given (§2.2).
- **Automatic load**: by default the Slicelet integrates with the RPC layer (Stubby) to count
  request rate per slice transparently (§2.2).

### 3.2 Clerk (client) — Fig. 4 [P]

```java
interface Clerk {
  Set<Addr> getAssignedTasks(String key);
}
```

- Most applications never call this directly. They use transparent integration instead (§2.3):
  - **Stubby RPC**: an extra slice-key argument per RPC makes Stubby pick the task from Slicer's
    assignment instead of round-robin. Combined with the global load balancer, the balancer picks
    the datacenter and Slicer picks the task within it.
  - **GFE (HTTP proxy)**: any routing feature extracted from a request (URL, parameter, cookie,
    header) can serve as the slice key.
- [U] When a key has several tasks, the paper does not say how the client picks one. [I] Likely a
  random healthy member, or a hash of the client. Ranger should spread load evenly across replicas
  (see §7).
- [P] Clerks need no lease even in consistent mode. A stale Clerk only causes a misrouted request
  that bounces back and is retried (§4.5).

---

## 4. Load reporting and metrics

- [P] Balanced metric: **request rate (req/s)** by default, **task CPU utilization**, or an
  **application-specified custom metric** (§2.2, §4.4.2).
- [P] Request rate is tracked automatically per slice by the Slicelet's RPC integration (§2.2,
  §4.4).
- [P] Load flows through Google's monitoring system with a **1 min delay**. Slicer uses a **5 min
  load observation window** (§5.2.3).
- [P] **Load imbalance** = max task load / mean task load. 1.0 is perfect (§4.4). The worst
  imbalance Slicer can cause is `n / r` (n = task count, r = minimum redundancy). Example: n = 10,
  r = 2 gives 5 (§4.4).
- [P] **Key churn** = "the fraction of the key space affected by reassignment" (§4.4). In
  production reporting it is summed over key-moves: one key moving 10 times counts like 10 keys
  moving once (§5.1.2, Fig. 7, "fraction of keyspace loaded per hour").
- [P] **Rebalancing suppression**: when balancing CPU and max task load is **< 25%** ("an
  arbitrary threshold"), Slicer does not rebalance, because churn would be waste (§4.4.2).
  Underloaded jobs therefore behave like static sharding (§5.1.2).
- [U] How per-slice load is attributed when the metric is task CPU (CPU is per task, not per
  slice). [I] Distribute task CPU over its slices in proportion to their request counts, or let
  the app report per-key cost.
- [U] How the load of a replicated slice is split among replicas. [I] Each replica's measured
  share is attributed to that replica's task. For what-if planning, assume load is divided equally
  among replicas (consistent with "redundantly assigning the slice ... to spread the load").
- [U] How a new split slice's load is estimated before fresh measurements exist. [I] Divide by
  keyspace fraction, i.e. assume load is uniform within the slice. The paper says splitting
  "captures finer-grained load measurements" in later rounds.
- [U] The trigger: "when Slicer determines that resharding is necessary, due to changing load
  metrics or changes to the set of tasks". No threshold is given beyond the CPU < 25% suppression.
- [U] Smoothing (EWMA vs plain window average). [P] One 5-minute window is often not enough to
  restore balance fully, because the first observation underestimates the shift unless the shift
  happens early in the window (§5.2.3).
- [P] Heterogeneity limitation: request-rate balancing ignores that tasks differ in capacity. CPU
  balancing adjusts for it automatically (§4.4.3).
- [P] Memory limitation: packing many cold, memory-heavy keys onto one task can exhaust its
  memory. Memory constraints are future work (§4.4.3).

---

## 5. Load-balancing algorithm: weighted-move (§4.4.1) [P unless tagged]

### 5.1 Goals and operations [P]

- Primary goal: minimize peak load, i.e. imbalance. Respect min/max tasks-per-key. Limit churn
  (§4.4).
- Operations available: reassign a slice, add a replica, remove a replica, split a slice, merge
  adjacent slices (§4.4, §6).
- Merging works by first assigning adjacent cool slices to the same task(s), then merging their
  representations into one range (§4.4).

### 5.2 The phases, as stated [P]

1. Reassign keys away from tasks that are no longer part of the job.
2. Increase or decrease key redundancy to satisfy configured constraints.
3. **Merge adjacent cold slices**, moving one onto the same task as the other. Continue while
   **all** of the following hold:
   - (a) there are **more than 50 slices per task** in aggregate (total slices / tasks > 50);
   - (b) the merged slice's load is **below the mean slice load**;
   - (c) the merge does not push the receiving task's load **above the maximum task load**;
   - (d) **no more than 1% of the keyspace** has moved (in this phase).
4. **Weighted moves**: weight = (reduction in load imbalance for the affected tasks) / (key
   churn). Apply moves in descending weight order until the **churn budget of 9% of the
   keyspace** is used up. In each iteration only moves that affect the **hottest task** can lower
   imbalance. For each slice on the hottest task, three moves are considered:

   - **reassign** the slice to the coldest task (displaces the load);
   - **add a replica** on the coldest task (spreads the load);
   - **remove a replica** of the slice from the hottest task (pushes its load onto the existing
     assignees).

   Moves that would break the min/max redundancy config are disqualified. Take the best move
   greedily and repeat. The hottest task can change between iterations.

5. **Split hot slices** without changing their task assignment. Continue while (a) the slice is
   **at least 2× as hot as the mean slice** and (b) there are **fewer than 150 slices per task**
   in aggregate. Splitting yields finer measurements and new move options next round.

[P] The constants (50–150 slices/task, 1% and 9% churn) "were chosen by observing existing
applications". The system seems "not very sensitive" to them, but sensitivity was not measured.
Future work: estimate churn cost per application.

### 5.3 Executable pseudocode (my reconstruction; [I] wherever the paper is silent)

```text
const SPACE        = 2^63
const MERGE_TARGET = 50      # slices/task floor for merging     [P]
const SPLIT_CAP    = 150     # slices/task ceiling for splitting  [P]
const MERGE_CHURN  = 0.01    # fraction of keyspace, phase 3      [P]
const MOVE_CHURN   = 0.09    # fraction of keyspace, phase 4      [P]
const SPLIT_HOT    = 2.0     # x mean slice load                  [P]
const CPU_SUPPRESS = 0.25    # skip if CPU metric and max < 25%   [P]

types:
  Slice   { lo, hi: uint63; tasks: set<TaskID>; load: float }   # load = measured, whole slice
  share(s, t) = s.load / |s.tasks|                               # [I] equal split among replicas
  taskLoad(t) = Σ_{s : t ∈ s.tasks} share(s, t)
  width(s)    = (s.hi - s.lo) / SPACE                            # churn unit [I]
  churn of a move = width of the slice whose (slice→task) membership changes on a newly
                    gaining task  [I: count keys a task must newly load; removing a replica
                    arguably costs ~0 load-churn but the paper counts "keyspace affected" —
                    choose and document]

function Rebalance(prev: Assignment, live: set<TaskID>, load: per-slice loads, cfg):
  A := copy(prev); A.generation := prev.generation + 1

  if cfg.metric == CPU and max_t taskLoad(t) < CPU_SUPPRESS and live == tasks(prev):
      return prev                                                # §4.4.2

  # Phase 1: dead tasks
  for s in A.slices: s.tasks := s.tasks ∩ live
  for s in A.slices where |s.tasks| < cfg.minReplicas:
      while |s.tasks| < cfg.minReplicas:
          s.tasks += argmin_{t ∈ live \ s.tasks} taskLoad(t)      # [I] coldest first
  # Phase 2: redundancy config
  for s in A.slices:
      while |s.tasks| > cfg.maxReplicas: s.tasks -= argmax_{t∈s.tasks} taskLoad(t)   # [I]
      while |s.tasks| < cfg.minReplicas: s.tasks += coldest task not in s.tasks

  # Phase 3: merge adjacent cold slices
  moved := 0
  meanSlice := Σ load / |A.slices|                              # [I] recomputed per merge or fixed?
  maxTask   := max_t taskLoad(t)
  for each adjacent pair (x, y) in ascending key order, coldest pairs first [I]:
      break unless |A.slices| / |live| > MERGE_TARGET          # (a)
      if x.load + y.load >= meanSlice: continue                 # (b)
      # make the task sets equal: move the smaller-width slice onto the other's tasks [I]
      (src, dst) := (narrower, wider)
      cost := width(src) * |dst.tasks \ src.tasks|               # newly-loading assignments [I]
      if moved + cost > MERGE_CHURN: break/continue             # (d)
      if any t ∈ dst.tasks: taskLoad'(t) > maxTask: continue    # (c)
      src.tasks := dst.tasks; replace x,y by Slice(x.lo, y.hi, dst.tasks, x.load + y.load)
      moved += cost

  # Phase 4: weighted moves
  moved := 0
  loop:
      h := argmax_t taskLoad(t); c := argmin_t taskLoad(t)
      best := none
      for s in slices of h:
          candidates :=
            [ Reassign(s, h→c)          if c ∉ s.tasks,
              AddReplica(s, c)          if c ∉ s.tasks and |s.tasks| < cfg.maxReplicas,
              RemoveReplica(s, h)       if |s.tasks| > cfg.minReplicas ]
          for m in candidates:
              benefit := imbalance(before, tasks affected by m) - imbalance(after m)
                         # [I] use global max/mean; only h,c and s's other replicas change
              cost := churn(m)                         # width(s) for keys newly loaded
              if benefit <= 0: continue
              w := benefit / max(cost, ε)
              if best == none or w > best.w: best := (m, w, cost)
      if best == none: break                                     # no improving move
      if moved + best.cost > MOVE_CHURN: break                   # [I] or try smaller moves
      apply(best.m); moved += best.cost

  # Phase 5: split hot slices (assignment unchanged)
  meanSlice := Σ load / |A.slices|
  for s in A.slices ordered by load desc:                        # [I] hottest first
      if |A.slices| / |live| >= SPLIT_CAP: break                # (b)
      if s.load < SPLIT_HOT * meanSlice: break                  # (a)
      mid := s.lo + (s.hi - s.lo)/2                             # [I] midpoint; no load-quantile data
      replace s by Slice(s.lo, mid, s.tasks, s.load/2), Slice(mid, s.hi, s.tasks, s.load/2)
      # [U] repeat on halves in the same round? paper silent; [I] allow, bounded by SPLIT_CAP

  return A
```

Notes on the pseudocode:

- [I] Phase 4 as described ("sequence of moves with the highest weight ... in descending weight
  order") is greedy one-at-a-time with re-evaluation after each move. Since the hottest task can
  change between iterations, the weights must be recomputed every iteration. This is not a single
  sorted list.
- [I] A single move larger than the remaining budget: the paper says only "until budget is
  exhausted". Either stop, or skip and try cheaper moves. Ranger should **skip and keep scanning**
  (cheaper moves may still help), stopping when nothing fits.
- [I] Phase 4 does not split, so if the hottest task holds one hot slice wider than the remaining
  budget, it waits for phase 5 of this round plus the next round. That matches the paper's "opens
  new move options in the next round".
- [I] Removing a replica is churn for the task that drops the slice. The keys "move" because
  routing changes for the clients that used that task. I recommend counting `width(s) / |s.tasks|`
  of affected traffic, or 0. Pick one and record it in an ADR.
- [I] The paper names the coldest task as the only destination. A small extension, considering
  the k coldest tasks, is cheap. Keep the default faithful to the paper.
- [U] How often rounds run. [P] Assignments/hour: 2.5 per job on average, 662 across the whole
  service (§5.1.3). Typical reaction to a load shift is 480 s median and 719 s p99 (§5.2.3).

---

## 6. Consistency (§2.1, §4.5)

### 6.1 Modes [P]

- **Affinity / eventually consistent (default, used in production)**: assignments propagate
  asynchronously. Different subscribers can briefly disagree. Overlapping assignments are
  tolerated, there are no unavailability periods, and the system reacts quickly to load. Fits
  read-only data (Fonts), weakly consistent applications (Cloud DNS), and applications whose
  backing store provides correctness (event aggregation relying on store conflict detection).
- **Strongly consistent assignments**: "no task ever believes a key is assigned to it if the
  Assigner does not agree". With max redundancy = 1 this gives at most one owner per key.
  "Implemented, but ... not yet deployed by customers in production." The mechanism could enforce
  at-most-k, but plural owners would need application-level coordination (SMR).

### 6.2 Mechanism: three Chubby leases per job [P]

- One lease per key was rejected, because hundreds of millions of keys per job would need a
  lease manager that scales with key count.
- **Job lease**: exclusive, held by one Assigner while it performs a consistent assignment change.
  If that Assigner crashes, another takes the lease and resumes the unfinished work. Only
  Assigners touch it.
- **Guard lease**: its value is the current assignment generation number. A consistent Slicelet
  may use an assignment only while it holds the guard lease for **reading**, with the matching
  generation [I: "matching" is implied].
- **Bridge lease**: covers the transition A1 → A2 so that the unchanged slices `A1 ∩ A2` stay
  usable during the gap. A Slicelet holding the bridge lease may use the intersection.
- **Handoff sequence** for a change A1 → A2:
  1. Assigner holds the job lease.
  2. Write and distribute A2 the usual way (Distributors).
  3. Create the bridge lease.
  4. Wait for Slicelets to acquire the bridge lease for reading.
  5. Recall the guard lease from readers. This means waiting out the lease expiry of any reader
     that died.
  6. Rewrite the guard lease value to gen(A2). Slicelets re-acquire it for reading and switch
     fully to A2.
- During step 5–6 only the slices that changed are unavailable. Without the bridge, the whole
  application would be unavailable for the recall period.
- Cost: the median lease recall period is **2.6 s**, p99 **4.1 s** (synthetic). Benchmark with 25
  clients, 43 Kreq/s and 50 server tasks over 3 days: **99.85%** of requests satisfied with
  bridging versus **99.19%** without (§5.2.5).
- Leases are granted and maintained by Chubby, so RPCs keep flowing with strong consistency even
  when the Slicer service is down. The Assigner is needed only for resharding.
- [U] Not specified: lease durations, the exact Slicelet state machine, how a Slicelet that missed
  A2 behaves (it presumably serves nothing it cannot prove), and when the bridge lease is removed.
  [I] Reconstruction: a Slicelet may serve slice s at time t iff
  `(holds guard(read) ∧ guard.value == gen(A) ∧ s ∈ A_mine)` or
  `(holds bridge(read) ∧ s ∈ A1_mine ∩ A2_mine)`.
  `isAssignedContinuously(handle)` checks that this predicate held without interruption since the
  handle was taken. [I] A fencing token (generation) should be passed to the application's store
  writes as well, because lease-based exclusivity alone is subject to clock and GC-pause hazards.
  The paper does not discuss fencing.

---

## 7. Replication / asymmetric key redundancy [P unless tagged]

- An app may opt into key redundancy (assigning a slice to several tasks) when its semantics allow
  it (§2.1).
- "Slicer honors a minimum redundancy to protect availability and automatically increases
  replication for hot slices" = **asymmetric key redundancy** (§2.1).
- Config: per-job min and max tasks per key (§4.4). [U] No default values are given. [I] Defaults:
  min = 1, max = 1 (exclusive) or a small number such as 3–8. Make both explicit.
- Redundancy changes happen in phase 2 (config) and phase 4 (add a replica on the coldest task, or
  drop one from the hottest task) (§4.4.1).
- Especially useful for aggregation workloads (Client Push hot topics, event pipelines): hot keys
  are spread across many tasks, which write concurrently and rely on per-key append semantics in
  the store (§3.3).
- In the replay experiment, asymmetric replication improved balance significantly at a small
  increase in churn (Fig. 11).
- How clients choose among replicas: [U] not stated. The Clerk returns `Set<Addr>`, and Stubby
  picks a healthy task from the candidates (§5.1.1). [I] Ranger: uniform random among healthy
  replicas, or power-of-two-choices. This must be uniform for the "share = load / |tasks|" model
  to hold.

---

## 8. Evaluation highlights and lessons

### 8.1 Production [P]

- Availability: **260 billion** Stubby task selections in one week, **99.98%** succeeded (a lower
  bound). Server side: **272 billion** requests, **11.6 million (0.004%)** misrouted. Distributor
  probe: **99.75%** of 329,978 succeeded. This underestimates, because each probe forces a fresh
  assignment computation (§5.1.1).
- Balance: peak task load is **1.3×–2.8×** the mean over 5-minute windows in a 6 h period.
  Per-service max values: Cloud DNS 1.1, Continuous Profiling 2.3, Crawl Manager 1.4, Event
  Pipeline 1 1.9, Flywheel 1.4, Fonts 2.3, Notification 1.3, Service Control 1.3. Tasks "rarely
  experience load 5% greater than the mean" (Fig. 6).
- Churn: the median hour moves **< 20%** of the keyspace in every job. Cloud DNS reaches up to
  40%/h, Flywheel 16% (Fig. 7). Service-wide churn is **4%/hour** (§5.1.3 table).
- Switch from consistent hashing to weighted-move: the hottest task went from 50% above mean to
  much closer (Fig. 8).
- Versus a static model (100 slices/task, CPU max/mean in the worst hour of a week): median
  **63%** reduction in the hottest task's load, up to **99.3%**. The static model reached
  imbalances as high as 214 and 136 (Fig. 9).
- Scale table (§5.1.3):

  |                           | total   | mean/service | mean/job |
  | ------------------------- | ------- | ------------ | -------- |
  | Services                  | 22      |              |          |
  | Jobs                      | 263     |              |          |
  | Tasks (Slicelets)         | 11,387  | 517          | 43       |
  | Clerks                    | 113,338 | 5,151        | 430      |
  | Req/s                     | 6M      | 266K         | 22K      |
  | Assignments/hour          | 662     | 30           | 2.5      |
  | Assignment traffic (MBps) | 180     | 8.2          | 0.37     |
  | Key churn/hour            | 4%      |              |          |

- Footprint: **six Assigners with 3 cores each**. Median use is 0.13 core and p99 is 2.34 cores
  (1-minute samples). The whole service uses **0.3% of the CPU and 0.2% of the RAM** of the
  services it shards plus their clients.
- Assignment computation: the 64th percentile is **17 ms**, the maximum a few seconds (§5.1.5).
- Propagation: p95 **1.7 s**, p99 **5.9 s**, p99.9 **9.0 s** (Fig. 10).

### 8.2 Experiments [P]

- Replay of Client Push, Cloud DNS and Flywheel traces: weighted-move with redundancy has the best
  imbalance, and less churn than load-aware consistent hashing. Static sharding has zero churn
  (Fig. 11). Elsewhere: "an order-of-magnitude fewer keys" moved than consistent hashing (§6, §7).
- Reaction time: 5 clients, 8 Kreq/s, 10 servers, 100 keys with a power-law exponent of 1.5, and
  the hot keys shift every 19 min. Time to max/mean < 1.2 is **480 s median, 719 s p99**, driven
  by the 1-minute monitoring delay plus the 5-minute window (Fig. 13).
- Scaling: 2,000 simulated clients on 100 tasks against 50 servers. A central per-request
  authority saturates at **5 Kreq/s**. Slicer scales smoothly because no component's work depends
  on the aggregate request rate (Fig. 14).
- Assigner-outage experiment and failover: see §2.2 and §2.4.

### 8.3 Lessons and limitations stated [P]

- Load-aware consistent hashing was in service for 18 months, then replaced. It balanced poorly
  when there were few keys (tens to hundreds per task), needed ~1000 virtual nodes per task,
  produced large fragmented decoded assignments, and moved displaced load randomly instead of to a
  cold task. Its statelessness was a false benefit, because good rebalancing needs the previous
  assignment (§4.4.4).
- No flag days: keep subscriber libraries thin and push complexity into the central service
  (§1, §4.2).
- Task heterogeneity is ignored by req/s balancing. Memory is not modeled. Slicer does not
  autoscale task counts. Hashing loses locality. Constants are untuned. Strong consistency is not
  yet used in production. Monitoring retention limited the measurement windows (§4.4.3, §5.1.1).
- The paranoid Backup Distributor guards against a correlated Distributor bug. It had never been
  needed at the time of writing (§4.3).

---

## 9. Implications for Ranger

### 9.1 Design recommendations [I]

1. **Keyspace**: hash keys to a `uint64` restricted to 63 bits (`[0, 2^63)`), so values are valid
   non-negative int64s in Postgres and in proto `int64`. Fix the hash function in the spec and
   version it, because every client library in every language must match byte for byte.
   Candidates: the low 63 bits of xxHash64 or SipHash-2-4 with a fixed key, or of FarmHash
   Fingerprint64. Prefer a function with a spec and test vectors (xxh64 or SipHash). Make the key
   type `bytes`, not `string`.
2. **Assignment representation**: a sorted, gap-free list of `Slice{lo, hi, replicas[]}` covering
   `[0, 2^63)`, plus `generation` (int64, per job) and the job id. Distribute decoded, as Slicer
   does. Lookup is a binary search on `lo`. Add delta encoding against the previous generation for
   large jobs (the paper sends full assignments; 0.37 MBps per job average).
3. **Control and data plane split** is the core idea. Clerk and Slicelet must keep working
   indefinitely on the last assignment they received, with no expiry in affinity mode.
4. **Store plus CAS** as the single source of truth for `(job → assignment, generation)`. Postgres
   with `UPDATE ... WHERE generation = $read` gives the paper's optimistic-concurrency model
   directly. The Backup Distributor equivalent is a read-only endpoint that serves straight from
   the store, deployed separately from the main service.
5. **Assigner leadership**: the paper uses network proximity with eventual preference plus CAS.
   For Ranger, use a per-job lease (a Postgres advisory lock or a lease row with expiry) as the
   preference mechanism, and keep CAS as the safety net. That separates efficiency from safety
   exactly as the paper does. Shard jobs across Assigner replicas.
6. **Distribution**: a server-streaming `WatchAssignment(job, known_generation)` RPC (Connect)
   that sends the full assignment and then new generations. Distributors are a stateless cache
   tier, pull-on-miss from the Assigner, horizontally scalable. In a small deployment the
   Distributor can run inside the Assigner process, but keep the protocol identical so the tier
   can be split out later.
7. **Load reporting**: the Slicelet keeps per-slice counters (requests, plus optional custom
   cost) keyed by the slice boundaries of its current generation, and reports deltas every N
   seconds (e.g. 10 s) over a stream to the Assigner, or through a metrics pipeline. The Assigner
   keeps a sliding window (paper: 5 min) with optional EWMA. Report per-slice data, not per-key,
   so cost does not depend on key count. When a slice is split or merged, re-attribute history by
   keyspace overlap.
8. **Algorithm**: implement weighted-move exactly as in §5.3 as a **pure, deterministic function**
   `(prevAssignment, liveTasks, loads, config) → newAssignment` with the constants in config
   (defaults 50/150/1%/9%/2×/25%). Test it with property tests: full coverage of the keyspace, no
   overlap, min ≤ replicas ≤ max, churn ≤ budget, imbalance never worsens in phase 4, slice count
   stays within bounds. Add a trace-replay simulator that reproduces Fig. 11-style
   imbalance/churn plots. The 17 ms p64 compute time sets the performance bar.
9. **Consistency**: ship affinity mode first. That is what all of Slicer's production customers
   used. Design the generation and handle model so a strong mode fits later: the Slicelet's
   `getSliceKeyHandle` returns `(slice, generation-epoch)`, and `isAssignedContinuously` compares
   it against an "ownership epoch" that bumps whenever the slice leaves this task. For strong
   mode, reproduce job/guard/bridge with a lease service (etcd leases, or Postgres lease rows plus
   heartbeats), and expose a **fencing token** to applications. The paper does not do this; we
   should.
10. **Replica choice in the Clerk**: uniform among healthy replicas (or power-of-two-choices using
    local outstanding-request counts). Also return all replicas so apps can fail over.
11. **Health**: Slicelets heartbeat to the Assigner or Distributor. A task is "no longer part of
    the job" after it misses heartbeats for T seconds, or when an orchestrator deregisters it
    (k8s endpoints). Keep "membership" (phase 1 input) separate from the "momentary health" the
    Clerk uses for routing.
12. **Observability**: export imbalance (max/mean), churn per round, slice count per task,
    generation lag per subscriber (paper reports p95 1.7 s), and decision reasons per move. These
    are the paper's own evaluation metrics, so Ranger can be checked against Slicer's numbers.

### 9.2 Decisions the paper leaves open (we must choose) [U]

| Topic                               | Paper says                     | Proposed default                                                                                 |
| ----------------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------ | ------- | ------------------------ |
| Hash function                       | "63-bit slice key", unnamed    | low 63 bits of xxh64(seed=0) on key bytes; versioned                                             |
| Range semantics                     | `[a,c)` splits                 | half-open `[lo,hi)`, last slice `hi = 2^63`                                                      |
| Generation scope                    | monotonic                      | int64 per job; also an epoch for lease-holder changes                                            |
| Rebalance trigger/period            | "when necessary"               | every 60 s, plus immediately on membership change; skip phase 4 if imbalance < 1.05 (hysteresis) |
| Load window                         | 5 min, 1 min monitoring delay  | 5 min sliding window, 10 s reports                                                               |
| Replica load split                  | unspecified                    | equal split for planning; measured per-replica for reporting                                     |
| Split point                         | unspecified                    | midpoint (no sub-slice data); optionally key-sample quantile later                               |
| Merge ordering                      | unspecified                    | ascending combined load among adjacent pairs                                                     |
| Churn accounting for remove-replica | unspecified                    | count width(s) /                                                                                 | s.tasks | (affected routing share) |
| Oversized move vs remaining budget  | unspecified                    | skip and keep scanning                                                                           |
| Phase 1/2 destination task          | unspecified                    | coldest live task (by projected load)                                                            |
| Min/max redundancy defaults         | configurable                   | min=1, max=1; asymmetric replication opt-in                                                      |
| Custom load API                     | "an extension" exists          | `Slicelet.ReportLoad(key or handle, cost float64)`                                               |
| CPU → per-slice attribution         | unspecified                    | task CPU × slice request share                                                                   |
| Health/membership detection         | unspecified                    | heartbeats + orchestrator signal                                                                 |
| Clerk replica selection             | unspecified                    | uniform random among healthy                                                                     |
| Lease durations / bridge lifetime   | unspecified                    | lease 10 s, renew at 3 s; bridge dropped after guard rewrite                                     |
| Fencing for strong mode             | not discussed                  | expose generation as fencing token                                                               |
| Heterogeneous capacity              | limitation                     | optional per-task capacity weight (normalize load by capacity)                                   |
| Memory constraints                  | future work                    | leave room in config for per-task caps                                                           |
| Cross-datacenter                    | one job, one DC per assignment | one "job" = one routing domain; multi-region is above Ranger                                     |
| Unhashed range keys                 | future work                    | reserve a `key_mode` field (HASHED default) in the job config                                    |

### 9.3 Risks to watch [I]

- If load is reported per slice, a hot single key cannot be split below one key. Asymmetric
  replication is the only remedy, so in exclusive mode (max = 1) one hot key bounds the
  achievable imbalance.
- The 9% churn cap per round, combined with slow load windows, means recovery from a large shift
  takes several rounds (paper: ~8 min median). Consider a separate, larger budget for phase 1
  (dead-task reassignment). The paper does not count phase 1 against the 9% budget.
- If Clerks route by assignment while the server checks `isAffinitizedKey`, generation skew (p99
  of several seconds) causes bounces. Clients need a retry-with-refresh path.
