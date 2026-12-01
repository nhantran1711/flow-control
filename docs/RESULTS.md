# FlowControl: results

FlowControl is an engine that sits between a payment API and several payment providers. It decides which
charges to send, where to send them, and what to do when a provider is slow, failing or overloaded. This document
covers what was built, how it was measured, and what the measurements show, including where the system fails.

All provider numbers are **simulated**: the providers are a simulator with configurable capacity, latency and
failure rate, not real payment networks. The results are about how the control mechanisms behave, not about any
real provider.

## Summary

**The question:** how can a payment system process as many charges as possible while keeping latency predictable,
staying within each provider's capacity, and not letting one failure cascade into others?

**The short answer, from the measurements:**

1. **Correctness first.** No run, under any fault (process kills, Redis outages, client retry storms), charged a
   customer twice. The design rule behind that is *never resend a charge whose outcome is unknown; look it up
   instead*. Idempotency records in Redis, written with compare-and-set, apply that rule across instances and
   restarts.
2. **Refusing early beats queueing late.** Limiting each provider to 90% of its capacity *before* sending cut
   ambiguous outcomes under 2× overload from 30% to under 1%. Above capacity, the system admits a flat ~90% of
   provider capacity and refuses the rest within milliseconds, so latency stays flat. Even at 5× capacity, P99
   stayed under about 280 ms.
3. **Priority protects the customer at checkout.** Background (batch) charges absorb the refusals first. Checkout
   charges are refused only when checkout traffic alone exceeds capacity, and then within 1–2 points of the
   arithmetic minimum.
4. **The adaptive controller's value is recognising the situation, not tuning rates.** Telling a *local* fault (one
   provider) from a *systemic* one (all providers), and switching off retries and circuit breakers in the systemic
   case, cut refusals 3–5× under systemic faults. Adaptive (AIMD) rate tuning made things worse, because the
   capacities were known, so it is off by default.
5. **Where it fails.** A slow dependency rather than a dead one (Redis +50 ms → P99 +350 ms, with every health
   check green). Demand above total capacity (a 10× flash sale refuses ~60% of checkout; only more provider capacity
   fixes that). Losing Redis, where it deliberately fails closed and refuses everything. Clients that retry without
   a budget, which turn a 15 s outage into a 3–5× load storm and a herd when it ends.

## The system

### Deployment

```mermaid
flowchart LR
    client["Clients / k6 load"] --> nginx["nginx :8080<br/>never resends a POST"]
    nginx --> app

    subgraph app["FlowControl instances (2 or 3, identical)"]
        fc1["flowcontrol-1"]
        fc2["flowcontrol-2"]
        fc3["flowcontrol-3 (optional)"]
    end

    app -->|"idempotency records, limits,<br/>pending UNKNOWNs, heartbeats"| redis[("Redis")]
    app <-->|"batch charges"| kafka[("Kafka")]
    app -->|"charges and lookups (HTTP)"| sim["Provider simulator<br/>A / B / C"]

    subgraph monitoring["Monitoring"]
        prometheus["Prometheus"]
        grafana["Grafana dashboard"]
    end

    prometheus -->|"scrapes every 5 s"| app
    grafana --> prometheus
    client -.->|"k6 pushes its metrics"| prometheus
```

For network-fault tests, Toxiproxy sits on the links from the instances to Redis and to the simulator. It can add
latency, refuse connections, or let connections hang.

Every instance is identical and stateless apart from caches. Anything that must agree across instances lives in
Redis: who has claimed an idempotency key, the shared rate limits, the UNKNOWN charges waiting to be looked up, and
which instances are alive. nginx never resends a request to a second instance (`proxy_next_upstream off`), because a
POST may already have charged.

### The path of one charge inside an instance

```mermaid
flowchart TD
    api["POST /charges<br/>Merchant-Id, Idempotency-Key, Payment-Priority"] --> claim

    claim{"Step 1: claim the key<br/>Redis SET NX"} -->|"seen before"| replay["Replay the stored answer<br/>(or 409 while in progress)"]
    claim -->|"new"| admit{"Step 2: admission<br/>global + merchant token buckets<br/>(batch leaves a reserve for checkout)"}
    admit -->|"over the limit"| throttled["429 THROTTLED + Retry-After<br/>nothing charged"]
    admit -->|"admitted"| route["Step 3: scored router<br/>latency, errors, cost, congestion"]

    route --> stack
    subgraph stack["Per provider, outermost first"]
        breaker["Circuit breaker<br/>(grouped: never all open)"] --> queue["Paced queue<br/>token bucket at 90% of capacity ÷ instances alive,<br/>checkout before batch, deadline-aware"]
        queue --> measured["Measured<br/>time-aware EWMA of latency and errors"]
        measured --> http["HTTP call, 250 ms timeout"]
    end

    http --> outcome{"Outcome"}
    outcome -->|"APPROVED / DECLINED"| done["201 / 402, stored (24 h TTL)"]
    outcome -->|"REJECTED (busy)"| spill["Spill over to another provider<br/>with the time left"]
    outcome -->|"FAILED (nothing charged)"| retry["Retry on another provider<br/>within a 10% retry budget"]
    outcome -->|"UNKNOWN (timed out)"| unknown["202 UNKNOWN<br/>never resent: scheduled for lookup"]
    unknown --> reconciler["Reconciler (any instance)<br/>leases due keys from Redis,<br/>asks the provider what happened"]

    controller["Controller, every 100 ms<br/>local vs systemic trouble"] -.->|"observes"| measured
    controller -.->|"systemic: hold breakers,<br/>pause retries"| breaker
    membership["Membership<br/>heartbeats in Redis"] -.->|"sets each bucket's rate"| queue
```

The six outcomes, and what the client is told to do:

| Outcome | Meaning | HTTP | Safe to retry? |
|---|---|---|---|
| APPROVED | charged | 201 | no need |
| DECLINED | the bank said no; final | 402 | no |
| FAILED | the provider erred and charged nothing | 502 | yes, same key |
| REJECTED | a provider (or we) refused before sending | 503 | yes, later, same key |
| THROTTLED | over our rate limit | 429 + Retry-After | yes, after Retry-After |
| UNKNOWN | no answer in time: **may have charged** | 202 | ask `GET /charges/{key}`, or re-POST the same key |

**Stack:** Java 25, Spring Boot 4.2 on virtual threads, Redis 7 (Lua scripts for every multi-step update), Kafka
4.1 (KRaft), nginx 1.29, Docker Compose; k6 2.4 for load, Toxiproxy 2.12 for network faults, Micrometer,
Prometheus 3.5 and Grafana 12.1 for metrics.

## How it was measured

**The scenario.** Three providers: A (500/s, 80 ms mean latency, 99.9% reliable), B (300/s, 120 ms, 99.5%) and C
(200/s, 50 ms, 99.99%), 1,000/s in total. The headline load is 2,000/s: twice what the providers can take. Half the
traffic is *checkout* (a customer waiting) and half is *batch* (subscriptions and the like, which can wait).

**Two benchmark harnesses.**
- **Weeks 1–5, in process:** one JVM runs the engine and the simulated providers. Runs last 3 s, are repeated 3 times,
  and each cell is the median (min–max shown where it matters). The loads are steady 900/s (90% of capacity),
  steady 2,000/s, bursts, a 3,000/s spike, and faults: B 4× slower, C failing half its calls, C not answering,
  everyone flaky, gradual degradation, flickering.
- **Weeks 6–7, over HTTP:** the Compose stack at **half scale** (capacities 250/150/100, global limit 500/s), so
  one machine can run it without becoming the bottleneck. Latencies and timeouts are unchanged, so queueing
  behaves the same, just smaller: **450/s here is the 900/s healthy load**. Load comes from `Main --http` (week
  6) or k6 (week 7, an independent tool, checked against `Main` first: P99 227 vs 226 ms, same admitted rate).

**The truth comes from the providers' books, not the load tool.** The simulator keeps a ledger, so these are
counted exactly:

| Measure | Definition |
|---|---|
| rejected | refused before sending (503 or 429): nothing charged |
| UNKNOWN | no answer within the 250 ms timeout: the customer may or may not have been charged |
| **hidden charges** | charges the provider approved that the caller wasn't told were approved (UNKNOWNs that went through) |
| **double charges** | idempotency keys approved more than once across all providers. **Must be 0** |
| still unknown | UNKNOWNs nobody had settled when the run ended |
| checkout rejected | share of checkout charges refused |

**Discipline.** Change one thing per row, so neighbouring rows show one effect. Repeat runs and show ranges, because
single runs misled more than once. Before trusting a load test, check that the machine isn't the bottleneck: a
fresh JVM needs ~30 s of warm-up, and an early HTTP run was CPU starvation, not a bug.

## Findings

### 1. Overload: refuse before sending, keep headroom, let priority decide who waits (week 2)

Week 1 sent everything and let the providers' own queues overflow. Week 2 added limits before sending (one token
bucket per provider), a 10% headroom, and a deadline-aware queue with priorities. In-process, median of 3 runs:

| Load | Design | Rejected | UNKNOWN | Hidden charges | P99 ms | Checkout rejected |
|---|---|---|---|---|---|---|
| 2,000/s | week 1: no limits | 47.1% | 30.5% | 1,793 | 249 | 46.7% |
| | limit at 100% of capacity | 48.4% | 1.5% | 83 | 242 | 49.2% |
| | limit at 90% | 53.5% | **0.2%** | **10** | **212** | 53.1% |
| | 90% + queue + priority | 52.5% | 0.6% | 35 | 238 | **23.2%** |
| bursts 450/s | limit at 90% | 16.7% | 0.4% | 5 | 212 | 16.1% |
| | 90% + queue + priority | **1.0%** | 0.4% | 5 | 202 | **0.0%** |

- **Limits before sending are the biggest single win:** UNKNOWN 30% → 1.5%, hidden charges 1,793 → 83. Overflowing
  a provider doesn't lose charges cleanly; it turns them into "maybe charged".
- **Headroom buys the rest.** At 100% utilisation a provider's queue is unstable (UNKNOWN ranged 0.9–3.3% between
  runs); at 90% it's 0.2% and steady. Cost: ~5 points more refusals.
- **The queue absorbs bursts** (16.7% → 1.0% rejected) and **priority moves refusals onto batch** (checkout 53% → 23%).

### 2. Routing: weight by capacity; score when providers misbehave (week 3)

One change per column (in process):

| Load | Metric | Round robin (week 2) | Smooth weighted | Power of two | Scored | Scored + spillover |
|---|---|---|---|---|---|---|
| 900/s | rejected | 14.2% | **0.0%** | 1.9% | 1.6% | 1.0% |
| 2,000/s | checkout rejected | 23.9% | 13.2% | 16.3% | 15.2% | **12.0%** |
| B 4× slower | UNKNOWN / hidden | 11.6% / 305 | 10.6% / 277 | 5.7% / 150 | **5.3% / 142** | 5.5% / 148 |
| B 4× slower | checkout rejected | 8.4% | 9.4% | 2.2% | **0.6%** | 1.2% |
| C fails half | failed | 3.8% | 3.7% | 3.9% | **1.2%** | 1.6% |

- **Weighting by capacity is free and fixes healthy traffic:** round robin sent C (capacity 200) a third of the load.
- **No router wins everywhere.** With healthy providers, smooth weighted is exact. When providers misbehave, the
  scored router (latency, error rate, cost and congestion in one score) is the only one that sees failures, and it
  halves hidden charges. Since UNKNOWN and hidden charges are the dangerous numbers, scored + spillover is the default.
- Load-aware routers can **herd**: everyone piles onto whichever provider looked idle a moment ago (power of two
  fixes most of it).

### 3. Resilience: built for local faults, harmful in systemic ones (week 4)

Adding circuit breakers, retries of FAILED charges, and the UNKNOWN reconciler, one at a time (in process):

| Load | Metric | Week 3 | + breakers | + retries | + reconciler |
|---|---|---|---|---|---|
| any | **still unknown** at the end | up to 140 | up to 52 | up to 48 | **0 everywhere** |
| B 4× slower | UNKNOWN / hidden | 5.2% / 132 | **1.9% / 50** | 1.8% / 47 | 1.9% / 48 |
| C fails half | failed | 1.7% | 0.8% | **0.1%** | 0.1% |
| everyone flaky | rejected / checkout rejected | 2.1% / 0.0% | 14.5% / 5.0% | **29.9% / 18.0%** | 27.2% / 15.9% |

- **The reconciler is the correctness win:** every UNKNOWN is looked up until the provider says what happened, so
  no charge stays "maybe" without anyone asking.
- **Breakers and retries help when one provider is in trouble and hurt when all are.** When everyone is flaky,
  breakers cut off capacity that was still useful, and retries spend the capacity that's left: refusals went from
  2% to 30%. Retries are only of FAILED charges (nothing charged), never of UNKNOWN, and limited to a 10% budget.

### 4. The adaptive controller: recognise the situation (week 5)

A control loop runs every 100 ms. If the troubled providers hold half the capacity or more for 2 ticks, the trouble
is **systemic**. It ends only when they're under a quarter for 3 ticks (hysteresis, so the mode doesn't flap). In
systemic mode, breakers are held closed and retries pause.

| Load | Metric | Week 4 | + systemic mode | + AIMD rates |
|---|---|---|---|---|
| everyone flaky | rejected / checkout rejected | 17.1% / 13.6% | **2.4% / 0.8%** | 1.7% / 0.8% |
| degrades gradually | rejected / checkout rejected | 16.5% / 4.2% | **4.9% / 1.7%** | 3.7% / 2.0% |
| flickers | rejected / checkout rejected | 32.9% / 21.1% | **6.9% / 3.2%** | 10.4% / 3.5% |
| B 4× slower (local) | UNKNOWN / hidden | 1.8% / 45 | 1.9% / 48 | **5.7% / 153** |

- **Systemic mode cuts refusals 3–5× under systemic faults and changes nothing under local ones** (0 mode switches).
  Without hysteresis, flickering faults caused 8 switches instead of 2, and a local slowdown raised a false alarm.
- **AIMD (TCP-style additive increase, multiplicative decrease of each provider's rate) made things worse.** It is
  built for capacity you don't know. Here capacity is known and the routing already moves traffic off a slow
  provider, so AIMD's cuts only shuffled load, set off false systemic alarms, and tripled hidden charges. It is
  kept, but off by default.

### 5. More than one instance: correctness survives, capacity must be shared (week 6)

**Adding a second instance broke correctness before it broke performance.** With each instance keeping its own
records, sending the same idempotency key to both charged **11–12 of 20 keys twice**. A crash forgot an UNKNOWN,
and the client's retry was charged again. Limits doubled. Moving the records, the limits and the reconciler's queue
into Redis fixed each one: **0 of 20 charged twice**, the crashed instance's UNKNOWNs were settled by the other
instance within seconds, and a merchant's limit held at its value across instances.

The week 6 benchmark (HTTP, half scale, 3 runs; 2× overload = 1,000/s against a 500/s global limit):

| Row | Admitted/s | Checkout rejected | Double charges |
|---|---|---|---|
| 1 instance, limits in Redis | 516 | 48.9% | 0 |
| 2 instances, limits in Redis | 516 | 49.0% | 0 |
| 3 instances, limits in Redis | 516 | 49.0% | 0 |
| 2 instances, limits local to each | 999 (2× the limit) | 21.4% | 0 |
| 2 instances, Redis + **batch reserve** in the global bucket | 513 | **8.9%** | 0 |

- **A shared limit holds exactly**, at any instance count. Local limits admit N× the limit.
- **The shared limit was priority-blind** (batch took checkout's tokens) until batch had to leave 20% of the bucket
  for checkout: checkout rejected 49% → 8.9%.
- **Cost of Redis on the hot path:** ~1.2 ms per charge (0.94 ms idempotency records, 0.27 ms admission), against
  provider latencies of 50–120 ms.
- **Killing an instance mid-run** (steady 900 at half scale): with each instance feeding providers a fixed 1/N, the
  survivor kept only half the capacity (28.7% refused). With **live membership** (heartbeats in Redis; each instance
  takes 90% ÷ instances alive), it took over the dead one's share within ~1 s: 15.3% refused, checkout 3.9%.
- **Killing Redis** fails closed: everything refused with 503, nothing sent without a record. When clients retried
  with the same key afterwards, every charge was settled (except one key in one of three runs, still unexplained),
  with 0 double charges.

### 6. Realistic load: shapes, faults over minutes, network faults, retrying clients (week 7)

Measured with k6 against 2 instances at half scale, in 2-minute runs after a 30 s warm-up, and read as 5 s windows
rather than one average. **These are single runs**: indicative, not medians.

**Traffic shapes.** The system acts like a pipe that admits ~450/s (90% of capacity) and refuses the rest within
milliseconds:

| Shape | Peak sent/s | Whole run rejected | Checkout rejected | Worst 5 s window P99 |
|---|---|---|---|---|
| ramp 225 → 1,125 → 225 | 1,125 | 37.9% | 5.7% | 240 ms |
| flash sale (225, then 2,250 for 30 s) | 2,250 | 62.0% | 46.7% | 282 ms |
| compressed day (90 → lunch 630 → evening 720) | 720 | 12.7% | 0.2% | 234 ms |
| random spikes (six 2–4× spikes) | ~1,700 | 31.1% | 12.1% | 262 ms |

- **Graceful degradation:** at 5× capacity, admitted throughput stayed flat and nothing collapsed.
- **Capacity is set by provider pacing (450/s), not by the admission limit (500/s).**
- **Reaction and recovery are fast:** every spike was back to ~0% refused in the 2 s window after it ended, with no
  lag on the way down.
- **Size for the peak, not the average:** the compressed day averages 356/s, well under capacity, yet refuses 12.7%
  (all batch) at its peaks.

**Faults on a schedule** (steady 450/s, 15 s each):

| Fault | Refused during it | P99, answered charges | Recovery |
|---|---|---|---|
| provider C 20× slower (30 s) | ~19% (C's share of capacity) | flat, ~230 ms | < 5 s |
| Redis +5 ms per reply | unchanged | +41 ms | – |
| Redis +50 ms per reply | 7–9% | **536–587 ms** | < 5 s |
| Redis refusing connections | 100% (fails closed) | – | < 5 s |
| Redis hanging (no data) | 100% (the 200 ms timeout turns a hang into a clean failure) | – | < 5 s |
| kill one of two instances | 9% in the kill window, then 0.5–0.8% | ~225 ms | ~1 s |

- **Slow is worse than dead.** +5 ms on Redis costs ~40 ms per charge, because a charge makes ~8 sequential Redis
  round trips. +50 ms breaks a 300 ms SLO while every health check stays green and nothing in the system reacts:
  the breakers and the controller watch providers, not Redis.
- **Timeouts turn partial failures into clean ones:** a hung Redis behaved exactly like a dead one, because Redis
  commands time out after 200 ms (the client library's default is 60 s).

**Clients that retry** (Redis down for 15 s; up to 5 tries with the same key):

| Client | Tries per charge | Peak tries/s (offered 450/s) | Checkout rejected | Recovery after the outage |
|---|---|---|---|---|
| no retries | 1.00 | 450 | 23.4% | 2.9% refused in the first 5 s after |
| naive (retry at once) | 2.04 | **2,250** | 22.5% | 0.3% refused in the first 5 s after |
| exponential backoff + jitter, honouring Retry-After | 1.98 | 1,587 | **10.0%** | slower: 25%, then 14% refused |

- **Retries are safe** (0 double charges) because every try uses the same idempotency key.
- **Retries don't buy success at capacity.** Every retry pushes load past capacity and causes more refusals.
- **Naive retries become a 5× storm** against a dead dependency and gain nothing.
- **Backoff rescues charges that span the outage, but still storms ~3×.** The fixed `Retry-After: 1` lines the
  clients' retries up into waves, so the backlog arrives as a herd when Redis returns. It also costs waiting: P99
  ~3.5 s even while healthy, because a refused charge waits at least the 1 s Retry-After.

## Where it holds and where it fails

Judged against a candidate SLO (checkout P99 < 300 ms and checkout refused < 1%), using the runs above. These
verdicts are read from existing runs; the full benchmark of every shape × fault (step 50) was not run.

| Situation | Checkout P99 < 300 ms | Checkout refused < 1% | Why |
|---|---|---|---|
| healthy, up to 90% of capacity | holds | holds | the design point |
| compressed day (peaks 1.6× the healthy load) | holds | holds | batch absorbs the peaks |
| overload up to ~1.6× capacity | holds | holds | priority: checkout alone still fits |
| overload past ~2× capacity, flash sales | holds | **fails** | checkout alone exceeds capacity: arithmetic, not control |
| one provider slow or failing | holds | borderline (0.7–1.7%) | its share of capacity is gone for the duration |
| one of two instances killed | holds | holds after ~1 s | live membership takes over its share |
| Redis slow (+50 ms) | **fails** | fails | ~8 sequential round trips amplify it; nothing reacts |
| Redis down or hanging | – | **fails (100%)** | fails closed on purpose: no record, no charge |
| clients retrying with backoff | **fails** (~3.5 s) | improves (23% → 10% in an outage) | retries trade refusals for waiting and extra load |

## Limits of this study

- **Simulated providers.** Real providers have latency tails, rate limits and failure modes the simulator doesn't
  model, and their capacity isn't known in advance (which is exactly where AIMD might earn its place).
- **One machine.** Everything, including the load generator, shared one machine (12 CPUs), so it ran at half scale
  with warmed-up JVMs. Network latency between containers is far below a real network's.
- **Short and few runs.** Weeks 1–5 used 3 s runs (3 repeats); week 7 used single 2-minute runs. Differences of a
  point or two in week 7 are within noise.
- **One SLO, chosen here.** The 300 ms / 1% thresholds are illustrative, not a business requirement.
- **Known gaps:** about 8 Redis round trips per charge (could be fewer); each instance learns about a failing
  provider by itself (about twice the doomed charges with two instances); an instance restart costs more than its
  crash (17.8% refused in the window after it rejoined, not yet explained); about 20% of Kafka batch charges go
  UNKNOWN under the 250 ms checkout timeout before being settled.

## Future work

- **The SLO benchmark (step 50):** every traffic shape × fault, repeated, with 1, 2 and 3 instances, judged per
  5 s window against the SLO.
- **Fewer Redis round trips:** combine the claim with admission, and register and clear the pending entry in one
  script each.
- **Client retry budgets and a server Retry-After that grows** (and is jittered) while an outage lasts.
- **The Kafka batch queue during peaks:** queue batch charges instead of refusing them, and spend the quiet periods
  on them.
- **Shared provider health** across instances, if the learning cost above matters at more instances.

## Reproducing

Requirements: JDK 25+, Docker with Compose v2. The commands below are run from the repository root.

```bash
# The stack at half scale with monitoring: 2 instances, nginx :8080, Grafana :3000 (dashboard /d/flowcontrol)
INSTANCES=2 docker compose -f compose.yaml -f compose.bench.yaml --profile monitor up --build -d --wait
docker compose stop kafka   # benchmarks use direct batch charges

# Steady 450/s for 60 s with k6 (Git Bash on Windows: prefix with MSYS_NO_PATHCONV=1)
docker compose --profile bench run --rm --no-deps k6 run -q -e RATE=450 -e DURATION=60s /scripts/charges.js

# A traffic shape: SHAPE=ramp|flash|daily|spikes, or RETRY=naive|backoff for retrying clients
docker compose --profile bench run --rm --no-deps k6 run -q -e SHAPE=flash --out json=/results/flash.json.gz /scripts/charges.js
python k6/timeline.py target/k6/flash.json.gz

# Faults on a schedule (needs the instances routed through Toxiproxy)
REDIS_HOST=toxiproxy SIMULATOR_URL=http://toxiproxy:9090 INSTANCES=2 \
  docker compose -f compose.yaml -f compose.bench.yaml --profile chaos --profile monitor up --build -d --wait
python k6/chaos.py demo "20+20 slow provider-c 20" "55+15 cut redis" "85+15 kill flowcontrol-2"
python k6/timeline.py target/k6/demo.json.gz

# The in-process benchmark of weeks 1-5 (Windows: use ; as the classpath separator)
sh ./mvnw -q package -DskipTests
CP="target/classes:$(sh ./mvnw -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
java -cp "$CP" io.flowcontrol.Main
```
