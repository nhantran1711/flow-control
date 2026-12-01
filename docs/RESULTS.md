# FlowControl: results

FlowControl sits between an online shop and the payment providers, the companies that actually take the money.
For each payment it decides whether to send it, where to send it, and what to do when a provider is slow, broken
or too busy. This document explains what was built, how it was tested, and what the tests showed, including where
the system fails.

The payment providers are **fake**: a simulator whose size, speed and error rate can be set. So the results show how
the ideas behave, not how any real payment company performs.

## A few words used below

| Word | Meaning |
|---|---|
| **payment ID** (idempotency key) | a unique ID the shop gives each payment. If the same ID arrives twice, the payment must only happen once |
| **turned away** (rejected) | refused before being sent to a provider, so no money was taken |
| **unknown** | the provider didn't answer within 250 ms, so nobody knows yet whether the money was taken |
| **hidden payment** | money that was taken while the shop was told "unknown" |
| **double charge** | a customer charged twice for the same payment ID. **Must always be 0** |
| **checkout** / **batch** | checkout: a customer is waiting. Batch: it can wait (for example a monthly subscription). Tests use half of each |
| **P99** | 99 out of 100 payments were at least this fast. A measure of the slow end |
| **server** (instance) | one running copy of FlowControl. Several can run side by side |

## Summary

**The question:** how can a payment system handle as many payments as possible, keep waiting times short and
steady, never overload a provider, and stop one problem from causing others?

**What the tests showed:**

1. **Nobody was ever charged twice.** Servers were killed, Redis (the shared store) went down, and clients
   flooded the system with retries. In every test, double charges stayed at 0. The rule that makes this work: *if
   you don't know whether a payment went through, never send it again; ask the provider instead.* The payment IDs
   are kept in Redis, so every server follows that rule together, even after a restart.
2. **Saying "no" early beats making people wait.** Each provider is sent at most 90% of what it can handle, and
   anything over that is turned away before it is sent. With twice as many payments as the providers could take,
   this cut "unknown" results from 30% to under 1%. Above the limit, the system keeps letting through a steady
   amount and turns the rest away in milliseconds. Even at 5 times the limit, P99 stayed under about 280 ms.
3. **The waiting customer comes first.** Batch payments are turned away first. Checkout payments are only turned
   away once checkout alone is more than the providers can take, and then hardly more than the maths requires.
4. **The smart part is noticing what kind of trouble it is.** The useful thing the controller does is tell "one
   provider is in trouble" from "all providers are". When all are, it switches off retries and circuit breakers,
   and that cut refusals 3 to 5 times. Automatically adjusting each provider's speed limit made things worse,
   because the limits were already known. That feature is switched off.
5. **Where it fails:**
   - Redis becoming *slow*, not dead: 50 ms slower made the slowest payments 350 ms slower, while every health
     check stayed green.
   - More payments than the providers can take in total: in a sale with 10 times the normal traffic, about 60% of
     checkout was turned away. Only more provider capacity fixes that.
   - Redis going down: the system stops taking payments on purpose (it "fails closed"). That's safer than charging
     without a record.
   - Clients that retry without a limit: a 15-second outage became 3 to 5 times the normal traffic, plus a crowd
     arriving all at once when it ended.

## How it is built

### The pieces

```mermaid
flowchart LR
    client["Shops / test load"] --> nginx["nginx :8080<br/>shares out requests"]
    nginx --> app

    subgraph app["FlowControl servers"]
        fc1["flowcontrol-1"]
        fc2["flowcontrol-2"]
        fc3["flowcontrol-3 (optional)"]
    end

    app -->|"payment IDs, limits,<br/>payments to check on, who's alive"| redis[("Redis<br/>shared memory")]
    app <-->|"batch payments"| kafka[("Kafka<br/>queue")]
    app -->|"payments and look-ups"| sim["Fake providers<br/>A / B / C"]

    subgraph monitoring["Graphs"]
        prometheus["Prometheus<br/>collects numbers"]
        grafana["Grafana dashboard"]
    end

    prometheus -->|"reads every 5 s"| app
    grafana --> prometheus
    client -.->|"the test tool sends its numbers too"| prometheus
```

All the servers are identical. Anything they must agree on is kept in Redis:
- which payment IDs are already taken;
- the shared speed limits;
- the "unknown" payments still to be checked;
- which servers are alive.

nginx never sends a payment to a second server after the first one has it, because the first may already have taken
the money.

For network tests, a tool called Toxiproxy sits between the servers and Redis, and between the servers and the fake
providers. It can slow the connection down, cut it, or make it hang.

### What happens to one payment

```mermaid
flowchart TD
    api["A payment arrives<br/>shop, payment ID, checkout or batch"] --> claim

    claim{"Step 1: is this payment ID new?<br/>(checked in Redis)"} -->|"seen before"| replay["Send back the first answer<br/>(or 'still working on it')"]
    claim -->|"new"| admit{"Step 2: under the speed limits?<br/>overall and per shop;<br/>batch leaves room for checkout"}
    admit -->|"no"| throttled["429: too many, try again later<br/>no money taken"]
    admit -->|"yes"| route["Step 3: pick the best provider<br/>speed, errors, fees, how busy"]

    route --> stack
    subgraph stack["For each provider"]
        breaker["Circuit breaker<br/>stops sending to a failing provider<br/>(never all at once)"] --> queue["Waiting line<br/>at most 90% of the provider's limit,<br/>checkout before batch"]
        queue --> measured["Measuring<br/>how fast, how many errors"]
        measured --> http["Send it, wait up to 250 ms"]
    end

    http --> outcome{"Result"}
    outcome -->|"approved / declined"| done["Answer the shop and keep the answer for 24 h"]
    outcome -->|"too busy"| spill["Try another provider<br/>with the time left"]
    outcome -->|"error, no money taken"| retry["Try another provider<br/>(at most ~10% extra)"]
    outcome -->|"no answer in time"| unknown["Tell the shop 'unknown'<br/>never send it again"]
    unknown --> reconciler["Checker (on any server)<br/>asks the provider later<br/>what really happened"]

    controller["Controller, every 100 ms<br/>one provider in trouble, or all?"] -.->|"watches"| measured
    controller -.->|"all in trouble: breakers may not<br/>cut anyone off; pause retries"| breaker
    membership["Who's alive<br/>(each server checks in via Redis)"] -.->|"shares the 90% between<br/>the servers that are alive"| queue
```

The six possible results:

| Result | What it means | HTTP code | Can the shop try again? |
|---|---|---|---|
| APPROVED | money taken | 201 | no need |
| DECLINED | the customer's bank said no | 402 | no |
| FAILED | the provider had an error, no money taken | 502 | yes, with the same payment ID |
| REJECTED | too busy, no money taken | 503 | yes, a bit later, same ID |
| THROTTLED | too many payments too fast | 429 | yes, after the `Retry-After` wait |
| UNKNOWN | no answer in time: **money may have been taken** | 202 | look it up, or resend with the same ID (it won't charge twice) |

**Built with:** Java 25, Spring Boot 4.2, Redis 7, Kafka 4.1, nginx 1.29 and Docker Compose. Testing tools: k6 2.4
(load), Toxiproxy 2.12 (network problems), and Prometheus 3.5 with Grafana 12.1 (graphs).

## How it was tested

**The setup.** Three fake providers:
- A: 500 payments a second, 80 ms on average, 99.9% reliable;
- B: 300 a second, 120 ms, 99.5% reliable;
- C: 200 a second, 50 ms, 99.99% reliable.

That's 1,000 a second in total. The main overload test sends 2,000 a second, twice what the providers can take.

**Two ways of testing.**
- **Weeks 1–5, all in one program:** FlowControl and the fake providers run together. Each test runs for 3 seconds
  and is repeated 3 times, and the tables show the middle result. Tests include:
  - normal traffic at 900 a second (90% of the total);
  - overload at 2,000 a second;
  - bursts, and a spike to 3,000 a second;
  - broken providers: B 4 times slower, C failing half its payments, C not answering, everyone unreliable,
    everyone getting slowly worse, and on-off problems.
- **Weeks 6–7, the real setup over the network, at half size:** providers 250/150/100 a second and an overall
  limit of 500, so that one computer could run everything. Speeds and time limits are unchanged, so the behaviour is
  the same, just smaller. **At half size, 450 a second is the "normal traffic" test.** The load came from the built-in
  tester in week 6 and from k6, a separate tool, in week 7. Both tools were checked against each other first: P99 of
  227 vs 226 ms, and the same number of payments let through.

**The truth comes from the fake providers' own records,** not from the test tools. The simulator writes down every
payment, so double charges and hidden payments are counted exactly.

**Rules followed:**
- Change only one thing between two rows of a table, so you can see what that one thing does.
- Repeat tests, because single runs misled more than once.
- Check that the computer isn't the bottleneck. Freshly started Java servers need about 30 s to warm up, and one
  early test was slow because the computer was overloaded, not because of a bug.

## What we found

### 1. Too much traffic: say "no" early, keep spare room, let the waiting customer go first (week 2)

In week 1, FlowControl sent everything and let the providers get swamped. Week 2 added three things:
- **speed limits before sending:** a budget per provider, refilled every second (a *token bucket*);
- **10% spare room:** each provider gets at most 90% of what it can take;
- **a waiting line** where checkout goes before batch.

Each figure below is the middle result of 3 runs.

| Traffic | Design | Turned away | Unknown | Hidden payments | P99 | Checkout turned away |
|---|---|---|---|---|---|---|
| 2,000/s | week 1: no limits | 47.1% | 30.5% | 1,793 | 249 ms | 46.7% |
| | limit at 100% of what providers can take | 48.4% | 1.5% | 83 | 242 ms | 49.2% |
| | limit at 90% | 53.5% | **0.2%** | **10** | **212 ms** | 53.1% |
| | 90% + waiting line + checkout first | 52.5% | 0.6% | 35 | 238 ms | **23.2%** |
| bursts, 450/s on average | limit at 90% | 16.7% | 0.4% | 5 | 212 ms | 16.1% |
| | 90% + waiting line + checkout first | **1.0%** | 0.4% | 5 | 202 ms | **0.0%** |

- **Limits before sending made the biggest difference:** unknown results fell from 30% to 1.5%, and hidden payments
  from 1,793 to 83. Overloading a provider doesn't just lose payments; it turns them into "maybe charged".
- **The 10% spare room did the rest.** A provider running at 100% is unstable: unknown results jumped between 0.9%
  and 3.3% from run to run. At 90% it was 0.2% and steady. The cost is about 5 more payments in 100 turned away.
- **The waiting line smooths out bursts** (16.7% turned away fell to 1.0%). **Checkout first** moves the refusals onto
  batch: checkout turned away fell from 53% to 23%.

### 2. Picking a provider: share by size, and score them when they misbehave (week 3)

Each column changes one thing:

| Traffic | Measure | Take turns (week 2) | Share by size | Best of two random | Scored | Scored + try another |
|---|---|---|---|---|---|---|
| 900/s | turned away | 14.2% | **0.0%** | 1.9% | 1.6% | 1.0% |
| 2,000/s | checkout turned away | 23.9% | 13.2% | 16.3% | 15.2% | **12.0%** |
| B 4× slower | unknown / hidden | 11.6% / 305 | 10.6% / 277 | 5.7% / 150 | **5.3% / 142** | 5.5% / 148 |
| B 4× slower | checkout turned away | 8.4% | 9.4% | 2.2% | **0.6%** | 1.2% |
| C fails half | failed | 3.8% | 3.7% | 3.9% | **1.2%** | 1.6% |

- **Sharing by size costs nothing and fixes normal traffic.** Taking turns sent the smallest provider, C, a third of
  everything.
- **No method wins everywhere.** When all providers behave, sharing by size is exact. When they misbehave, the
  *scored* method is the only one that notices errors, and it halves hidden payments. It gives each provider one
  score from its speed, error rate, fees and how busy it is. Unknown results and hidden payments are the dangerous
  numbers, so "scored + try another when busy" is the default.
- Methods that chase the least busy provider can cause a **stampede**: everyone piles onto whichever provider looked
  free a moment ago. "Best of two random" avoids most of it.

### 3. Handling failures: good when one provider breaks, harmful when all do (week 4)

Week 4 added three things, one at a time:
- **circuit breakers:** stop sending to a provider that keeps failing;
- **retries:** try a failed payment elsewhere, only when no money was taken;
- **a checker:** finds out what happened to every "unknown" payment.

| Traffic | Measure | Week 3 | + breakers | + retries | + checker |
|---|---|---|---|---|---|
| any | **still unknown at the end** | up to 140 | up to 52 | up to 48 | **0 every time** |
| B 4× slower | unknown / hidden | 5.2% / 132 | **1.9% / 50** | 1.8% / 47 | 1.9% / 48 |
| C fails half | failed | 1.7% | 0.8% | **0.1%** | 0.1% |
| everyone unreliable | turned away / checkout turned away | 2.1% / 0.0% | 14.5% / 5.0% | **29.9% / 18.0%** | 27.2% / 15.9% |

- **The checker is the big safety win.** Every "unknown" payment is followed up until the provider says what
  happened, so no payment stays "maybe" forever.
- **Breakers and retries help when one provider is in trouble, and hurt when all are.** With everyone unreliable,
  breakers shut off providers that were still useful, and retries used up what capacity was left. Payments turned
  away rose from 2% to 30%. (Retries only happen when no money was taken, never after "unknown", and add at most 10%.)

### 4. The controller: work out what kind of trouble it is (week 5)

A controller checks every 100 ms. If providers holding half the capacity or more are in trouble for 2 checks in a
row, it's **"everyone's in trouble" mode**. It only ends when fewer than a quarter are in trouble for 3 checks in a
row. Using two thresholds stops it flipping back and forth. In that mode, it keeps the breakers from cutting off
providers and pauses retries.

| Traffic | Measure | Week 4 | + "everyone's in trouble" mode | + automatic speed limits |
|---|---|---|---|---|
| everyone unreliable | turned away / checkout turned away | 17.1% / 13.6% | **2.4% / 0.8%** | 1.7% / 0.8% |
| everyone slowly worse | turned away / checkout turned away | 16.5% / 4.2% | **4.9% / 1.7%** | 3.7% / 2.0% |
| on-off problems | turned away / checkout turned away | 32.9% / 21.1% | **6.9% / 3.2%** | 10.4% / 3.5% |
| only B 4× slower | unknown / hidden | 1.8% / 45 | 1.9% / 48 | **5.7% / 153** |

- **The mode cut refusals 3 to 5 times when everyone was in trouble, and changed nothing when only one provider
  was.** It never switched on wrongly. Without the two thresholds, on-off problems flipped it 8 times instead of 2,
  and one slow provider set off a false alarm.
- **Automatically adjusting each provider's speed limit made things worse.** This method (*AIMD*, the one the
  internet's TCP uses) is meant for limits you don't know. Here the limits were known, and the scoring already
  moved traffic away from a slow provider. So its cuts only shuffled traffic around, set off false alarms, and
  tripled hidden payments when B was slow. It is still there, but switched off.

### 5. Several servers: keep payments safe, share the limits (week 6)

**Adding a second server broke safety before it broke speed.** At first each server kept its own list of payment
IDs. Sending the same ID to both servers charged **11–12 of 20 payments twice**. A crashed server forgot its
"unknown" payments, so a retry charged the customer again. And every limit doubled.

Moving the payment IDs, the limits and the "check later" list into Redis fixed all three:
- **0 of 20** charged twice;
- a crashed server's "unknown" payments were checked by the other server within seconds;
- each shop's limit stayed the same however many servers there were.

The week 6 test, over the network at half size, with 1,000 payments a second against a limit of 500 (each figure
is the middle of 3 runs):

| Setup | Let through per second | Checkout turned away | Double charges |
|---|---|---|---|
| 1 server, limits in Redis | 516 | 48.9% | 0 |
| 2 servers, limits in Redis | 516 | 49.0% | 0 |
| 3 servers, limits in Redis | 516 | 49.0% | 0 |
| 2 servers, each with its own limits | 999 (twice the limit) | 21.4% | 0 |
| 2 servers, Redis + **room kept for checkout** | 513 | **8.9%** | 0 |

- **A shared limit holds exactly,** however many servers there are. Separate limits let through twice as much
  with two servers.
- **At first the shared limit didn't care about checkout**, so batch used up checkout's share. Making batch leave 20%
  of the limit for checkout cut checkout turned away from 49% to 8.9%.
- **Redis costs about 1.2 ms per payment**, against the providers' 50–120 ms.
- **Killing a server in the middle of a test** (normal traffic, half size): when each server had a fixed half of
  each provider, the survivor kept only half the capacity, and 28.7% were turned away. Now each server checks in
  with Redis and takes 90% ÷ the number of servers alive. The survivor took over the dead one's share within about
  1 s: 15.3% turned away, and checkout 3.9%.
- **Killing Redis:** the system stopped taking payments on purpose (503). Nothing was sent without a record. When
  clients resent with the same ID afterwards, every payment was settled (except one ID in one of three runs, still
  unexplained), and nobody was charged twice.

### 6. Real-life traffic: patterns, problems over minutes, network trouble, clients that retry (week 7)

Tested with k6 against 2 servers at half size, in 2-minute runs after 30 s of warm-up, and read in 5-second slices
instead of one average. **Each test was run once**, so treat small differences as noise.

**Traffic patterns.** The system behaves like a pipe: it lets through about 450 a second (90% of capacity) and turns
the rest away in milliseconds.

| Pattern | Busiest moment (per second) | Turned away overall | Checkout turned away | Slowest 5-second slice, P99 |
|---|---|---|---|---|
| ramp: 225 → 1,125 → 225 | 1,125 | 37.9% | 5.7% | 240 ms |
| flash sale: 225, then 2,250 for 30 s | 2,250 | 62.0% | 46.7% | 282 ms |
| a day squeezed into 2 minutes: night 90, lunch 630, evening 720 | 720 | 12.7% | 0.2% | 234 ms |
| random spikes: six, each 2–4× normal | about 1,700 | 31.1% | 12.1% | 262 ms |

- **Nothing collapsed.** At 5 times capacity, the amount let through stayed level.
- **The real limit is the providers' pace (450 a second), not the overall limit (500).**
- **It reacts and recovers fast.** After every spike, refusals were back to about 0% within 2 seconds, and nothing
  lingered afterwards.
- **Plan for the busiest moment, not the average.** The squeezed day averages 356 a second, well under capacity, yet
  12.7% was turned away at its peaks (all of it batch).

**Problems on a timetable** (normal traffic, each problem lasting 15 s unless noted):

| Problem | Turned away during it | P99 of answered payments | Back to normal |
|---|---|---|---|
| provider C 20× slower, for 30 s | about 19% (C's share of the capacity) | steady, about 230 ms | within 5 s |
| Redis 5 ms slower | no change | 41 ms slower | – |
| Redis 50 ms slower | 7–9% | **536–587 ms** | within 5 s |
| Redis refusing connections | 100% (stops on purpose) | – | within 5 s |
| Redis hanging (no reply) | 100% (a 200 ms time limit turns the hang into a clean failure) | – | within 5 s |
| one of two servers killed | 9% just then, then 0.5–0.8% | about 225 ms | about 1 s |

- **Slow is worse than dead.** Each payment makes about 8 trips to Redis, one after the other, so 5 ms slower
  becomes about 40 ms slower per payment. At 50 ms slower, a 300 ms target breaks. Yet every health check stays
  green, and nothing reacts, because the breakers and the controller watch the providers, not Redis.
- **Time limits turn a hang into a clean failure.** A hanging Redis behaved just like a dead one, because Redis
  requests give up after 200 ms. The library's default is 60 seconds.

**Clients that retry** (Redis down for 15 s; each payment tried up to 5 times, always with the same payment ID):

| How the client retries | Tries per payment | Busiest moment, tries per second (normal: 450) | Checkout turned away | Right after the outage |
|---|---|---|---|---|
| no retries | 1.00 | 450 | 23.4% | 2.9% turned away in the first 5 s |
| retry at once | 2.04 | **2,250** | 22.5% | 0.3% turned away in the first 5 s |
| wait longer each time, with some randomness, and respect `Retry-After` | 1.98 | 1,587 | **10.0%** | slower: 25%, then 14% turned away |

- **Retrying is safe** (no double charges) because every try uses the same payment ID.
- **When the system is already full, retries don't help.** Each retry adds load, so more payments get turned away.
- **Retrying at once multiplies traffic 5 times** against something that is down, and gains nothing.
- **Waiting between tries saves payments that last through the outage, but still triples the traffic.** Every
  client is told to wait exactly 1 second, so their retries arrive in waves, and the backlog hits all at once when
  Redis comes back. It also makes people wait: P99 was about 3.5 s even when nothing was wrong, because a refused
  payment waits at least that 1 second.

## Where it holds and where it fails

Measured against a sample target: 99 of 100 checkout payments answered within 300 ms, and fewer than 1 in 100
checkout payments turned away. These verdicts come from the tests above. The full test of every pattern against
every problem (step 50) was not run.

| Situation | Fast enough (P99 < 300 ms)? | Few enough turned away (< 1%)? | Why |
|---|---|---|---|
| normal traffic, up to 90% of capacity | yes | yes | what it was designed for |
| a squeezed day (peaks 1.6× normal) | yes | yes | batch takes the refusals at the peaks |
| up to about 1.6× capacity | yes | yes | checkout alone still fits |
| past about 2× capacity, flash sales | yes | **no** | checkout alone is more than the providers can take: maths, not a bug |
| one provider slow or failing | yes | borderline (0.7–1.7%) | its share of the capacity is gone while it lasts |
| one of two servers killed | yes | yes, after about 1 s | the survivor takes over its share |
| Redis slow (50 ms) | **no** | no | about 8 trips per payment multiply the delay; nothing reacts |
| Redis down or hanging | – | **no (100%)** | stops on purpose: no record, no payment |
| clients that wait and retry | **no** (about 3.5 s) | better (23% → 10% during an outage) | retries swap refusals for waiting and extra load |

## Limits of these tests

- **Fake providers.** Real providers have slow outliers, limits and failures the simulator doesn't copy. And you
  don't know their capacity in advance, which is exactly where automatic speed limits might be useful.
- **One computer.** Everything ran on one machine (12 CPUs), including the test tool, so tests ran at half size
  with warmed-up servers. The network between containers is much faster than a real one.
- **Short or single tests.** Weeks 1–5 ran 3 seconds per test (3 repeats). Week 7 ran each 2-minute test once, so
  a difference of a point or two there is noise.
- **The target was chosen here.** The 300 ms and 1% targets are examples, not business requirements.
- **Known weak spots:**
  - about 8 trips to Redis per payment (could be fewer);
  - each server learns about a broken provider on its own, so two servers send it about twice as many doomed payments;
  - restarting a killed server cost more than the kill itself (17.8% turned away just after it came back; not yet
    explained);
  - about 20% of batch payments through Kafka come back "unknown" at first, because they use checkout's 250 ms time
    limit, before the checker settles them.

## What could come next

- **The full target test (step 50):** every traffic pattern against every problem, repeated, with 1, 2 and 3
  servers, checked against the target in each 5-second slice.
- **Fewer trips to Redis:** combine checking the payment ID with the speed limits, and do the "check later" list
  bookkeeping in one step each.
- **A retry cap in the clients,** and a server-side `Retry-After` wait that grows (with some randomness) while an
  outage lasts.
- **Using the Kafka queue at busy times:** park batch payments instead of turning them away, and handle them in the
  quiet periods.
- **Sharing provider health between servers,** if learning separately matters with more servers.

## Running the tests yourself

You need Java 25 or newer, and Docker with Compose v2. Run these from the project folder.

```bash
# The setup at half size with graphs: 2 servers, nginx on :8080, Grafana on :3000 (dashboard at /d/flowcontrol)
INSTANCES=2 docker compose -f compose.yaml -f compose.bench.yaml --profile monitor up --build -d --wait
docker compose stop kafka   # the tests send batch payments directly

# 450 payments a second for 60 s with k6 (Windows Git Bash: put MSYS_NO_PATHCONV=1 first)
docker compose --profile bench run --rm --no-deps k6 run -q -e RATE=450 -e DURATION=60s /scripts/charges.js

# A traffic pattern (SHAPE=ramp|flash|daily|spikes) or retrying clients (RETRY=naive|backoff), then the table
docker compose --profile bench run --rm --no-deps k6 run -q -e SHAPE=flash --out json=/results/flash.json.gz /scripts/charges.js
python k6/timeline.py target/k6/flash.json.gz

# Problems on a timetable (the servers must go through Toxiproxy)
REDIS_HOST=toxiproxy SIMULATOR_URL=http://toxiproxy:9090 INSTANCES=2 \
  docker compose -f compose.yaml -f compose.bench.yaml --profile chaos --profile monitor up --build -d --wait
python k6/chaos.py demo "20+20 slow provider-c 20" "55+15 cut redis" "85+15 kill flowcontrol-2"
python k6/timeline.py target/k6/demo.json.gz

# The week 1-5 tests, all in one program (Windows: use ; instead of : in CP)
sh ./mvnw -q package -DskipTests
CP="target/classes:$(sh ./mvnw -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
java -cp "$CP" io.flowcontrol.Main
```
