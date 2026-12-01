# FlowControl

FlowControl sits between an online shop and the companies that actually take the money (payment providers). When a
customer pays, FlowControl decides which provider to send the payment to. It also decides what to do when a provider
is slow, broken or too busy.

It has three goals:

- handle as many payments as possible;
- keep waiting times short and steady;
- **never charge a customer twice.**

The payment providers here are fake: a simulator whose speed, size and error rate you can set. That makes it safe
to overload the system and break it on purpose. The measurements are in **[docs/RESULTS.md](docs/RESULTS.md)**.

## What it does

- **Never charges twice.** Each payment comes with a unique ID chosen by the shop, called an *idempotency key*. If the
  same ID arrives again, FlowControl returns the first answer instead of paying again. Sometimes a provider doesn't
  answer in time and nobody knows whether the money was taken. FlowControl does not try again blindly. It asks the
  provider later what happened.
- **Says "no" early instead of making people wait.** Each provider can handle only so many payments per second.
  FlowControl sends each one at most 90% of that. Payments over the limit are turned away right away (in
  milliseconds), so the ones that get through stay fast.
- **Puts the waiting customer first.** A payment can be marked `batch` (for example a monthly subscription that can
  wait). Batch payments are delayed or turned away before a customer at checkout is.
- **Picks the best provider for each payment.** It keeps measuring each provider's speed, errors, fees and how busy
  it is, and sends the payment to the best one. If that one is full, the payment goes to another. If a provider
  reports an error that took no money, the payment is tried once more somewhere else. These retries are capped at
  about 10% extra.
- **Stops one problem from spreading.** If a provider keeps failing, FlowControl stops sending it payments for a
  moment (this is called a *circuit breaker*). It never cuts off all the providers at once. A small controller checks
  every 100 ms whether one provider is in trouble or all of them are. If all of them are, it pauses retries and
  breakers, because they would only make things worse.
- **Runs on several servers at once.** The servers share what they need to agree on (payment IDs, limits, payments
  to check on later) through Redis, a fast shared store. Batch payments can wait in a Kafka queue.
- **Shows what is happening.** Live numbers for Prometheus, and a ready-made Grafana dashboard.

```mermaid
flowchart LR
    client["Shops / test load"] --> nginx["nginx :8080<br/>shares out requests"] --> app["FlowControl servers"]
    app --> redis[("Redis<br/>shared memory")]
    app <--> kafka[("Kafka<br/>queue for batch")]
    app --> providers["Payment providers A / B / C<br/>(simulator)"]
    prometheus["Prometheus + Grafana<br/>graphs"] -->|"reads numbers"| app
```

[docs/RESULTS.md](docs/RESULTS.md#how-it-is-built) has a more detailed drawing, showing each step a payment goes through.

## Try it

You need **Java 25 or newer**. For everything except the first option, you also need **Docker**.

### Option 1: one server, no Docker

The fake providers run inside the same program, so nothing else is needed.

```bash
sh ./mvnw -q package -DskipTests       # Windows: .\mvnw.cmd -q package -DskipTests
java -jar target/flowcontrol-0.1.0-SNAPSHOT.jar
```

Send a payment of $10.00 (1000 cents):

```bash
curl -i -X POST localhost:8080/charges -H 'Content-Type: application/json' \
  -H 'Merchant-Id: shop-1' -H 'Idempotency-Key: order-1001' -d '{"amountCents":1000}'
# HTTP/1.1 201
# Idempotent-Replayed: false
# {"outcome":"APPROVED","provider":"provider-a","reference":"provider-a_409d...","latencyMs":132}
```

Send exactly the same request again. You get the same answer, now with `Idempotent-Replayed: true`, and the customer
is **not** charged a second time. To look a payment up later, use `GET /charges/order-1001` with the same
`Merchant-Id` header.

### Option 2: the full setup

Two FlowControl servers behind nginx on port 8080, plus the provider simulator (port 9090), Redis and Kafka:

```bash
docker compose up --build -d --wait
```

Extras you can switch on:

| Add this | To get |
|---|---|
| `--profile three` and `INSTANCES=3` | a third server (port 8083) |
| `--profile monitor` | graphs: Prometheus (port 9091) and Grafana (port 3000, dashboard at `/d/flowcontrol`, no login) |
| `--profile chaos` with `REDIS_HOST=toxiproxy SIMULATOR_URL=http://toxiproxy:9090` | Toxiproxy, a tool that can make the network slow or broken on purpose |
| `-f compose.yaml -f compose.bench.yaml` | everything at half size, so load tests fit on one computer |

## Using the API

| Request | What it does |
|---|---|
| `POST /charges` | Take a payment. Headers: `Merchant-Id` (the shop), `Idempotency-Key` (the payment's unique ID), and optionally `Payment-Priority: interactive` (a customer is waiting, the default) or `batch` (it can wait). Body: `{"amountCents": 1000}` |
| `GET /charges/{key}` | Look up what happened to a payment (send the same `Merchant-Id`) |
| `GET /providers` | Live numbers for each provider |
| `GET /controller` | What the controller sees right now, and what it decided and why |
| `GET /actuator/health`, `/actuator/prometheus` | Is it running? And its numbers, for Prometheus |

Every payment ends in one of six results:

| Result | HTTP code | What it means | What the shop should do |
|---|---|---|---|
| APPROVED | 201 | the money was taken | nothing, it's done |
| DECLINED | 402 | the customer's bank said no | don't try again |
| FAILED | 502 | the provider had an error and took no money | try again with the same ID |
| REJECTED | 503 | too busy right now, no money taken | try again a bit later, same ID |
| THROTTLED | 429 | too many payments too fast, no money taken | wait the seconds in the `Retry-After` header, then try again |
| UNKNOWN | 202 | no answer in time: **the money may have been taken** | look it up with `GET /charges/{key}`, or resend with the same ID (it won't charge twice) |

You can also break the fake providers on purpose. `PUT /sim/provider-c/condition` with
`{"latencyFactor": 20, "failureRate": 0}` on port 9090 makes provider C 20 times slower, and `DELETE` on the same
address fixes it. The simulator also keeps its own record of every payment (`GET /sim/{provider}/ledger`,
`GET /sim/double-charges`). Tests use that record as the truth.

## Load tests and breaking things on purpose

```bash
# Send 450 payments a second for 60 s with k6, a load-testing tool (on Windows Git Bash, put MSYS_NO_PATHCONV=1 first)
docker compose --profile bench run --rm --no-deps k6 run -q -e RATE=450 -e DURATION=60s /scripts/charges.js
#   -e SHAPE=ramp|flash|daily|spikes   change the traffic pattern over time
#   -e RETRY=naive|backoff             make the test clients retry when they're turned away
#   --out json=/results/run.json.gz, then: python k6/timeline.py target/k6/run.json.gz   (a table, 5 s per line)

# Run a load test while things break on a timetable: a slow provider, Redis cut off, a server killed
python k6/chaos.py demo "20+20 slow provider-c 20" "55+15 cut redis" "85+15 kill flowcontrol-2"

# The original test, all in one program and at full size; add a word to run only matching tests, e.g. "2,000"
CP="target/classes:$(sh ./mvnw -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"   # Windows: ; not :
java -cp "$CP" io.flowcontrol.Main

# A demo of what goes wrong with two servers, and that it's fixed (needs curl and jq)
MERCHANT_LIMIT=5 docker compose up --build -d --wait && bash scripts/two-instances.sh
```

Two tips before you trust a load test:
- Check that the computer itself isn't the bottleneck (`docker stats`).
- Give freshly started servers about 30 s to warm up, because Java runs slowly at first. The k6 test already
  includes a 30 s warm-up.

## Settings

Settings live in [application.yml](src/main/resources/application.yml) under `flowcontrol:`. The Docker setup
changes some of them through environment variables.

| Setting | Default | What it controls |
|---|---|---|
| `providers` | A: 500/s, 80 ms; B: 300/s, 120 ms; C: 200/s, 50 ms | how big, fast, reliable and expensive each fake provider is |
| `timeout` | 250 ms | how long to wait for a provider before the result is UNKNOWN |
| `global-limit-per-second`, `merchant-limit-per-second` | 1,000 and 200 | the most payments per second overall, and per shop (over that: 429) |
| `routing` | `scored` | how to pick a provider; also `round-robin`, `random`, `weighted-random`, `smooth-weighted`, `least-loaded`, `power-of-two` |
| `retry.budget` | 0.1 | retries may add at most about 10% extra payments |
| `idempotency-store`, `limit-store` | `memory`, `local` | set to `redis` so several servers share them (the Docker default) |
| `batch-queue` | `direct` | set to `kafka` to put batch payments in a queue (the Docker default) |
| `simulator-url` | not set | use the separate simulator instead of the built-in fake providers |
| `controller.adaptive-rates` | false | automatic speed tuning per provider; it made things worse in tests, so it's off |

## Where the code is

```
src/main/java/io/flowcontrol/
  api/        the web endpoints: /charges, /providers, /controller
  engine/     what happens to one payment, start to finish; where payment IDs are stored; the Kafka queue
  limit/      the speed limits, the waiting line (customers first), the circuit breaker, the retry cap
  routing/    the different ways of picking a provider
  provider/   talking to a provider, measuring it, and the fake providers themselves
  control/    the controller (one provider in trouble, or all?) and the list of servers that are running
  Main.java   the built-in load tests
k6/           the k6 load test, the "break things on a timetable" script, and the table maker
grafana/      the Grafana dashboard
compose.yaml  the Docker setup; compose.bench.yaml makes it half size for load tests
docs/RESULTS.md   what was measured, and what it shows
```

Run the tests with `sh ./mvnw -q test`. The reports go to `target/surefire-reports/`.

## Status

This is a learning project, built step by step over eight weeks. The providers are fake, so the results show how
the ideas behave, not how any real payment company performs. [docs/RESULTS.md](docs/RESULTS.md#limits-of-these-tests)
lists the limits and what's still open.
