#!/usr/bin/env bash
# What breaks with two FlowControl instances (step 38); rerun after steps 39-41 to see each fixed.
# Needs the Compose stack up with a low merchant limit (MERCHANT_LIMIT=5 docker compose up --build -d --wait), curl and jq.
# Truth is the simulator's ledger: how many providers really charged a key.

A=http://localhost:8081   # instance 1
B=http://localhost:8082   # instance 2
LB=http://localhost:8080  # nginx, taking turns
SIM=http://localhost:9090
JSON='Content-Type: application/json'

charge() { # base merchant key -> "STATUS OUTCOME PROVIDER"
  curl -s -w ' %{http_code}' -XPOST "$1/charges" -H "$JSON" -H "Merchant-Id: $2" -H "Idempotency-Key: $3" -d '{"amountCents":1500}' |
    awk '{status=$NF; $NF=""; print status, $0}' | { read -r status body; echo "$status $(echo "$body" | jq -r '"\(.outcome) \(.provider)"' 2>/dev/null)"; }
}

charged() { # merchant key -> how many providers have it APPROVED in their own books
  local n=0 p
  for p in provider-a provider-b provider-c; do
    if curl -s "$SIM/sim/$p/charges" -H "Idempotency-Key: ${#1}:$1:$2" | grep -q '"APPROVED"'; then n=$((n + 1)); fi
  done
  echo $n
}

slow_providers() { for p in provider-a provider-b provider-c; do curl -s -o /dev/null -XPUT "$SIM/sim/$p/condition" -H "$JSON" -d '{"latencyFactor":20,"failureRate":0}'; done; }
heal_providers() { for p in provider-a provider-b provider-c; do curl -s -o /dev/null -XDELETE "$SIM/sim/$p/condition"; done; }

run=$(date +%s) # fresh keys every run
echo "Warming up both instances (the first charges after a start are slow, see step 37c)"
for i in $(seq 1 20); do charge $A "warm$run-$i" w >/dev/null; charge $B "warm$run-$i" w >/dev/null; done

echo
echo "1) The same key sent to instance 1, then to instance 2 (a client retry the load balancer sent elsewhere)"
twice=0; total=20
for i in $(seq 1 $total); do
  key="dup-$run-$i"; shop="shop$run-$i" # a merchant per key, so the low merchant limit never interferes
  first=$(charge $A "$shop" "$key"); second=$(charge $B "$shop" "$key")
  n=$(charged "$shop" "$key")
  [ "$n" -ge 2 ] && twice=$((twice + 1))
  [ "$i" -le 5 ] && echo "   $key: instance 1 -> $first | instance 2 -> $second | charged $n time(s)"
done
echo "   => $twice of $total keys charged at two providers"

echo
echo "2) 300 charges from one merchant, 10 at a time; each instance allows MERCHANT_LIMIT per second"
now() { perl -MTime::HiRes=time -e 'printf "%.2f", time'; }
burst() { # url merchant -> "N let through in T s = R/s"
  local start end through
  start=$(now)
  through=$(seq 1 300 | xargs -P 10 -I{} curl -s -o /dev/null -w '%{http_code}\n' -XPOST "$1/charges" -H "$JSON" -H "Merchant-Id: $2" -H "Idempotency-Key: k{}" -d '{"amountCents":100}' | grep -vc 429)
  end=$(now)
  echo "$through let through in $(echo "$end - $start" | bc) s = $(echo "scale=1; $through / ($end - $start)" | bc)/s"
}
echo "   instance 1 alone: $(burst $A "burst1-$run")"
echo "   both, via nginx:  $(burst $LB "burst2-$run")"

echo
echo "3) Instance 1 crashes while a charge is UNKNOWN"
slow_providers
echo "   POST lost-$run to instance 1: $(charge $A "lost$run" "lost-$run")"
docker compose kill flowcontrol-1 >/dev/null 2>&1   # a crash: no graceful shutdown
heal_providers
docker compose start flowcontrol-1 >/dev/null 2>&1
until curl -sf "$A/actuator/health" >/dev/null; do sleep 1; done
sleep 1
echo "   after the restart, GET at instance 1: HTTP $(curl -s -o /dev/null -w '%{http_code}' "$A/charges/lost-$run" -H "Merchant-Id: lost$run") (404 = never heard of it)"
echo "   the simulator's books: charged $(charged "lost$run" "lost-$run") time(s)"
echo "   the client retries: $(charge $A "lost$run" "lost-$run")"
sleep 1
echo "   the simulator's books now: charged $(charged "lost$run" "lost-$run") time(s)"

record() { docker compose exec -T redis redis-cli GET "attempt:${#1}:$1:$2" | jq -r '.outcome // "in progress"' 2>/dev/null || echo "none"; }

echo
echo "4) Instance 1 dies for good while a charge is UNKNOWN, and the client never asks"
slow_providers
echo "   POST gone-$run to instance 1: $(charge $A "gone$run" "gone-$run")"
docker compose kill flowcontrol-1 >/dev/null 2>&1
heal_providers
echo "   the record right after: $(record "gone$run" "gone-$run")"
sleep 4
echo "   4 s later, nobody asked: $(record "gone$run" "gone-$run") (settled by instance 2's reconciler?)"
docker compose start flowcontrol-1 >/dev/null 2>&1
until curl -sf "$A/actuator/health" >/dev/null; do sleep 1; done

echo
echo "5) Instance 1 dies mid-charge (before it can store any outcome)"
slow_providers
charge $A "mid$run" "mid-$run" >/dev/null &
sleep 0.1
docker compose kill flowcontrol-1 >/dev/null 2>&1
heal_providers
echo "   the record right after: $(record "mid$run" "mid-$run")"
echo "   the client retries at instance 2: $(charge $B "mid$run" "mid-$run")"
sleep 7
echo "   7 s later (timeout + 5 s grace passed): $(record "mid$run" "mid-$run")"
echo "   the client retries at instance 2: $(charge $B "mid$run" "mid-$run")"
echo "   the simulator's books: charged $(charged "mid$run" "mid-$run") time(s)"
docker compose start flowcontrol-1 >/dev/null 2>&1
until curl -sf "$A/actuator/health" >/dev/null; do sleep 1; done
