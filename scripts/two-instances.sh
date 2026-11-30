#!/usr/bin/env bash
# What breaks with two FlowControl instances (step 38); rerun after steps 39-41 to see each fixed.
# Needs the Compose stack up (docker compose up --build -d --wait), curl and jq.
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
for i in $(seq 1 20); do charge $A warm "w$run-$i" >/dev/null; charge $B warm "w$run-$i" >/dev/null; done

echo
echo "1) The same key sent to instance 1, then to instance 2 (a client retry the load balancer sent elsewhere)"
twice=0; total=20
for i in $(seq 1 $total); do
  key="dup-$run-$i"
  first=$(charge $A shop-a "$key"); second=$(charge $B shop-a "$key")
  n=$(charged shop-a "$key")
  [ "$n" -ge 2 ] && twice=$((twice + 1))
  [ "$i" -le 5 ] && echo "   $key: instance 1 -> $first | instance 2 -> $second | charged $n time(s)"
done
echo "   => $twice of $total keys charged at two providers"

echo
echo "2) 100 charges at once from one merchant (limit 200/s, burst 20): one instance vs both via nginx"
burst() { seq 1 100 | xargs -P 100 -I{} curl -s -o /dev/null -w '%{http_code}\n' -XPOST "$1/charges" -H "$JSON" -H "Merchant-Id: $2" -H "Idempotency-Key: k{}" -d '{"amountCents":100}' | grep -vc 429; }
echo "   instance 1 alone: $(burst $A "burst1-$run") let through"
echo "   both, via nginx:  $(burst $LB "burst2-$run") let through"

echo
echo "3) Instance 1 crashes while a charge is UNKNOWN"
slow_providers
echo "   POST lost-$run to instance 1: $(charge $A shop-a "lost-$run")"
docker compose kill flowcontrol-1 >/dev/null 2>&1   # a crash: no graceful shutdown
heal_providers
docker compose start flowcontrol-1 >/dev/null 2>&1
until curl -sf "$A/actuator/health" >/dev/null; do sleep 1; done
sleep 1
echo "   after the restart, GET at instance 1: HTTP $(curl -s -o /dev/null -w '%{http_code}' "$A/charges/lost-$run" -H 'Merchant-Id: shop-a') (404 = never heard of it)"
echo "   the simulator's books: charged $(charged shop-a "lost-$run") time(s)"
echo "   the client retries: $(charge $A shop-a "lost-$run")"
sleep 1
echo "   the simulator's books now: charged $(charged shop-a "lost-$run") time(s)"
