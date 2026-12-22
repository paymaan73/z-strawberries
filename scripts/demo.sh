#!/bin/bash
# A curl tour of z-strawberries. Start the server first (sbt server/run), then:
#   scripts/demo.sh
# Needs curl and jq. Every step prints the command and the answer.
BASE=${BASE:-http://localhost:8080}
JSON='Content-Type: application/json'

# With API keys on the server, export ZSTRAWBERRIES_API_KEY and every call sends it.
curl() {
  if [ -n "${ZSTRAWBERRIES_API_KEY:-}" ]; then
    command curl -H "Authorization: Bearer $ZSTRAWBERRIES_API_KEY" "$@"
  else
    command curl "$@"
  fi
}

step() { echo; echo "### $*"; }
show() { echo "\$ $*"; }

post() { # post PATH JSON
  show "curl -s -X POST $BASE$1 -H '$JSON' -d '$2'" >&2
  curl -s -X POST "$BASE$1" -H "$JSON" -d "$2"
}

timeline() { # the timeline of one job, one line per event
  curl -s "$BASE/jobs/$1" | jq -r '.timeline[] | "  \(.kind): \(.message)"'
}

effects() {
  curl -s "$BASE/jobs/$1" | jq -r '.sideEffects[] | "  #\(.seq) \(.kind) \(.name) -> \(.undo)"'
}

step "1. Enqueue import_users: 8 rows into the app database, one every 400 ms"
ANSWER=$(post /jobs '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400","batch":"demo"}}')
echo "$ANSWER"
ID=$(echo "$ANSWER" | jq -r .id)
sleep 1.5

step "2. While it runs: its timeline so far"
show "curl -s $BASE/jobs/$ID | jq '.timeline'"
timeline "$ID"
echo "rows in the app database now:"
curl -s "$BASE/fake/app-db/users" | sed 's/^/  /'

step "3. Deleting a RUNNING job is refused with 409"
show "curl -s -X DELETE $BASE/jobs/$ID"
curl -s -w "\n  -> HTTP %{http_code}\n" -X DELETE "$BASE/jobs/$ID"

step "4. Stop it: the side effects are reverted, newest first"
show "curl -s -X POST $BASE/jobs/$ID/stop | jq '{status, progress}'"
curl -s -X POST "$BASE/jobs/$ID/stop" | jq -c '{status, progress}'
echo "timeline after the stop:"
timeline "$ID"
echo "side effects:"
effects "$ID"
echo "rows in the app database now (empty = reverted):"
curl -s "$BASE/fake/app-db/users" | sed 's/^/  /'; echo "  (end of rows)"

step "5. Interrupt (no revert): slow_report keeps the parts it already saved"
ID2=$(post /jobs '{"queue":"reports","handler":"slow_report","payload":{"steps":"20","name":"q4"}}' | jq -r .id)
echo "  job $ID2"; sleep 2.5
show "curl -s -X POST $BASE/jobs/$ID2/interrupt | jq '{status, progress}'"
curl -s -X POST "$BASE/jobs/$ID2/interrupt" | jq -c '{status, progress}'
effects "$ID2"

step "6. Now the stopped job can be deleted"
show "curl -s -X DELETE $BASE/jobs/$ID"
curl -s -w "\n  -> HTTP %{http_code}\n" -X DELETE "$BASE/jobs/$ID"

step "7. charge_card with an undo (refund): stop while it holds the charge"
ID3=$(post /jobs '{"queue":"payments","handler":"charge_card","payload":{"amount":"42.00","hold_ms":"5000"}}' | jq -r .id)
echo "  job $ID3"; sleep 1
curl -s -X POST "$BASE/jobs/$ID3/stop" | jq -c '{status}'
timeline "$ID3"
echo "the fake payment API:"
curl -s "$BASE/fake/payments" | sed 's/^/  /'

step "8. Hub: one user_signed_up event, three subscribers"
post /topics/user_signed_up/publish '{"payload":{"email":"sara@example.com","app_id":"shop-7"}}'
echo; sleep 1.5
show "curl -s '$BASE/jobs?limit=3' | jq ..."
curl -s "$BASE/jobs?limit=3" | jq -r '.[] | "  \(.queue)/\(.handler) \(.status) subscriber=\(.payload.subscriber)"'
echo "the fake Rails app received:"
curl -s "$BASE/fake/rails" | sed 's/^/  /'

step "9. Race: two price quotes, the faster one wins, the loser is cancelled"
RACE=$(post /races '{"a":{"queue":"default","handler":"fetch_quote","payload":{"provider":"slowbank","delay_ms":"3000"}},"b":{"queue":"default","handler":"fetch_quote","payload":{"provider":"fastpay","delay_ms":"300"}}}')
echo "$RACE" | jq -c '{a: .a.id, b: .b.id}'
sleep 1.5
for J in $(echo "$RACE" | jq -r '.a.id, .b.id'); do
  curl -s "$BASE/jobs/$J" | jq -r '"  \(.job.payload.provider): \(.job.status)"'
  timeline "$J" | sed 's/^/  /'
done

step "10. Flow: the parent runs after its children"
FLOW=$(post /flows '{"parent":{"queue":"emails","handler":"send_email","payload":{"to":"ops@example.com","app_id":"shop-1"}},"children":[{"queue":"imports","handler":"import_users","payload":{"count":"2","delay_ms":"200","batch":"flow"}},{"queue":"payments","handler":"charge_card","payload":{"amount":"9.99"}}]}')
PARENT=$(echo "$FLOW" | jq -r .parent.id)
echo "$FLOW" | jq -c '{parent: .parent.status, children: [.children[].status]}'
sleep 2.5
curl -s "$BASE/jobs/$PARENT" | jq -c '{parent: .job.status, children: [.children[] | {handler, status}]}'
timeline "$PARENT"

step "11. Flow with a failing child: parent fails, the running sibling is stopped"
FLOW2=$(post /flows '{"parent":{"queue":"emails","handler":"send_email","payload":{"to":"ops@example.com"}},"children":[{"queue":"payments","handler":"charge_card","payload":{"amount":"5.00","fail":"true"}},{"queue":"reports","handler":"slow_report","payload":{"steps":"30","name":"sibling"}}]}')
PARENT2=$(echo "$FLOW2" | jq -r .parent.id)
sleep 3.5
curl -s "$BASE/jobs/$PARENT2" | jq -c '{parent: .job.status, error: .job.error, children: [.children[] | {handler, status}]}'

step "12. Schedule: run in 2 seconds, and a recurring job every 2 seconds"
ID4=$(post /jobs '{"queue":"default","handler":"heartbeat","delaySeconds":2}' | jq -r .id)
REC=$(post /jobs '{"queue":"default","handler":"heartbeat","everySeconds":2}' | jq -r .id)
echo "  one-off: $(curl -s $BASE/jobs/$ID4 | jq -r .job.status)"
sleep 5
echo "  one-off after 5 s: $(curl -s $BASE/jobs/$ID4 | jq -r .job.status)"
echo "  recurring template: $(curl -s $BASE/jobs/$REC | jq -c '{status: .job.status, runs: [.children[].status]}')"
show "curl -s -X DELETE $BASE/jobs/$REC   # stops the recurring job"
curl -s -X DELETE "$BASE/jobs/$REC"; echo

step "13. Bounded queues: tiny_dropping (capacity 2) answers 429 when full"
for i in 1 2 3 4; do
  curl -s -o /dev/null -w "  enqueue $i -> HTTP %{http_code}\n" -X POST "$BASE/jobs" -H "$JSON" \
    -d '{"queue":"tiny_dropping","handler":"slow_report","payload":{"steps":"3"}}'
done

step "14. Queues"
curl -s "$BASE/queues" | jq -r '.[] | "  \(.config.name): waiting=\(.waiting) running=\(.running) partitions=\(.config.partitions) capacity=\(.config.capacity // "unbounded") \(.config.strategy)"'

step "15. Replay: a failed charge_card again in a sandbox, then with a fixed payload, then for real"
ID5=$(post /jobs '{"queue":"payments","handler":"charge_card","payload":{"amount":"7.00","fail":"true"}}' | jq -r .id)
for i in $(seq 1 50); do
  [ "$(curl -s "$BASE/jobs/$ID5" | jq -r .job.status)" = "Failed" ] && break; sleep 0.2
done
post "/jobs/$ID5/replays" '{}' | jq -c '{status, error, steps: [.steps[] | {target, outcome}]}'
FIX=$(post "/jobs/$ID5/replays" '{"payload":{"amount":"7.00"}}')
echo "$FIX" | jq -c '{status, editedKeys, steps: [.steps[] | {target, outcome}]}'
post "/jobs/$ID5/replays/$(echo "$FIX" | jq -r .id)/promote" '' | jq -c '{id, status, payload}'
