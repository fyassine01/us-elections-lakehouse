#!/usr/bin/env bash
# Chunk 3 test: send events to NiFi ListenHTTP and read them back from Kafka.
#   1 valid event          -> must reach topic election_results (key = county_fips)
#   1 business-invalid one -> must ALSO reach election_results (Spark quarantines it later)
#   1 malformed JSON       -> must reach the dead-letter topic election_results_dlq
# Usage: bash scripts/send_test_events.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
set -a; source .env; set +a

URL="http://localhost:${NIFI_LISTEN_PORT:-8088}/ingest"
RUN_ID="test-$(date -u +%Y%m%dT%H%M%S)"

post() {
  local label="$1" body="$2" out code
  out=$(curl -s -w $'\n%{http_code}' -X POST "$URL" \
          -H 'Content-Type: application/json' --data-binary "$body")
  code="${out##*$'\n'}"
  echo "POST ${label}: HTTP ${code}"
  [[ "$code" == "200" ]] || { echo "NiFi did not accept the event (is LIVE_TO_KAFKA running?)"; exit 1; }
}

post "valid" '{"event_id":"'"$RUN_ID"'-001","event_ts":"2026-11-10T12:00:00Z","election_year":2020,"update_seq":1,"state_po":"AZ","county_fips":"04013","county_name":"Maricopa","votes_dem":1000,"votes_rep":900,"votes_other":30,"total_votes_counted":1930,"expected_total_votes":10000,"expected_reliable":true,"pct_reporting":19.3,"source":"curl-test","is_simulated":true}'

post "business-invalid (bad FIPS, wrong sum)" '{"event_id":"'"$RUN_ID"'-002","event_ts":"2026-11-10T12:00:05Z","election_year":2020,"update_seq":1,"state_po":"AZ","county_fips":"4013","county_name":"Maricopa","votes_dem":1000,"votes_rep":900,"votes_other":30,"total_votes_counted":9999,"expected_total_votes":null,"expected_reliable":false,"pct_reporting":null,"source":"curl-test","is_simulated":true}'

post "malformed JSON" '{"event_id":"'"$RUN_ID"'-003", "votes_dem": 12,,}'

echo
echo "Waiting 5 s for NiFi to publish..."
sleep 5

consume() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic "$1" --from-beginning \
    --property print.key=true --property print.headers=true \
    --timeout-ms 8000 2>/dev/null | grep "$RUN_ID" || true
}

echo "== ${KAFKA_TOPIC} (expect 001 and 002, key 04013 / 4013)"
main=$(consume "$KAFKA_TOPIC"); echo "$main"
echo "== ${KAFKA_DLQ_TOPIC} (expect 003 with a dlq.reason header)"
dlq=$(consume "$KAFKA_DLQ_TOPIC"); echo "$dlq"

ok=0
grep -q -- "-001" <<<"$main" && grep -q -- "-002" <<<"$main" && ok=$((ok + 1))
grep -q -- "-003" <<<"$dlq" && ok=$((ok + 1))
if [[ $ok -eq 2 ]]; then
  echo -e "\n[PASS] T05 NiFi -> Kafka (main topic + dead-letter topic)"
else
  echo -e "\n[FAIL] T05 NiFi -> Kafka: check the LIVE_TO_KAFKA queues in the NiFi UI"; exit 1
fi
