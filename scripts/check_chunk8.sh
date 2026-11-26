#!/usr/bin/env bash
# Chunk 8 acceptance tests T12 (Spark MLlib) and T13 (MLflow).
# Needs chunk 7 done (make gold-batch). A scored simulation run is optional:
# if one exists in Gold (make gold-live), it is scored too.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

echo "1) Unit tests (rules, Gold SQL, ML: no leakage)"
docker compose run --rm -T --no-deps spark python -m unittest discover -s tests -v

echo "2) MLflow server"
docker compose up -d --build mlflow
for i in $(seq 1 40); do
  status=$(docker inspect -f '{{.State.Health.Status}}' "$(docker compose ps -q mlflow)" 2>/dev/null || echo starting)
  [[ "$status" == "healthy" ]] && break
  sleep 3
done
[[ "$status" == "healthy" ]] || { echo "MLflow is not healthy: docker compose logs mlflow"; exit 1; }
echo "   MLflow healthy: http://localhost:5000"

echo "3) Gold batch (features need state_history + county_features), then training"
docker compose run --rm -T spark python jobs/gold_batch.py
docker compose run --rm -T spark python jobs/train_flip_model.py

echo "4) Score the latest simulation run, if there is one"
docker compose run --rm -T spark python jobs/predict_live.py || echo "   (no run to score: optional)"

echo "5) Checks"
docker compose run --rm -T spark python jobs/inspect_ml.py

echo
echo "Chunk 8: ALL TESTS PASSED  (open http://localhost:5000, experiment us-elections-flip)"
