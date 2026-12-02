# Results

Evidence produced by the platform itself during the official acceptance campaign
`20261127T114722Z`, on the simulation run `demo-20261127T112019`. Every file here is an
unedited copy of what the pipeline wrote in `reports/`, which is regenerated at each run
and not versioned.

| Result | Value | Evidence |
|---|---|---|
| Acceptance tests | **18 / 18 passed** (T01–T18, from Docker to governance) | [`acceptance/acceptance.md`](acceptance/acceptance.md) + one log per test |
| Lambda reconciliation | **513 / 513 counties match**: 31,065,426 votes in batch = 31,065,426 in live, 0 unexplained gap | [`reconciliation/demo-20261127T112019.md`](reconciliation/demo-20261127T112019.md) |
| Source profiling | MEDSL 94,151 rows; Census ACS 3 vintages (3,221 / 3,220 / 3,221 counties) | [`data_quality/profiling/`](data_quality/profiling/) |
| Great Expectations | 5 suites, every outcome as expected (including the negative control that must fail) | [`data_quality/great_expectations_summary.json`](data_quality/great_expectations_summary.json) |
| ML model (Spark MLlib + MLflow) | `rf_depth3`, test year 2020: **ROC-AUC 0.913**, recall 1.000 (5 / 5 flips), F1 0.435 | [`ml/model_card_state_flip_classifier.md`](ml/model_card_state_flip_classifier.md) |
| Governance & security | G1–G8 passed; catalogue of 52 datasets checked against the real tables | [`governance/`](governance/) |

Anomalies injected by the simulator in this run, and absorbed by the pipeline: 76
duplicates, 41 late events, 14 corrupted events (quarantined), 9 malformed JSON (Kafka DLQ).
The events themselves are in [`../data/sample/election_night_2020/`](../data/sample/election_night_2020/).

## Reproduce

```bash
bash scripts/lake.sh run-all      # build and run the whole platform (13 steps)
bash scripts/lake.sh acceptance   # T01–T18 -> reports/acceptance/<time>/acceptance.md
```
