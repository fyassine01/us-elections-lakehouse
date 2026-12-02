# Model card: state_flip_classifier v5 (flip-20261126T201640)

MLflow run `d671744690e7459badb477cb3b75decc`. **Experimental**: a demonstration of a Spark MLlib + MLflow pipeline.

## Question and data

Will a state's winning party change compared with the previous presidential election?
One row per state and election, 204 rows in the years used (rows, flips per year: {2008: (51, 9), 2012: (51, 2), 2016: (51, 6), 2020: (51, 5)}).
Every feature comes from elections BEFORE the target year (no leakage, unit-tested).

## Protocol

- Train years [2008, 2012, 2016], test year 2020 (split by year, never at random).
- Candidates compared by time-ordered validation inside the training years: rf_depth3 AUC=0.726, rf_depth5 AUC=0.690, gbt_depth2 AUC=0.545, gbt_depth3 AUC=0.544. Chosen: **rf_depth3**.
- Balanced class weights computed on the training rows only.
- Decision threshold 0.185 (max F1 on validation folds; validation F1 0.240). The test year never influences it.

## Results

| set | rows | flips | AUC | F1 (flip) | precision (flip) | recall (flip) | accuracy |
|---|---|---|---|---|---|---|---|
| train | 153 | 17 | 0.971 | 0.479 | 0.315 | 1.000 | 0.758 |
| test 2020 | 51 | 5 | 0.913 | 0.435 | 0.278 | 1.000 | 0.745 |

Baselines on the test year:

- `never_flip`: accuracy 0.902, F1 (flip) 0.000
- `close_prev_margin_lt_5`: accuracy 0.843, F1 (flip) 0.500

## Test-year predictions (highest probability first)

| state | previous winner | actual winner | flipped | p(flip) | predicted |
|---|---|---|---|---|---|
| NV | DEMOCRAT | DEMOCRAT | 0 | 0.478 | 1 |
| NC | REPUBLICAN | REPUBLICAN | 0 | 0.405 | 1 |
| OH | REPUBLICAN | REPUBLICAN | 0 | 0.395 | 1 |
| FL | REPUBLICAN | REPUBLICAN | 0 | 0.395 | 1 |
| MI | REPUBLICAN | DEMOCRAT | 1 | 0.394 | 1 |
| AZ | REPUBLICAN | DEMOCRAT | 1 | 0.390 | 1 |
| GA | REPUBLICAN | DEMOCRAT | 1 | 0.361 | 1 |
| PA | REPUBLICAN | DEMOCRAT | 1 | 0.351 | 1 |
| WI | REPUBLICAN | DEMOCRAT | 1 | 0.326 | 1 |
| MN | DEMOCRAT | DEMOCRAT | 0 | 0.296 | 1 |
| VA | DEMOCRAT | DEMOCRAT | 0 | 0.291 | 1 |
| CO | DEMOCRAT | DEMOCRAT | 0 | 0.249 | 1 |
| ME | DEMOCRAT | DEMOCRAT | 0 | 0.248 | 1 |
| IN | REPUBLICAN | REPUBLICAN | 0 | 0.228 | 1 |
| NH | DEMOCRAT | DEMOCRAT | 0 | 0.227 | 1 |

## Most important features

- abs_prev_margin: 0.251
- prev_margin_pct: 0.121
- prev_other_share_pct: 0.120
- log_population: 0.092
- prev_turnout_growth: 0.087
- bachelor_rate: 0.087
- prev_two_party_margin_pct: 0.085
- income_k: 0.064

## Limits (read before quoting any number)

- About 50 rows per election and a handful of flips: metrics move a lot with one state.
- Three training elections cannot cover every political context; 2020 is a single test.
- A high score does NOT prove a generalisable forecasting ability (guide 10.3).
- ACS demographics for elections before 2016 come from the 2012 vintage (published after them).
- The live view (state_predictions) reuses this pre-election probability; the model does not see live counts, which have no history to learn from.
