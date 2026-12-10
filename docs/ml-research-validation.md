# HAISE AI HUNTER PRO — ML research validation

**Validation date:** 2026-11-26  
**Live execution:** disabled (`LIVE_TRADING_ENABLED=false`)  
**Scope:** offline model training, out-of-sample replay, forward shadow observations and safe local deployment. No SOL was spent, no wallet key was loaded, and no transaction was signed or broadcast.

## Result

Actual models were fitted and saved. The return model was **rejected** by the system's promotion gate: the held-out evidence does not show positive net expectancy or reliable prediction of net-positive marks. The trained risk classifier remains **offline research only**. Neither model enables strict paper orders or changes mandatory risk checks.

## Data acquired and provenance

Raw Parquet data lives under `outputs/ml_lab/raw/`, separate from the production SQLite database. The pinned inputs and per-file SHA-256 digests are in `outputs/ml_lab/sources.json`; processed inputs and experiment-specific hashes are stored beside each run report.

| Dataset / pinned revision | Files and rows downloaded | Bytes | License noted in source metadata | Use and limitations |
|---|---:|---:|---|---|
| [Slinky21 Pumpfun corpus](https://huggingface.co/datasets/Slinky21/Pumpfun_Memecoin_Corpus), `13bec2bf…` | 2 files; 27,733,294 rows | 785,146,263 | MIT metadata | June/July token and minute snapshot subset; filtered for coherent point-in-time curve observations. Dataset card and derived fields remain the source of truth. |
| [pumpdatafun trades sample](https://huggingface.co/datasets/pumpdatafun/pump-fun-trades-sample), `60ab4739…` | 2 files; 6,770,117 rows | 223,694,679 | CC BY 4.0 | One October 15 launch table and only one of four trade shards. It is not a complete day or a representative full-market sample. Used for fee inspection and separate replay. |
| [Loopholetape Pump.fun launches](https://huggingface.co/datasets/loopholetape/pumpfun-launches), `daed547e…` | 50 files; 2,262,628 rows | 328,165,593 | CC BY 4.0 | September 27–November 15 launch subset; filtered to 649,159 unique, decoder-complete, classic SOL-quoted launches with a resolved source-defined outcome and an observed f60 snapshot. |
| **Total** | **54 files; 36,766,039 rows** | **1,337,006,535 (~1.25 GiB)** | Mixed as above | The inputs are pinned and checksummed. The partial October trade shard and Loopholetape sampling rules limit representativeness. |

The Loopholetape risk cohort is conditional on the publisher's f60 capture rule (at least five buys). Its `rugged` field is the publisher's observed heuristic, not independently verified fraud. The risk model uses only `log1p(f60 real SOL reserve)` and snapshot age. Its target must not be interpreted as a general rug probability.

The Pump.fun fee page currently states a 1.25% total bonding-curve fee per trade for SOL- and USDC-paired curve coins; the replay applies 1.25% on each side. See the [official fee schedule](https://pump.fun/docs/fees). The replay also uses observed constant-product curve reserves and a measured network-fee median from the downloaded shard. No second arbitrary slippage haircut is added.

## Models fitted

Return experiment **`20261125T130719584475Z`** completed in 2.57 seconds on the bounded local ML environment. It trained and saved logistic-regression, LightGBM, XGBoost and CatBoost classifiers, plus LightGBM mean and q10/q50/q90 regressors, priced-profit/catastrophe/reserve-collapse heads, and an XGBoost interval-censored reserve-collapse survival model. The survival artifact contains 4,297 usable examples. The candidate grid and policy threshold were selected on chronological validation only; this was a compact comparison, not a broad hyperparameter search.

There were 36,284 training launch candidates and 17,498 validation candidates, but only 2,329 training and 1,375 validation examples had both a usable modeled entry and an observed price exit. Positive-after-cost labels were 473/2,329 in training and 325/1,375 in validation. Missing marks were excluded from supervised return labels.

The validation-selected ensemble had Brier score **0.1810**, ROC AUC **0.559**, and log loss **0.5497**. On the untouched 10-day July evaluation, the priced-profit classifier's AUC was **0.419**; the model selected 453 measured price pairs with mean net mark expectancy **−0.000452 SOL per 0.05 SOL stake** (about −0.90% of stake). This is negative evidence, not a profitable edge.

Separate October replay had 487 measured pairs and 105 selected pairs, with expectancy **−0.004070 SOL per 0.05 SOL stake** over one day. The current HAISE live-observation subset had only 19 measured pairs and 3 selected pairs, with expectancy **−0.008318 SOL per 0.05 SOL stake**. These small samples do not support a stable estimate.

The 0.3, 0.6 and 1 SOL book scenarios are in the run report. For interpretation, the reported historical book applies a deterministic 10% execution-failure stress assumption and treats exits without a price mark as zero-proceeds stress. Those are deliberately adverse stress conventions, **not observed fill outcomes or an estimate of real failure probability**. For example, the July 1 SOL model book ended at 0.02765 SOL (−0.97235 SOL; 18 unavailable-exit stresses), while the matched discovery book ended at 0.03932 SOL (−0.96068 SOL; 19 unavailable-exit stresses); the no-trade reference remained 1 SOL. The stress book does not demonstrate executable losses or a strategy advantage.

The separate risk experiment **`20261125T125854334791Z`** fitted a LightGBM depth-3 classifier on 649,159 cohort records (449,838 train, 75,009 validation, 124,216 untouched out-of-sample). Out-of-sample AUC was **0.788**, Brier **0.179** versus base-rate Brier **0.238** (24.7% Brier skill). This measures discrimination of the dataset-defined 300-second rugged label within that selected cohort; it is not an executable return result and is not connected to entry permission.

Artifacts include joblib weights, compact inference weights, model JSON/UBJ files, predictions, input hashes, policies and per-run reports under `outputs/ml_lab/runs/` and `outputs/ml_lab/risk/runs/`. Training code checks compact inference results against the fitted estimators on held-out feature rows. The risk-model serving manifest says `offline_research_only`; the return-model serving manifest says `rejected`.

## HAISE integration and current runtime

- The authenticated `GET /research/ml` endpoint returned HTTP 200 in **0.029 s** after deployment and exposed the latest run, measured label counts, offline risk-model metrics and forward-ledger counts.
- The dashboard tab was visually inspected at `/#research`. It was **not connected/authenticated** in that browser tab, so the rendered dashboard data itself was not independently verified; no credential was entered into the browser. The authenticated API response is the evidence for integration, not a claim that the browser displayed those metrics.
- The local service was gracefully restarted using the project lifecycle script. Health returned HTTP 200, state `ok`, crawler `receiving_and_persisting`, and 8 persisted token events at the post-restart check. Authenticated storage diagnostics identified the active database as the existing project `haise.db`; its process PID matched the health response. No database was reset.
- Subsequent forward status at **2026-11-25 13:19:49 UTC** showed 109 forecasts, 104 finalized observations, 4 v2 mark-based exits, 7 v2 unavailable-mark outcomes and 93 legacy stress-v1 results; five forecasts remained pending. The four hypothetical v2 exits sum to **−0.00641 SOL net mark P/L** under the configured cost model. This tiny, negative sample is not an edge or a fill record. Legacy rows were preserved and remain explicitly segregated.
- The training completion notification is recorded for the current run in `outputs/ml_lab/announced.json`. The application only records this marker when its configured Telegram notifier reports successful delivery. Commands `/datasets`, `/training`, `/models` and `/edge` are wired to the runtime status/report helpers; this validation did not issue a new inbound Telegram command.
- Automatic challenger evaluation is bounded to a six-hour check cadence and requires at least 1,500 new launches, at least a day of new data, and sufficient measured entry/exit evidence. The current `outputs/ml_lab/maintenance.json` state is `waiting_for_new_launches`; a combined local-plus-external challenger has therefore not yet been evaluated.
- `LIVE_TRADING_ENABLED=false`; the rejected return model is not allowed to open portfolio orders. Continuous collection is shadow research only while current evidence remains insufficient.

## Verification

- Focused ML runtime suite: **5 passed**.
- Complete project suite: **236 passed**.
- Windows process-identity and manual-restart policy checks: **passed**.
- Ruff lint: **passed**; formatting check: **105 files already formatted**.
- Python compilation: **passed** for `src/haise_hunter` and the ML tools.
- Post-deployment `/health`, `/research/ml`, `/storage` and `/research/capabilities` checks: **passed**; the capability API continues to report `live_trading_enabled=false` and no strict entry path with current providers.

## Remaining limitations

1. No positive, independently supported net trading edge was found; the return model is rejected and must not be promoted.
2. Dataset labels and market coverage are incomplete and selected. The single October trade shard is not a population-complete market history.
3. The risk model's target is a cohort-specific publisher heuristic; current HAISE inputs do not establish equivalence to that cohort.
4. Current local forward evidence is too small, and there are no verified v2 exits yet. Unobserved exits remain unknown rather than being called fills.
5. The local HAISE dataset is an out-of-sample benchmark in this run, not part of the original fit. A combined challenger is gated on additional matured data and has not run yet.
6. The browser tab used for visual review remained unauthenticated; authenticated dashboard data rendering was not proven in this browser session.
7. This work does not establish real-world sellability, liquidity execution, profitability, or suitability for live trading.
