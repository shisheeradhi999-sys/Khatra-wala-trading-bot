"""Exploratory feature studies. These never update a serving policy."""

import json
import time

import joblib
import numpy as np
from ml_experiment import (
    BASE,
    CUT,
    LAB,
    LGBMClassifier,
    eligible,
    matrix,
    metrics,
    outcomes,
    pl,
    save,
)


def study():
    start = time.monotonic()
    run = json.loads((LAB / "latest.json").read_bytes())["run"]
    folder = LAB / "runs" / run
    june, october, local = [
        eligible(pl.read_parquet(LAB / (s + ".parquet"))) for s in ("june", "october", "local")
    ]
    early = june.filter(pl.col("t") + 420 < BASE)
    valid = june.filter((pl.col("t") >= BASE + 420) & (pl.col("t") + 420 < CUT))

    def rich(d):
        return np.column_stack(
            (matrix(d), d["n1"], d["buys1"] / d["n1"], d["wallets1"], d["prior_launches"])
        )

    def classifier():
        return LGBMClassifier(
            n_jobs=1, n_estimators=65, max_depth=3, num_leaves=8, verbosity=-1, random_state=71
        )

    model = classifier()
    model.fit(rich(early), outcomes(early, 4, 0.05)[0] > 0)
    joblib.dump(model, folder / "activity_creator_challenger.joblib")
    activity = {
        s: metrics(outcomes(d, 4, 0.05)[0] > 0, model.predict_proba(rich(d))[:, 1])
        for s, d in [
            ("validation", valid),
            ("july", june.filter(pl.col("t") >= CUT + 420)),
            ("october", october),
        ]
    }
    # Combine compatible geometry. Missing marks are a measured coverage target.
    # Local examples must not be used as negative sellability labels.
    cutoff = float(local["t"].quantile(0.65))
    train = pl.concat(
        [june, october, local.filter(pl.col("t") + 420 < cutoff)], how="vertical_relaxed"
    )
    test = local.filter(pl.col("t") >= cutoff + 420)

    def coverage(d):
        return (np.isfinite(d["p2"].to_numpy()) & np.isfinite(d["p4"].to_numpy())).astype(int)

    mixed = classifier()
    mixed.fit(matrix(train), coverage(train))
    joblib.dump(mixed, folder / "combined_observation_coverage.joblib")
    cohort = october.join(
        pl.read_parquet(LAB / "october_microstructure.parquet"), on="mint", how="inner"
    ).sort("t")
    fields = [
        "buyers",
        "buyer_change",
        "volume_change_sol",
        "creator_sales_sol",
        "price_range",
        "prior_positive_buyers",
        "buyers_with_history",
        "largest_trade_share",
        "max_same_slot_buys",
    ]
    # Short final shard. Economic outcomes have a 420s embargo each side of cutoff.
    split = float(cohort["t"].quantile(0.65))
    past = cohort.filter(pl.col("t") + 420 < split)
    future = cohort.filter(pl.col("t") >= split + 420)

    def micro(d):
        return np.column_stack([rich(d), d.select(fields).to_numpy()])

    model = classifier()
    model.fit(micro(past), outcomes(past, 4, 0.05)[0] > 0)
    joblib.dump(model, folder / "wallet_flow_challenger.joblib")
    save(
        folder / "cohorts.json",
        {
            "activity": activity,
            "activity_features": [
                "minute_trade_count",
                "buy_share",
                "distinct_wallets",
                "prior_creator_launches",
            ],
            "combined_coverage": {
                "train": len(train),
                "local_train": len(train) - len(june) - len(october),
                "test": len(test),
                "observed_pairs": int(coverage(test).sum()),
                "metrics": metrics(coverage(test), mixed.predict_proba(matrix(test))[:, 1]),
            },
            "wallet_flow": {
                "train": len(past),
                "test": len(future),
                "fields": fields,
                "mints_with_prior_positive_buyers": int(
                    (cohort["prior_positive_buyers"] > 0).sum()
                ),
                "metrics": metrics(
                    outcomes(future, 4, 0.05)[0] > 0, model.predict_proba(micro(future))[:, 1]
                ),
            },
            "seconds": time.monotonic() - start,
            "decision": "exploratory_only",
        },
    )


if __name__ == "__main__":
    study()
