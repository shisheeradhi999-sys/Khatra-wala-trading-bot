from __future__ import annotations

from typing import Any


def build_readiness_report(evidence: dict[str, Any]) -> dict[str, Any]:
    """Classify operational evidence without translating missing evidence into a pass."""
    definitions = [
        ("Data integrity", "database_integrity_ok", "Database integrity check result."),
        (
            "Price accuracy",
            "price_accuracy_validated",
            "Source prices can be cross-checked, but no independent accuracy calibration is recorded.",
        ),
        (
            "Timestamp accuracy",
            "upstream_timestamp_accuracy_validated",
            "Local UTC retrieval times are stored; upstream indexer timing may lag.",
        ),
        (
            "Cost-model accuracy",
            "execution_cost_model_validated",
            "Fees and impact are estimates; no executable sell simulation is available.",
        ),
        (
            "Entry lifecycle",
            "strict_entry_lifecycle_verified",
            "A persisted confirmed strict paper entry lifecycle is required.",
        ),
        (
            "Exit lifecycle",
            "strict_exit_lifecycle_verified",
            "A persisted confirmed strict paper exit lifecycle is required.",
        ),
        (
            "Sellability verification",
            "token_sellability_simulation_available",
            "Current free provider contract does not provide token-specific transaction simulation.",
        ),
        (
            "Risk detection",
            "risk_detection_validated",
            "Risk indicators are fail-closed, but detection accuracy is not independently validated.",
        ),
        (
            "Provider coverage",
            "provider_coverage_complete",
            "PumpPortal trade streams are disabled; public free-source coverage is partial.",
        ),
        (
            "Portfolio reconciliation",
            "portfolio_reconciliation_verified",
            "Independent virtual books require ledger and position reconciliation evidence.",
        ),
        (
            "Out-of-sample profitability",
            "out_of_sample_profitability_established",
            "No strategy has sufficient untouched out-of-sample evidence to establish profitability.",
        ),
        (
            "Strategy robustness",
            "strategy_robustness_established",
            "Strategy cohorts are exploratory until sample-size and walk-forward criteria pass.",
        ),
        (
            "Drawdown protection",
            "drawdown_guards_configured",
            "Configured paper limits are guardrails, not guaranteed protection during liquidity collapse.",
        ),
        (
            "Telegram reliability",
            "telegram_delivery_recently_confirmed",
            "Requires a recent Telegram API sendMessage confirmation.",
        ),
        (
            "Unattended operation",
            "continuous_runtime_recently_observed",
            "A fresh crawler event confirms current operation only; it does not guarantee future uptime.",
        ),
        (
            "Credential security",
            "credential_security_reviewed",
            "Secrets remain local and redacted; operational review evidence is required for PASS.",
        ),
        (
            "Recovery after interruption",
            "interruption_recovery_verified",
            "Restart tests do not establish every host-level crash and power-loss scenario.",
        ),
    ]
    items = []
    for name, key, limitation in definitions:
        value = evidence.get(key)
        state = "PASS" if value is True else "FAIL" if value is False else "INSUFFICIENT EVIDENCE"
        detail = evidence.get(f"{key}_detail") or limitation
        items.append({"name": name, "status": state, "evidence": detail})
    states = {item["status"] for item in items}
    overall = (
        "FAIL"
        if "FAIL" in states
        else "INSUFFICIENT EVIDENCE"
        if "INSUFFICIENT EVIDENCE" in states
        else "PASS"
    )
    return {
        "overall": overall,
        "live_trading_enabled": False,
        "software_readiness_is_not_profitability": True,
        "items": items,
    }
