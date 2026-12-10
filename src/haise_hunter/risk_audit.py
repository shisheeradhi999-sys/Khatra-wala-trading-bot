from __future__ import annotations

from typing import Any

_ADVERSE = (
    "confirmed kill-list match",
    "mint authority remains active",
    "freeze authority remains active",
    "exceeds configured concentration limit",
    "largest wallet owner exceeds",
    "rugcheck reports danger",
    "rapid liquidity drop",
    "abnormal sell pressure",
    "large developer transfer",
    "high-confidence suspicious wallet cluster",
)
_OBSERVED_CONDITION = (
    "indexed pool liquidity is below",
    "liquidity is missing or below",
    "unique buyer count is below",
    "round-trip price impact exceeds",
)
_PROVIDER_FAILURE = (
    " lookup failed:",
    "report unavailable:",
    "verification failed:",
    "rpc verification failed:",
)
_CAPABILITY_GAPS = (
    "sellability is unverified",
    "developer launch outcomes",
    "fee-aware realized performance",
    "complete early-wallet funding graph",
    "liquidity withdrawal history",
    "liquidity-provider identity",
    "wallet-cluster and wash-trading",
    "wallet-cluster analysis is unverified",
    "transaction-anomaly analysis is unverified",
    "developer launch/rug history is unverified",
    "developer realized performance is unverified",
    "developer realized performance result is missing",
    "early wallet funding relationships are unverified",
    "liquidity-provider identity is unverified",
    "no verified migration/pool event",
    "did not return an indexed solana liquidity pool",
    "jupiter did not return a round-trip",
    "full holder distribution could not be enumerated",
    "full holder scan reached its configured account cap",
)
_CONFIRMED_MALICIOUS = ("confirmed kill-list match", "confirmed malicious")


def classify_blocker(finding: str) -> dict[str, Any]:
    """Separate observed adverse facts from failed checks and unavailable capabilities."""
    normalized = finding.casefold()
    if any(marker in normalized for marker in _ADVERSE):
        category = "observed_adverse"
    elif any(marker in normalized for marker in _OBSERVED_CONDITION):
        category = "observed_entry_condition"
    elif any(marker in normalized for marker in _PROVIDER_FAILURE):
        category = "provider_failure"
    elif any(marker in normalized for marker in _CAPABILITY_GAPS):
        category = "capability_gap"
    else:
        category = "missing_or_unverified_evidence"
    return {
        "finding": finding,
        "category": category,
        "blocks_strict_entry": True,
        "is_confirmed_malicious_finding": category == "observed_adverse"
        and any(marker in normalized for marker in _CONFIRMED_MALICIOUS),
        "interpretation": _interpretation(category),
    }


def audit_risk_evidence(evidence: dict[str, Any] | None) -> dict[str, Any]:
    """Create a no-score blocker audit; this never changes strict-entry permissions."""
    raw = evidence if isinstance(evidence, dict) else {}
    blockers = raw.get("blockers") if isinstance(raw.get("blockers"), list) else []
    findings = [classify_blocker(str(item)) for item in blockers]
    return {
        "verified": raw.get("verified") is True,
        "strict_entry_allowed": raw.get("verified") is True and not blockers,
        "observed_adverse_findings": [
            item for item in findings if item["category"] == "observed_adverse"
        ],
        "observed_entry_conditions": [
            item for item in findings if item["category"] == "observed_entry_condition"
        ],
        "provider_failures": [item for item in findings if item["category"] == "provider_failure"],
        "capability_gaps": [item for item in findings if item["category"] == "capability_gap"],
        "unverified_evidence": [
            item for item in findings if item["category"] == "missing_or_unverified_evidence"
        ],
        "all_blockers": findings,
        "classification_note": (
            "Categories describe evidence type only. All listed blockers still block strict entry; "
            "a capability gap is not a finding that the token is safe."
        ),
    }


def capability_matrix(*, helius_configured: bool, rpc_configured: bool) -> list[dict[str, Any]]:
    """Describe what currently configured free/read-only APIs can and cannot establish."""
    return [
        _capability(
            "mint_freeze_authorities_and_token_program",
            "supported_by_rpc",
            "Helius read-only getAccountInfo; unavailable responses remain blockers.",
            required=True,
        ),
        _capability(
            "token_2022_extension_inventory",
            "supported_with_rpc_layout_limits",
            "Parsed mint extensions are inspected. Unknown or unsupported transfer extensions block entry.",
            required=True,
        ),
        _capability(
            "supply_and_holder_concentration",
            "supported_when_full_scan_available",
            "getTokenSupply and mint-filtered getProgramAccounts with owner decoding; PublicNode method denials do not become safe results.",
            required=True,
        ),
        _capability(
            "creator_balance_and_current_token_holding",
            "supported_by_rpc",
            "getBalance and getTokenAccountsByOwner for the creator when RPC methods respond.",
            required=True,
        ),
        _capability(
            "indexed_current_wallet_holdings",
            "supported_on_demand",
            "Helius DAS getAssetsByOwner returns indexed present holdings, not complete transfer history or realized P/L.",
            required=helius_configured,
        ),
        _capability(
            "current_indexed_pool_liquidity_and_price",
            "supported_as_indexer_estimate",
            "DexScreener provides current indexed pool snapshots; missing pairs and stale responses block entry.",
            required=True,
        ),
        _capability(
            "route_quote",
            "quote_only",
            "Jupiter can return a read-only quote; a quote alone does not establish sellability or executable price impact.",
            required=True,
        ),
        _capability(
            "token_specific_transaction_sellability_simulation",
            "not_available_in_current_research_contract",
            "No token-specific transaction simulation/exit proof is currently performed; remains a mandatory strict-entry blocker.",
            required=True,
        ),
        _capability(
            "complete_creator_launch_outcomes_and_realized_performance",
            "not_verified_by_available_history",
            "Bounded RPC signatures and indexed holdings cannot prove complete historical launches or fee-reconciled realized P/L.",
            required=True,
        ),
        _capability(
            "early_wallet_funding_graph",
            "bounded_recent_sample_only",
            "Recent direct transfers can be observed; indirect relationships, complete history and common-funder intent are not established.",
            required=True,
        ),
        _capability(
            "liquidity_provider_identity_and_withdrawal_history",
            "not_verified_by_current_free_market_sources",
            "Pool snapshots show current liquidity only; LP ownership and full withdrawal history are not established.",
            required=True,
        ),
        _capability(
            "wallet_clusters_and_wash_trading",
            "partial_indicators_only",
            "Co-trading/funding clues are not proof of coordinated control; no complete independent cluster or wash-trade determination exists.",
            required=True,
        ),
        _capability(
            "rpc_provider_availability",
            "configured" if rpc_configured else "not_configured",
            "Provider health is method-agnostic; each mandatory RPC method must individually succeed.",
            required=True,
        ),
    ]


def _capability(
    capability_id: str, status: str, explanation: str, *, required: bool
) -> dict[str, Any]:
    return {
        "id": capability_id,
        "status": status,
        "required_for_strict_entry": required,
        "explanation": explanation,
    }


def _interpretation(category: str) -> str:
    return {
        "observed_adverse": "Observed adverse evidence; review the attached source and facts.",
        "observed_entry_condition": "Observed market/eligibility condition fails a configured threshold; this alone does not imply malicious intent.",
        "provider_failure": "A data request failed; the token property is unknown, not safe.",
        "capability_gap": "Current sources cannot verify a mandatory property; this is not an adverse fact about the token.",
        "missing_or_unverified_evidence": "Evidence is absent or unverified; strict entry remains blocked.",
    }[category]
