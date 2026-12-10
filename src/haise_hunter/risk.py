from __future__ import annotations

import asyncio
import base64
import math
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from base58 import b58encode
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from haise_hunter.config import Settings
from haise_hunter.models import DeveloperEvidence, KillEntity, Token
from haise_hunter.providers import (
    DexScreenerClient,
    JupiterQuoteClient,
    RugCheckClient,
    TokenRiskProviderClient,
)
from haise_hunter.risk_audit import audit_risk_evidence, classify_blocker
from haise_hunter.rpc import RpcError, SolanaRpcPool
from haise_hunter.rug_detection import RugDetectionEngine

CLASSIC_TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
TOKEN_2022_METADATA_EXTENSIONS = frozenset({"metadataPointer", "tokenMetadata"})


class RiskEngine:
    def __init__(self, settings: Settings, rpc: SolanaRpcPool | None = None) -> None:
        self.settings = settings
        self.rpc = rpc or SolanaRpcPool(settings)
        self.dexscreener = DexScreenerClient()
        self.jupiter = JupiterQuoteClient(settings)
        self.rugcheck = RugCheckClient(settings)
        self.risk_provider = TokenRiskProviderClient(settings)
        self.rug_detection = RugDetectionEngine(settings)
        self._holder_scan_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    async def inspect(
        self,
        session: AsyncSession,
        token: Token,
        market_metrics: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        result = await self._inspect_evidence(session, token, market_metrics)
        return self._classify_result(result)

    async def _inspect_evidence(
        self,
        session: AsyncSession,
        token: Token,
        market_metrics: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "mint": token.mint,
            "checks": {},
            "blockers": [],
            "warnings": [],
            "verified": False,
            "provenance": {
                "rpc": {
                    "source": "Configured read-only Solana JSON-RPC provider pool",
                    "observations": [],
                }
            },
        }
        await self._check_kill_list(session, token, result)
        await self._developer_history(session, token, result)
        await self._external_market_checks(token, result)
        await self._persist_provider_evidence(session, token, result)
        await self._check_external_entities(session, result)
        behavior = self.rug_detection.evaluate(market_metrics)
        result["checks"]["rug_detection"] = behavior
        result["blockers"].extend(behavior["blockers"])
        result["warnings"].extend(behavior["warnings"])
        if not self.rpc.configured:
            result["blockers"].append(
                "Solana RPC is not configured; mint and holders are unverified"
            )
            result["checks"]["rpc"] = "unknown"
            return result

        try:
            account = await self._rpc_observed(
                result,
                "getAccountInfo",
                [token.mint, {"encoding": "jsonParsed", "commitment": "confirmed"}],
            )
            value = (account or {}).get("value")
            if value is not None and not isinstance(value, dict):
                result["blockers"].append("RPC mint-account response has an invalid shape")
                result["checks"]["mint_account"] = "error"
                return result
            if not value:
                result["blockers"].append("Mint account not found by configured RPC")
                result["checks"]["mint_account"] = "missing"
                return result
            program = value.get("owner")
            parsed = ((value.get("data") or {}).get("parsed") or {}).get("info") or {}
            mint_authority = parsed.get("mintAuthority")
            freeze_authority = parsed.get("freezeAuthority")
            result["checks"]["token_program"] = program
            result["checks"]["mint_authority"] = mint_authority
            result["checks"]["freeze_authority"] = freeze_authority
            result["checks"]["mint_authority_revoked"] = mint_authority is None
            result["checks"]["freeze_authority_revoked"] = freeze_authority is None
            if program not in {CLASSIC_TOKEN_PROGRAM, TOKEN_2022_PROGRAM}:
                result["blockers"].append(
                    "Unsupported token program; token behavior and holder layout are unverified"
                )
            if program == TOKEN_2022_PROGRAM:
                extension_check, extension_blockers = _assess_token_2022_extensions(
                    parsed.get("extensions"), value.get("space")
                )
                result["checks"]["token_2022_extensions"] = extension_check
                result["blockers"].extend(extension_blockers)
            if mint_authority is not None:
                result["blockers"].append("Mint authority remains active")
            if freeze_authority is not None:
                result["blockers"].append("Freeze authority remains active")
            result["checks"]["mint_account"] = "verified"

            largest, supply = await asyncio.gather(
                self._rpc_observed(
                    result,
                    "getTokenLargestAccounts",
                    [token.mint, {"commitment": "confirmed"}],
                ),
                self._rpc_observed(
                    result, "getTokenSupply", [token.mint, {"commitment": "confirmed"}]
                ),
                return_exceptions=True,
            )
            if isinstance(largest, asyncio.CancelledError) or isinstance(
                supply, asyncio.CancelledError
            ):
                raise asyncio.CancelledError
            if isinstance(largest, Exception):
                result["checks"]["largest_accounts"] = "error"
                largest = None
            if isinstance(supply, Exception):
                result["checks"]["supply"] = "error"
                result["blockers"].append("Token supply is unavailable from RPC")
                supply = None
            supply_value = (supply or {}).get("value") or {}
            total_raw = int(supply_value.get("amount") or 0)
            largest_rows = (largest or {}).get("value") or []
            if not isinstance(largest_rows, list) or any(
                not isinstance(row, dict) for row in largest_rows
            ):
                largest_rows = []
                result["blockers"].append("RPC largest-account response has an invalid shape")
            top_amount = max((int(row.get("amount") or 0) for row in largest_rows), default=0)
            top_fraction = top_amount / total_raw if total_raw and largest_rows else None
            result["checks"]["top_holder_fraction"] = top_fraction
            result["checks"]["holders_sampled"] = len(largest_rows)
            result["checks"]["supply_verified"] = total_raw > 0
            if not total_raw:
                result["blockers"].append("Token supply is unavailable or invalid")
            elif largest_rows:
                result["checks"]["top_token_account_fraction"] = top_fraction
                owner_task = self._rpc_observed(
                    result,
                    "getMultipleAccounts",
                    [
                        [row["address"] for row in largest_rows if row.get("address")],
                        {"encoding": "jsonParsed", "commitment": "confirmed"},
                    ],
                )
                owner_data = await asyncio.gather(owner_task, return_exceptions=True)
                owner_data = owner_data[0]
                owner_fraction = _top_owner_fraction(largest_rows, owner_data, total_raw)
                result["checks"]["holders_sampled"] = len(largest_rows)
                result["checks"]["holder_owners_resolved"] = owner_fraction is not None
                result["checks"]["top_holder_fraction"] = owner_fraction
                if owner_fraction is None:
                    result["blockers"].append(
                        "RPC could not attribute sampled largest token accounts to wallet owners"
                    )
                elif owner_fraction > self.settings.max_top_holder_fraction:
                    result["blockers"].append(
                        "Largest sampled wallet owner exceeds configured concentration limit"
                    )
                result["warnings"].append(
                    "Holder concentration aggregates owners across the 20 largest accounts only; smaller accounts are not enumerated"
                )

            # `getTokenLargestAccounts` alone cannot prove the largest wallet-owner fraction:
            # one owner may control multiple accounts outside that top-20 sample. Use the
            # documented, mint-filtered standard RPC account query when available.
            try:
                holder_snapshot = await self._full_holder_distribution(
                    token.mint, total_raw, result, token_program=program
                )
            except (RpcError, ValueError, TypeError, KeyError) as exc:
                holder_snapshot = None
                result["checks"]["full_holder_distribution"] = {
                    "status": "unavailable",
                    "error_type": type(exc).__name__,
                    "source": "Solana JSON-RPC getProgramAccounts",
                }
                result["blockers"].append(
                    "Full holder distribution could not be enumerated by RPC; holder concentration remains unknown"
                )
            if holder_snapshot is not None:
                result["checks"]["full_holder_distribution"] = holder_snapshot
                if holder_snapshot["complete"]:
                    result["blockers"] = [
                        blocker
                        for blocker in result["blockers"]
                        if blocker
                        not in {
                            "Top-holder account data is unavailable from RPC",
                            "Supply or top-holder distribution is unavailable",
                        }
                    ]
                    result["checks"]["top_holder_fraction"] = holder_snapshot["top_wallet_fraction"]
                    result["checks"]["holder_owners_resolved"] = True
                    result["checks"]["holders_sampled"] = holder_snapshot["account_count"]
                    result["warnings"] = [
                        warning
                        for warning in result["warnings"]
                        if "20 largest accounts only" not in warning
                    ]
                    if (
                        holder_snapshot["top_wallet_fraction"]
                        > self.settings.max_top_holder_fraction
                    ):
                        result["blockers"].append(
                            "Largest wallet owner exceeds configured concentration limit"
                        )
                else:
                    result["blockers"].append(
                        "Full holder scan reached its configured account cap; concentration remains unverified"
                    )

            # Creator checks are independent of the largest-account endpoint. A rate-limited
            # holder sample must not suppress checks the provider can still verify.
            if token.creator:
                balance_task = self._rpc_observed(
                    result, "getBalance", [token.creator, {"commitment": "confirmed"}]
                )
                holdings_task = self._rpc_observed(
                    result,
                    "getTokenAccountsByOwner",
                    [
                        token.creator,
                        {"mint": token.mint},
                        {"encoding": "jsonParsed", "commitment": "confirmed"},
                    ],
                )
                balance_data, holdings_data = await asyncio.gather(
                    balance_task, holdings_task, return_exceptions=True
                )
                if isinstance(balance_data, asyncio.CancelledError) or isinstance(
                    holdings_data, asyncio.CancelledError
                ):
                    raise asyncio.CancelledError
                if isinstance(balance_data, Exception):
                    result["checks"]["developer_wallet_balance"] = "error"
                    result["blockers"].append("Creator wallet SOL balance could not be verified")
                elif balance_data is not None:
                    balance_raw = _optional_number((balance_data or {}).get("value"))
                    if balance_raw is None:
                        result["blockers"].append("Creator wallet SOL balance is invalid")
                    else:
                        result["checks"]["developer_wallet_balance_sol"] = (
                            balance_raw / 1_000_000_000
                        )
                        result["checks"]["developer_balance_verified"] = True

                if isinstance(holdings_data, Exception):
                    result["checks"]["developer_holdings"] = "error"
                    result["blockers"].append("Creator token holdings could not be verified")
                elif holdings_data is not None:
                    if total_raw <= 0:
                        result["checks"]["developer_holdings"] = "observed_supply_unavailable"
                        result["blockers"].append(
                            "Creator token holding concentration cannot be derived without verified supply"
                        )
                    else:
                        creator_raw = 0
                        for holding in (holdings_data or {}).get("value") or []:
                            info = (
                                ((holding.get("account") or {}).get("data") or {}).get("parsed")
                                or {}
                            ).get("info") or {}
                            creator_raw += int(((info.get("tokenAmount") or {}).get("amount")) or 0)
                        creator_fraction = creator_raw / total_raw
                        result["checks"]["developer_holding_fraction"] = creator_fraction
                        result["checks"]["developer_holdings_verified"] = True
                        if creator_fraction > self.settings.max_developer_holding_fraction:
                            result["blockers"].append(
                                "Creator token holdings exceed configured concentration limit"
                            )
                funding = await self._trace_recent_creator_funding(token.creator, result)
                result["checks"]["developer_recent_funding"] = funding
                if funding.get("status") == "observed":
                    result["provenance"]["developer_funding"] = {
                        "source": funding["source"],
                        "observed_at": funding["observed_at"],
                        "window_signatures": funding["window_signatures"],
                        "interpretation": funding["interpretation"],
                    }
            else:
                result["blockers"].append("Creator wallet address is unavailable")

            self._market_gates(token, result)
            result["verified"] = not result["blockers"]
            return result
        except (httpx.HTTPError, RpcError, ValueError, KeyError, TypeError, AttributeError) as exc:
            result["checks"]["rpc"] = "error"
            if isinstance(exc, RpcError) and exc.status_code is not None:
                result["checks"]["rpc_http_status"] = exc.status_code
                reason = f"RPC verification failed: HTTP {exc.status_code}"
            elif isinstance(exc, httpx.HTTPStatusError):
                result["checks"]["rpc_http_status"] = exc.response.status_code
                reason = f"RPC verification failed: HTTP {exc.response.status_code}"
            else:
                reason = f"RPC verification failed: {type(exc).__name__}"
            result["blockers"].append(reason)
            return result

    async def _full_holder_distribution(
        self,
        mint: str,
        total_supply_raw: int,
        result: dict[str, Any],
        *,
        token_program: str = CLASSIC_TOKEN_PROGRAM,
    ) -> dict[str, Any]:
        now = time.monotonic()
        cached = self._holder_scan_cache.get(mint)
        if cached and cached[0] > now:
            return cached[1]
        if token_program not in {CLASSIC_TOKEN_PROGRAM, TOKEN_2022_PROGRAM}:
            raise ValueError("holder scan does not support this token program")
        filters = [{"memcmp": {"offset": 0, "bytes": mint}}]
        if token_program == CLASSIC_TOKEN_PROGRAM:
            filters.insert(0, {"dataSize": 165})
        rows = await self._rpc_observed(
            result,
            "getProgramAccounts",
            [
                token_program,
                {
                    "commitment": "confirmed",
                    "encoding": "base64",
                    "withContext": True,
                    "filters": filters,
                    "dataSlice": {"offset": 32, "length": 40},
                },
            ],
        )
        observations = result.get("provenance", {}).get("rpc", {}).get("observations", [])
        metadata = observations[-1] if observations else {}
        context_slot = None
        if isinstance(rows, dict):
            context = rows.get("context") if isinstance(rows.get("context"), dict) else {}
            context_slot = context.get("slot")
            rows = rows.get("value")
        if not isinstance(rows, list):
            raise ValueError("getProgramAccounts holder snapshot has an invalid shape")
        cap = self.settings.max_holder_scan_accounts
        complete = len(rows) < cap
        amounts_by_owner: dict[str, int] = {}
        account_count = min(len(rows), cap)
        for row in rows[:cap]:
            if not isinstance(row, dict):
                raise ValueError("getProgramAccounts holder account has an invalid shape")
            account = row.get("account") if isinstance(row.get("account"), dict) else {}
            data = account.get("data")
            if not isinstance(data, list) or len(data) < 1 or data[1:2] not in (["base64"], []):
                raise ValueError("getProgramAccounts holder data is not base64")
            try:
                account_bytes = base64.b64decode(data[0], validate=True)
            except (ValueError, TypeError):
                raise ValueError("getProgramAccounts holder data is invalid base64") from None
            if len(account_bytes) != 40:
                raise ValueError("getProgramAccounts holder data slice must be 40 bytes")
            owner = b58encode(account_bytes[:32]).decode("ascii")
            amount = int.from_bytes(account_bytes[32:40], byteorder="little", signed=False)
            amounts_by_owner[owner] = amounts_by_owner.get(owner, 0) + amount
        if total_supply_raw <= 0:
            raise ValueError("verified token supply is not positive")
        total_observed_raw = sum(amounts_by_owner.values())
        if total_observed_raw <= 0:
            raise ValueError("holder account enumeration returned no positive balances")
        if total_observed_raw > total_supply_raw:
            raise ValueError("enumerated holder balances exceed token supply")
        if total_observed_raw != total_supply_raw:
            raise ValueError("enumerated holder balances do not reconcile to token supply")
        ranked = sorted(amounts_by_owner.items(), key=lambda pair: pair[1], reverse=True)
        top_owner_fraction = ranked[0][1] / total_supply_raw if ranked else 0.0
        snapshot = {
            "status": "complete" if complete else "capped",
            "complete": complete,
            "source": "Solana JSON-RPC getProgramAccounts (mint-filtered token program)",
            "observed_at": metadata.get("observed_at"),
            "provider": metadata.get("provider"),
            "context_slot": context_slot,
            "account_count": account_count,
            "reported_account_count": len(rows),
            "owner_count": len(amounts_by_owner),
            "top_wallet_fraction": top_owner_fraction,
            "top_wallets": [
                {
                    "owner": owner,
                    "raw_balance": str(amount),
                    "fraction_of_supply": amount / total_supply_raw,
                }
                for owner, amount in ranked[:20]
            ],
            "supply_fraction_accounted": total_observed_raw / total_supply_raw,
            "interpretation": (
                "Mint-filtered Token-2022 token-account snapshot; raw owner aggregation."
                if token_program == TOKEN_2022_PROGRAM
                else "Mint-filtered classic SPL token-account snapshot; raw owner aggregation."
            )
            + " Pool and escrow wallets are included unless separately identified.",
        }
        self._holder_scan_cache[mint] = (now + 30.0, snapshot)
        if len(self._holder_scan_cache) > 1000:
            self._holder_scan_cache = {
                key: value for key, value in self._holder_scan_cache.items() if value[0] > now
            }
        return snapshot

    async def _trace_recent_creator_funding(
        self, creator: str, result: dict[str, Any], *, signature_limit: int = 20
    ) -> dict[str, Any]:
        source = "Solana JSON-RPC getSignaturesForAddress/getTransaction"
        observed_at = datetime.now(UTC).isoformat()
        try:
            signatures = await self._rpc_observed(
                result,
                "getSignaturesForAddress",
                [creator, {"limit": signature_limit, "commitment": "confirmed"}],
            )
            if not isinstance(signatures, list):
                raise ValueError("developer signature history has an invalid shape")
            candidates = [
                item
                for item in signatures[:signature_limit]
                if isinstance(item, dict)
                and isinstance(item.get("signature"), str)
                and item.get("signature")
                and not item.get("err")
            ][:5]
            transaction_results = await asyncio.gather(
                *(
                    self._rpc_observed(
                        result,
                        "getTransaction",
                        [
                            item["signature"],
                            {
                                "encoding": "jsonParsed",
                                "commitment": "confirmed",
                                "maxSupportedTransactionVersion": 1,
                            },
                        ],
                    )
                    for item in candidates
                ),
                return_exceptions=True,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return {
                "status": "unavailable",
                "source": source,
                "observed_at": observed_at,
                "error_type": type(exc).__name__,
                "interpretation": "Recent developer funding could not be checked; no conclusion about intent is inferred.",
            }
        funders: dict[str, dict[str, Any]] = {}
        transactions_checked = 0
        transactions_unavailable = 0
        for signature_row, transaction in zip(candidates, transaction_results, strict=True):
            if isinstance(transaction, asyncio.CancelledError):
                raise transaction
            if isinstance(transaction, BaseException) or not isinstance(transaction, dict):
                transactions_unavailable += 1
                continue
            meta = transaction.get("meta") if isinstance(transaction.get("meta"), dict) else {}
            tx = (
                transaction.get("transaction")
                if isinstance(transaction.get("transaction"), dict)
                else {}
            )
            message = tx.get("message") if isinstance(tx.get("message"), dict) else {}
            keys = (
                message.get("accountKeys") if isinstance(message.get("accountKeys"), list) else []
            )
            keys = [key.get("pubkey") if isinstance(key, dict) else key for key in keys]
            if creator not in keys or not isinstance(message.get("instructions"), list):
                transactions_unavailable += 1
                continue
            transactions_checked += 1
            instructions = list(message["instructions"])
            for group in meta.get("innerInstructions", []):
                if isinstance(group, dict) and isinstance(group.get("instructions"), list):
                    instructions.extend(group["instructions"])
            for instruction in instructions:
                if not isinstance(instruction, dict) or instruction.get("program") != "system":
                    continue
                parsed = instruction.get("parsed")
                if not isinstance(parsed, dict) or parsed.get("type") != "transfer":
                    continue
                info = parsed.get("info")
                if not isinstance(info, dict) or info.get("destination") != creator:
                    continue
                source_wallet = info.get("source")
                lamports = info.get("lamports")
                if (
                    not isinstance(source_wallet, str)
                    or source_wallet == creator
                    or isinstance(lamports, bool)
                    or not isinstance(lamports, int)
                    or lamports <= 0
                ):
                    continue
                current = funders.setdefault(
                    source_wallet,
                    {"wallet": source_wallet, "observed_transfers": 0, "lamports_observed": 0},
                )
                current["observed_transfers"] += 1
                current["lamports_observed"] += lamports
                current.setdefault("signatures", []).append(signature_row["signature"])
        funding_status = "partial" if transactions_unavailable else "observed"
        return {
            "status": funding_status,
            "source": source,
            "observed_at": observed_at,
            "window_signatures": len(signatures),
            "transactions_checked": transactions_checked,
            "transactions_unavailable": transactions_unavailable,
            "funders": list(funders.values())[:10],
            "history_complete": False,
            "interpretation": "Recent parsed System Program transfers into the wallet from a bounded transaction sample only. A transfer is a relationship clue, not evidence of malicious intent or coordinated control; unrelated net balance changes are not attributed as funding.",
        }

    @staticmethod
    def _classify_result(result: dict[str, Any]) -> dict[str, Any]:
        """Attach explainable severity; UNKNOWN remains blocking and is not called safe."""
        blockers = result.get("blockers") if isinstance(result.get("blockers"), list) else []
        warnings = result.get("warnings") if isinstance(result.get("warnings"), list) else []
        critical_markers = (
            "Confirmed kill-list match",
            "Mint authority remains active",
            "Freeze authority remains active",
        )
        high_markers = (
            "Large developer transfer",
            "suspicious wallet cluster",
            "Liquidity withdrawal check",
            "holdings exceed configured concentration limit",
            "abnormal sell pressure",
            "rapid liquidity drop",
        )
        known_adverse = any(
            marker.lower() in blocker.lower()
            for blocker in blockers
            for marker in critical_markers + high_markers
        )
        if any(marker in blocker for blocker in blockers for marker in critical_markers):
            classification = "CRITICAL"
        elif known_adverse:
            classification = "HIGH"
        elif blockers:
            classification = "UNKNOWN"
        elif warnings:
            classification = "MODERATE"
        else:
            classification = "LOW"
        score_by_class = {"LOW": 10, "MODERATE": 35, "HIGH": 70, "CRITICAL": 95, "UNKNOWN": 100}
        result["risk_classification"] = classification
        result["risk_score"] = score_by_class[classification]
        result["risk_score_kind"] = "deterministic severity band; not a probability"
        result["findings"] = [
            RiskEngine._finding(result, str(item), "block") for item in blockers
        ] + [RiskEngine._finding(result, str(item), "warning") for item in warnings]
        for finding in result["findings"]:
            finding.update(classify_blocker(finding["finding"]))
        result["blocker_audit"] = audit_risk_evidence(result)
        result["classification_basis"] = (
            "CRITICAL/HIGH require explicit adverse findings; unresolved mandatory evidence is UNKNOWN; "
            "LOW is emitted only when no blocker or warning remains."
        )
        return result

    @staticmethod
    def _finding(result: dict[str, Any], text: str, impact: str) -> dict[str, Any]:
        lower = text.lower()
        critical_markers = (
            "confirmed kill-list match",
            "mint authority remains active",
            "freeze authority remains active",
        )
        high_markers = (
            "large developer transfer",
            "suspicious wallet cluster",
            "liquidity withdrawal check",
            "holdings exceed configured concentration limit",
            "abnormal sell pressure",
            "rapid liquidity drop",
        )
        checks = result.get("checks") if isinstance(result.get("checks"), dict) else {}
        if "kill-list" in lower:
            source = "persistent_kill_list"
            evidence = checks.get("kill_list", [])
        elif any(
            term in lower
            for term in (
                "rpc",
                "mint authority",
                "freeze authority",
                "holder",
                "supply",
                "creator wallet",
            )
        ):
            source = "configured_solana_rpc"
            evidence = {
                key: checks[key]
                for key in (
                    "mint_authority",
                    "freeze_authority",
                    "token_program",
                    "top_holder_fraction",
                    "holders_sampled",
                    "supply_verified",
                    "developer_wallet_balance_sol",
                    "developer_holding_fraction",
                )
                if key in checks
            }
        elif any(term in lower for term in ("liquidity", "sellability", "provider", "market")):
            source = "market_or_configured_risk_provider"
            evidence = {
                key: checks[key]
                for key in ("dexscreener", "jupiter_quotes", "sellability", "market_evidence")
                if key in checks
            }
        elif "rug" in lower or "sell pressure" in lower or "wallet" in lower:
            source = "observed_market_behavior"
            evidence = checks.get("rug_detection", {})
        else:
            source = "risk_engine"
            evidence = {}
        provenance = result.get("provenance") if isinstance(result.get("provenance"), dict) else {}
        if source == "configured_solana_rpc":
            observations = (provenance.get("rpc") or {}).get("observations") or []
            source_observation = next(
                (item for item in reversed(observations) if item.get("status") == "available"),
                None,
            )
        elif source == "market_or_configured_risk_provider":
            source_observation = (
                provenance.get("external_risk_provider")
                or provenance.get("dexscreener")
                or provenance.get("jupiter")
            )
        elif source == "persistent_kill_list" and evidence:
            source_observation = {
                "observed_at": evidence[0].get("detected_at"),
                "source": evidence[0].get("source"),
            }
        elif source == "observed_market_behavior":
            source_observation = checks.get("rug_detection")
        else:
            source_observation = None
        observed_at = (
            source_observation.get("observed_at") if isinstance(source_observation, dict) else None
        ) or datetime.now(UTC).isoformat()
        confidence = None
        confidence_basis = (
            "Not statistically calibrated; raw evidence and source are retained when available."
        )
        if source == "persistent_kill_list" and evidence:
            confidence = evidence[0].get("confidence") if isinstance(evidence, list) else None
            confidence_basis = "Confidence copied from the reviewed kill-list record."
        return {
            "finding": text,
            "source": source,
            "observed_at": observed_at,
            "source_observation": source_observation,
            "confidence": confidence,
            "confidence_basis": confidence_basis,
            "severity": (
                "moderate"
                if impact == "warning"
                else "critical"
                if any(marker in lower for marker in critical_markers)
                else "high"
                if any(marker in lower for marker in high_markers) and evidence
                else "unknown"
            ),
            "evidence": evidence,
            "explanation": text,
            "entry_impact": impact,
        }

    async def _check_kill_list(
        self, session: AsyncSession, token: Token, result: dict[str, Any]
    ) -> None:
        values = [("mint", token.mint)]
        if token.creator:
            values.append(("wallet", token.creator))
        now = datetime.now(UTC)
        for entity_type, entity_value in values:
            query = select(KillEntity).where(
                KillEntity.entity_type == entity_type,
                KillEntity.entity_value == entity_value,
                KillEntity.review_status == "confirmed",
                KillEntity.manual_override.is_(False),
            )
            row = (await session.execute(query)).scalars().first()
            expiry = row.expires_at if row else None
            if expiry and expiry.tzinfo is None:
                expiry = expiry.replace(tzinfo=UTC)
            if row and (expiry is None or expiry > now):
                result["blockers"].append(f"Confirmed kill-list match: {entity_type}")
                result["checks"].setdefault("kill_list", []).append(
                    {
                        "id": row.id,
                        "reason": row.reason,
                        "confidence": row.confidence,
                        "source": row.source,
                        "evidence": row.evidence,
                        "detected_at": row.detected_at.isoformat(),
                    }
                )

    @staticmethod
    async def _developer_history(
        session: AsyncSession, token: Token, result: dict[str, Any]
    ) -> None:
        # This is populated after token upsert by the pipeline. No evidence means
        # unknown/neutral, never a malicious label based on launch count alone.
        if token.creator:
            query = select(DeveloperEvidence).where(DeveloperEvidence.creator == token.creator)
            evidence = list((await session.execute(query)).scalars().all())
            result["developer"] = {
                "address": token.creator,
                "evidence_items": len(evidence),
                **ReputationScorer.summarize(evidence),
            }
            if any(
                item.category == "confirmed_adverse"
                and item.confidence >= 0.8
                and item.supporting_evidence
                for item in evidence
            ):
                result["blockers"].append("Creator has confirmed, evidence-backed adverse history")

    async def _external_market_checks(self, token: Token, result: dict[str, Any]) -> None:
        market_task = self.dexscreener.token_market(token.mint)
        quote_task = self.jupiter.round_trip(token.mint)
        rugcheck_task = (
            self.rugcheck.inspect(token.mint)
            if self.settings.rugcheck_enabled
            else asyncio.sleep(0, result="disabled")
        )
        market, quotes, rugcheck = await asyncio.gather(
            market_task, quote_task, rugcheck_task, return_exceptions=True
        )
        if isinstance(market, asyncio.CancelledError) or isinstance(quotes, asyncio.CancelledError):
            raise asyncio.CancelledError
        if isinstance(rugcheck, asyncio.CancelledError):
            raise asyncio.CancelledError
        if isinstance(rugcheck, Exception):
            result["checks"]["rugcheck"] = "error"
            result["blockers"].append(f"RugCheck report unavailable: {type(rugcheck).__name__}")
        elif rugcheck == "disabled":
            result["checks"]["rugcheck"] = "disabled"
        else:
            result["checks"]["rugcheck"] = rugcheck
            result["provenance"]["rugcheck"] = {
                "source": rugcheck.get("source"),
                "source_host": "api.rugcheck.xyz",
                "retrieved_at": datetime.now(UTC).isoformat(),
                "source_detected_at": rugcheck.get("detected_at"),
                "source_data_freshness": rugcheck.get("data_freshness"),
                "interpretation": "supplemental cached risk report; not a sellability simulation or proof of safety",
            }
            for finding in rugcheck.get("risk_flags", []):
                label = finding.get("name") or "unnamed risk"
                if finding.get("level") == "danger":
                    result["blockers"].append(f"RugCheck reports danger: {label}")
                elif finding.get("level") == "warn":
                    result["warnings"].append(f"RugCheck reports a warning: {label}")
            insider_count = rugcheck.get("insider_accounts_detected")
            if insider_count is not None and insider_count > 0:
                result["warnings"].append(
                    f"RugCheck reports {int(insider_count)} insider-network account(s); evidence requires review"
                )
            result["warnings"].append(
                "RugCheck data may be cached; report freshness is not verified"
            )
        if isinstance(market, Exception):
            result["checks"]["dexscreener"] = "error"
            result["blockers"].append(f"DexScreener market lookup failed: {type(market).__name__}")
        elif market is None:
            result["checks"]["dexscreener"] = "no_pool"
            result["blockers"].append("DexScreener did not return an indexed Solana liquidity pool")
        else:
            result["checks"]["dexscreener"] = market
            result["provenance"]["dexscreener"] = {
                "source": market.get("source"),
                "observed_at": market.get("observed_at"),
                "liquidity_kind": "indexer-reported USD liquidity converted to SOL estimate",
            }
            if market.get("pair_address"):
                token.pool_address = token.pool_address or market["pair_address"]
            liquidity_sol = _optional_number(market.get("liquidity_sol_estimate"))
            if liquidity_sol is None:
                result["blockers"].append("Indexed pool liquidity could not be converted to SOL")
            else:
                token.liquidity_sol = liquidity_sol
                token.liquidity_observed_at = _parse_observation_time(market.get("observed_at"))
                if liquidity_sol < self.settings.min_liquidity_sol:
                    result["blockers"].append("Indexed pool liquidity is below configured minimum")
        if isinstance(quotes, Exception):
            result["checks"]["jupiter_quotes"] = "error"
            result["blockers"].append(
                f"Jupiter read-only route quote failed: {type(quotes).__name__}"
            )
        else:
            result["checks"]["jupiter_quotes"] = quotes
            result["provenance"]["jupiter"] = {
                "source": quotes.get("source"),
                "observed_at": quotes.get("observed_at"),
                "probe_amount_sol": self.settings.risk_probe_amount_sol,
                "interpretation": "route quote only; not a sell transaction simulation",
            }
            if not quotes.get("sell_route_available"):
                result["blockers"].append(
                    "Jupiter did not return a round-trip buy/sell route for the probe size"
                )
            else:
                result["warnings"].append(
                    "Jupiter returned a sell quote; this is not a transaction simulation or proof of sellability"
                )
        if not self.settings.token_risk_provider_url:
            result["checks"]["sellability"] = "unknown"
            result["blockers"].append(
                "Sellability is unverified: no token-specific executable sell transaction simulation was performed"
            )
            result["blockers"].extend(
                [
                    "Developer launch outcomes and fee-aware realized performance are unavailable from the configured evidence sources",
                    "Complete early-wallet funding graph is unavailable; direct RPC funding observations cover only a bounded recent sample",
                    "Liquidity withdrawal history and liquidity-provider identity are not verified by the configured market sources",
                    "Wallet-cluster and wash-trading checks are incomplete from current RPC and cached-report evidence",
                ]
            )
            return
        try:
            evidence = await self.risk_provider.inspect(
                {
                    "mint": token.mint,
                    "creator": token.creator,
                    "pool": token.pool,
                    "pool_address": token.pool_address,
                    "bonding_curve_address": token.bonding_curve_address,
                    "probe_amount_sol": self.settings.risk_probe_amount_sol,
                    "max_slippage_bps": self.settings.max_slippage_bps,
                }
            )
            provider_host = httpx.URL(self.settings.token_risk_provider_url).host
            result["checks"]["external_market_source"] = provider_host
            result["checks"]["sellability"] = bool(evidence.get("sellable"))
            result["checks"]["market_evidence"] = evidence
            self._check_market_evidence_freshness(evidence, result)
            result["provenance"]["external_risk_provider"] = {
                "source_host": provider_host,
                "observed_at": evidence.get("checked_at"),
                "evidence_source": evidence.get("source"),
                "interpretation": "operator-configured third-party assertion; underlying analysis is not independently audited",
            }
            if evidence.get("sellable") is not True:
                result["blockers"].append("External sellability simulation did not pass")
            if evidence.get("migration_verified") is True:
                token.migrated = True
            else:
                result["blockers"].append(
                    "External provider did not verify the active migration/pool"
                )
            liquidity = _optional_number(evidence.get("liquidity_sol"))
            if liquidity is not None:
                token.liquidity_sol = liquidity
                token.liquidity_observed_at = _parse_observation_time(evidence.get("checked_at"))
            else:
                result["blockers"].append(
                    "External provider did not return verified pool liquidity"
                )
            if evidence.get("sellability_verified") is not True:
                result["blockers"].append(
                    "External provider did not mark its sellability result verified"
                )
            impact_bps = _optional_number(evidence.get("round_trip_price_impact_bps"))
            result["checks"]["round_trip_price_impact_bps"] = impact_bps
            if impact_bps is None:
                result["blockers"].append(
                    "External provider did not return round-trip price impact"
                )
            elif impact_bps > self.settings.max_slippage_bps:
                result["blockers"].append(
                    "Round-trip price impact exceeds configured slippage bound"
                )
            for field, threshold, label in (
                (
                    "developer_holding_fraction",
                    self.settings.max_developer_holding_fraction,
                    "developer",
                ),
                ("insider_holding_fraction", self.settings.max_insider_holding_fraction, "insider"),
            ):
                fraction = _optional_number(evidence.get(field))
                result["checks"][field] = fraction
                if fraction is None:
                    result["blockers"].append(f"External provider did not verify {label} holdings")
                elif fraction > threshold:
                    result["blockers"].append(
                        f"{label.title()} holdings exceed configured concentration limit"
                    )
            if evidence.get("liquidity_withdrawal_detected") is not False:
                result["blockers"].append(
                    "Liquidity withdrawal check is missing or detected suspicious activity"
                )
            if evidence.get("wallet_cluster_check_verified") is not True:
                result["blockers"].append("Wallet-cluster analysis is unverified")
            if evidence.get("transaction_anomaly_check_verified") is not True:
                result["blockers"].append("Transaction-anomaly analysis is unverified")
            result["checks"]["developer_transfers"] = {
                "verified": evidence.get("developer_transfer_check_verified") is True,
                "large_transfer_detected": evidence.get("large_developer_transfer_detected"),
                "evidence": evidence.get("developer_transfer_evidence")
                if isinstance(evidence.get("developer_transfer_evidence"), list)
                else [],
                "interpretation": "Provider finding blocks entry but does not establish malicious intent.",
            }
            if evidence.get("developer_transfer_check_verified") is not True:
                result["blockers"].append("Developer-transfer monitoring is unverified")
            elif evidence.get("large_developer_transfer_detected") is True:
                result["blockers"].append(
                    "Provider reported a large developer transfer; inspect its evidence before review"
                )
            if evidence.get("developer_history_verified") is not True:
                result["blockers"].append("Developer launch/rug history is unverified")
            if (
                evidence.get("developer_balance_verified") is not True
                or _optional_number(evidence.get("developer_wallet_balance_sol")) is None
            ):
                result["blockers"].append("Developer wallet balance is unverified")
            if evidence.get("wallet_funding_graph_verified") is not True:
                result["blockers"].append("Early wallet funding relationships are unverified")
            if evidence.get("developer_realized_performance_verified") is not True:
                result["blockers"].append("Developer realized performance is unverified")
            developer_pnl = _optional_signed_number(evidence.get("developer_realized_pnl_sol"))
            result["checks"]["developer_realized_pnl_sol"] = developer_pnl
            if developer_pnl is None:
                result["blockers"].append("Developer realized performance result is missing")
            if evidence.get("liquidity_provider_verified") is not True or not evidence.get(
                "liquidity_provider"
            ):
                result["blockers"].append("Liquidity-provider identity is unverified")
            suspicious_clusters = evidence.get("suspicious_clusters") or []
            if isinstance(suspicious_clusters, list):
                for cluster in suspicious_clusters:
                    if (
                        isinstance(cluster, dict)
                        and _optional_number(cluster.get("confidence")) is not None
                        and float(cluster["confidence"]) >= 0.8
                    ):
                        result["blockers"].append(
                            "High-confidence suspicious wallet cluster reported by market provider"
                        )
        except (httpx.HTTPError, ValueError, TypeError) as exc:
            result["checks"]["sellability"] = "error"
            result["blockers"].append(f"External sellability verifier failed: {type(exc).__name__}")

    async def _persist_provider_evidence(
        self, session: AsyncSession, token: Token, result: dict[str, Any]
    ) -> None:
        if not token.creator:
            return
        evidence = result["checks"].get("market_evidence") or {}
        items = evidence.get("developer_history") or []
        if not isinstance(items, list):
            result["blockers"].append("Developer history evidence is malformed")
            return
        for item in items:
            if not isinstance(item, dict):
                continue
            category = item.get("category")
            confidence = _optional_number(item.get("confidence"))
            support = item.get("evidence")
            source = item.get("source") or result["checks"].get("external_market_source")
            key = item.get("evidence_key")
            summary = item.get("summary")
            if category not in {
                "observed_pattern",
                "verified_positive",
                "confirmed_adverse",
                "performance",
            }:
                continue
            if (
                not isinstance(support, list)
                or not support
                or not isinstance(source, str)
                or not isinstance(key, str)
                or not isinstance(summary, str)
            ):
                continue
            if confidence is None or (category == "confirmed_adverse" and confidence < 0.8):
                continue
            existing = await session.scalar(
                select(DeveloperEvidence.id).where(
                    DeveloperEvidence.creator == token.creator,
                    DeveloperEvidence.evidence_key == key,
                )
            )
            if existing:
                continue
            session.add(
                DeveloperEvidence(
                    creator=token.creator,
                    evidence_key=key,
                    category=category,
                    summary=summary,
                    source=source,
                    confidence=confidence,
                    supporting_evidence=support,
                )
            )
            if category == "confirmed_adverse" and confidence >= 0.8:
                result["blockers"].append(
                    "Provider supplied high-confidence, evidence-backed adverse developer history"
                )
            if category == "confirmed_adverse" and confidence >= 0.9:
                await self._add_confirmed_entity(
                    session,
                    "wallet",
                    token.creator,
                    summary,
                    support,
                    confidence,
                    source,
                    result,
                )
        entities = evidence.get("suspicious_entities") or []
        if not isinstance(entities, list):
            result["blockers"].append("Suspicious entity findings are malformed")
            return
        for entity in entities:
            if not isinstance(entity, dict):
                continue
            entity_type = entity.get("entity_type")
            entity_value = entity.get("entity_value")
            confidence = _optional_number(entity.get("confidence"))
            support = entity.get("evidence")
            source = entity.get("source") or result["checks"].get("external_market_source")
            reason = entity.get("reason")
            if (
                entity_type not in {"mint", "wallet", "wallet_cluster", "liquidity_provider"}
                or not isinstance(entity_value, str)
                or not isinstance(reason, str)
                or not isinstance(source, str)
                or not isinstance(support, list)
                or not support
                or confidence is None
            ):
                continue
            if confidence >= 0.9:
                await self._add_confirmed_entity(
                    session, entity_type, entity_value, reason, support, confidence, source, result
                )

    async def _add_confirmed_entity(
        self,
        session: AsyncSession,
        entity_type: str,
        entity_value: str,
        reason: str,
        support: list[dict[str, Any]],
        confidence: float,
        source: str,
        result: dict[str, Any],
    ) -> None:
        existing = (
            (
                await session.execute(
                    select(KillEntity).where(
                        KillEntity.entity_type == entity_type,
                        KillEntity.entity_value == entity_value,
                        KillEntity.review_status == "confirmed",
                    )
                )
            )
            .scalars()
            .all()
        )
        now = datetime.now(UTC)
        for row in existing:
            expiry = row.expires_at
            if expiry and expiry.tzinfo is None:
                expiry = expiry.replace(tzinfo=UTC)
            if not row.manual_override and (expiry is None or expiry > now):
                result["blockers"].append(f"Confirmed kill-list match: {entity_type}")
                return
        session.add(
            KillEntity(
                entity_type=entity_type,
                entity_value=entity_value,
                reason=reason,
                evidence=support,
                confidence=confidence,
                source=source,
                review_status="confirmed",
            )
        )
        result["blockers"].append(f"High-confidence entity added to kill list: {entity_type}")

    async def _check_external_entities(self, session: AsyncSession, result: dict[str, Any]) -> None:
        evidence = result["checks"].get("market_evidence") or {}
        candidates: list[tuple[str, str]] = []
        for key in ("creator", "pool_authority"):
            value = evidence.get(key)
            if isinstance(value, str) and value:
                candidates.append(("wallet", value))
        provider = evidence.get("liquidity_provider")
        if isinstance(provider, str) and provider:
            candidates.append(("liquidity_provider", provider))
            candidates.append(("wallet", provider))
        for field in ("insider_wallets", "related_wallets"):
            values = evidence.get(field) or []
            if isinstance(values, list):
                candidates.extend(
                    ("wallet", value) for value in values if isinstance(value, str) and value
                )
        for field in ("suspicious_clusters", "cluster_ids"):
            values = evidence.get(field) or []
            if isinstance(values, list):
                for value in values:
                    cluster_id = value.get("id") if isinstance(value, dict) else value
                    if isinstance(cluster_id, str) and cluster_id:
                        candidates.append(("wallet_cluster", cluster_id))
        for entity_type, entity_value in set(candidates):
            query = select(KillEntity).where(
                KillEntity.entity_type == entity_type,
                KillEntity.entity_value == entity_value,
                KillEntity.review_status == "confirmed",
                KillEntity.manual_override.is_(False),
            )
            rows = (await session.execute(query)).scalars().all()
            now = datetime.now(UTC)
            for row in rows:
                expiry = row.expires_at
                if expiry and expiry.tzinfo is None:
                    expiry = expiry.replace(tzinfo=UTC)
                if expiry is None or expiry > now:
                    result["blockers"].append(f"Confirmed kill-list match: {entity_type}")
                    result["checks"].setdefault("kill_list", []).append(
                        {"id": row.id, "reason": row.reason}
                    )

    @staticmethod
    def _check_market_evidence_freshness(evidence: dict[str, Any], result: dict[str, Any]) -> None:
        raw_time = evidence.get("checked_at")
        try:
            checked_at = datetime.fromisoformat(str(raw_time).replace("Z", "+00:00"))
            if checked_at.tzinfo is None:
                checked_at = checked_at.replace(tzinfo=UTC)
            age = (datetime.now(UTC) - checked_at).total_seconds()
        except (TypeError, ValueError):
            result["blockers"].append("External market evidence has no valid checked_at timestamp")
            return
        result["checks"]["market_evidence_age_seconds"] = max(0.0, age)
        if age < -10 or age > 90:
            result["blockers"].append("External market evidence is stale or has a future timestamp")

    def _market_gates(self, token: Token, result: dict[str, Any]) -> None:
        if not token.migrated:
            result["blockers"].append("No verified migration/pool event")
        if token.liquidity_sol is None:
            result["blockers"].append("Current indexed pool liquidity is unavailable")
        elif token.liquidity_sol < self.settings.min_liquidity_sol:
            result["blockers"].append("Current indexed pool liquidity is below configured minimum")
        if token.unique_buyers < self.settings.min_unique_buyers:
            if not self.settings.pumpportal_subscribe_trades:
                result["blockers"].append(
                    "Unique buyer count is unavailable because trade-stream subscriptions are disabled"
                )
            else:
                result["blockers"].append("Observed unique buyer count is below configured minimum")

    async def _rpc_observed(self, result: dict[str, Any], method: str, params: list[Any]) -> Any:
        try:
            value, metadata = await self.rpc.call_readonly_with_metadata(method, params)
        except Exception as exc:
            result["provenance"]["rpc"]["observations"].append(
                {
                    "method": method,
                    "status": "unavailable",
                    "observed_at": datetime.now(UTC).isoformat(),
                    "failure_type": type(exc).__name__,
                }
            )
            raise
        result["provenance"]["rpc"]["observations"].append(
            {"method": method, "status": "available", **metadata}
        )
        return value


class ReputationScorer:
    """Evidence-based and non-accusatory creator reputation summary."""

    @staticmethod
    def summarize(evidence: list[DeveloperEvidence]) -> dict[str, Any]:
        adverse = [item for item in evidence if item.category == "confirmed_adverse"]
        positive = [item for item in evidence if item.category == "verified_positive"]
        score = max(0.0, min(100.0, 50 + 5 * len(positive) - 20 * len(adverse)))
        label = (
            "evidence-backed concern"
            if adverse
            else "some positive history"
            if positive
            else "unknown"
        )
        return {"score": score, "label": label, "evidence_count": len(evidence)}


def _assess_token_2022_extensions(
    extensions: Any, mint_space: Any
) -> tuple[dict[str, Any], list[str]]:
    """Allow metadata-only Token-2022 mints and block unknown transfer behavior."""
    if extensions is None:
        space = _optional_number(mint_space)
        if space is not None and space <= 82:
            extensions = []
        else:
            return (
                {"status": "unavailable", "source": "Solana JSON-RPC getAccountInfo jsonParsed"},
                ["Token-2022 mint extension inventory is unavailable"],
            )
    if not isinstance(extensions, list):
        return (
            {"status": "invalid", "source": "Solana JSON-RPC getAccountInfo jsonParsed"},
            ["Token-2022 extension inventory has an invalid RPC shape"],
        )
    names = [
        item.get("extension")
        for item in extensions
        if isinstance(item, dict) and isinstance(item.get("extension"), str)
    ]
    unsupported = sorted(set(names) - TOKEN_2022_METADATA_EXTENSIONS)
    malformed = len(names) != len(extensions)
    check = {
        "status": "observed",
        "extensions": names,
        "unsupported_extensions": unsupported,
        "source": "Solana JSON-RPC getAccountInfo jsonParsed",
    }
    if malformed or unsupported:
        detail = ", ".join(unsupported) if unsupported else "invalid extension entry"
        return (
            check,
            ["Token-2022 extensions are outside the metadata-only support set: " + detail],
        )
    return check, []


def _optional_number(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else None
    except (TypeError, ValueError):
        return None


def _parse_observation_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _top_owner_fraction(
    largest_rows: list[dict[str, Any]], account_response: Any, total_supply_raw: int
) -> float | None:
    if total_supply_raw <= 0 or not isinstance(account_response, dict):
        return None
    values = account_response.get("value")
    if not isinstance(values, list) or len(values) != len(largest_rows):
        return None
    amounts_by_owner: dict[str, int] = {}
    for row, account in zip(largest_rows, values, strict=True):
        if not isinstance(account, dict):
            return None
        info = ((account.get("data") or {}).get("parsed") or {}).get("info") or {}
        owner = info.get("owner")
        try:
            amount = int(row.get("amount") or 0)
        except (TypeError, ValueError):
            return None
        if not isinstance(owner, str) or not owner or amount < 0:
            return None
        amounts_by_owner[owner] = amounts_by_owner.get(owner, 0) + amount
    return max(amounts_by_owner.values(), default=0) / total_supply_raw


def _optional_signed_number(value: Any) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError):
        return None
