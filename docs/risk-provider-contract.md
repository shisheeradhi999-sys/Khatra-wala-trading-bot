# Token Risk Provider Contract

`TOKEN_RISK_PROVIDER_URL` is an HTTPS `POST` endpoint (HTTP is allowed only for localhost development). The service sends:

```json
{
  "mint": "<token mint>",
  "creator": "<creator wallet or null>",
  "pool": "pump-amm",
  "pool_address": "<pool address or null>",
  "bonding_curve_address": "<bonding curve or null>",
  "probe_amount_sol": 0.05,
  "max_slippage_bps": 500
}
```

If `TOKEN_RISK_PROVIDER_API_KEY` is set, the request includes `Authorization: Bearer <key>`. The provider must return a JSON object no larger than 2 MB. The following is a **schema-only illustration with synthetic values**; it is not data from a working provider and does not show a passed integration:

```json
{
  "checked_at": "2026-11-23T10:15:00Z",
  "sellable": true,
  "sellability_verified": true,
  "migration_verified": true,
  "liquidity_sol": 12.4,
  "round_trip_price_impact_bps": 280,
  "developer_holding_fraction": 0.02,
  "insider_holding_fraction": 0.08,
  "developer_history_verified": true,
  "developer_wallet_balance_sol": 1.7,
  "developer_balance_verified": true,
  "developer_realized_performance_verified": true,
  "developer_realized_pnl_sol": 0.0,
  "previous_launches": [],
  "developer_history": [],
  "suspicious_entities": [],
  "wallet_funding_graph_verified": true,
  "related_wallets": [],
  "insider_wallets": [],
  "wallet_cluster_check_verified": true,
  "developer_transfer_check_verified": true,
  "large_developer_transfer_detected": false,
  "developer_transfer_evidence": [],
  "suspicious_clusters": [],
  "transaction_anomaly_check_verified": true,
  "liquidity_provider_verified": true,
  "liquidity_provider": "<liquidity provider wallet>",
  "liquidity_withdrawal_detected": false
}
```

Semantics:

- `checked_at` must be an ISO 8601 timestamp within 90 seconds of the service clock.
- `probe_amount_sol` is the configured quote/sell simulation size. Evaluate at this size or return an explicit unavailable/unknown result. `max_slippage_bps` is the service's rejection threshold.
- Fractions are decimal values from 0 to 1. The service applies configured developer and insider holding limits.
- `sellable` must be `true` and represent an independent simulation of selling the proposed position size. `round_trip_price_impact_bps` must include both entry and exit impact and be no greater than `MAX_SLIPPAGE_BPS`.
- `developer_history_verified`, `developer_balance_verified`, `developer_realized_performance_verified`, `wallet_funding_graph_verified`, `wallet_cluster_check_verified`, `transaction_anomaly_check_verified`, `developer_transfer_check_verified`, and `liquidity_provider_verified` must be `true`. Unknown or unavailable checks block entry.
- `large_developer_transfer_detected` is a provider-reported entry blocker when `true`; include source transaction references, timestamps, and the observed transfer in `developer_transfer_evidence`. This is a risk signal, not a finding of malicious intent.
- Return `liquidity_withdrawal_detected: false` only when the current pool has been checked for suspicious withdrawal activity. Missing or `true` values block entry.
- `suspicious_clusters` is a list of objects such as `{ "id": "cluster-123", "confidence": 0.92, "evidence": [...] }`. Confidence at least 0.8 blocks the candidate. This does not create a kill-list entry automatically.
- Each `developer_history` item can be recorded as evidence when it contains `evidence_key`, `category`, `summary`, `source`, `confidence`, and a non-empty `evidence` list. Categories are `observed_pattern`, `verified_positive`, `confirmed_adverse`, or `performance`. A `confirmed_adverse` item requires confidence at least 0.8 and supporting evidence; it blocks the candidate and is persisted for review.
- `suspicious_entities` may contain `{ "entity_type": "wallet", "entity_value": "...", "reason": "...", "source": "...", "confidence": 0.93, "evidence": [...] }`. Only entries with confidence at least 0.9 and non-empty evidence are automatically added as confirmed kill-list entities. Lower-confidence observations do not become blacklists.
- `related_wallets`, `insider_wallets`, `liquidity_provider`, and cluster IDs are checked against confirmed, unexpired kill-list records. Co-activity or shared funding alone should not be called malicious.

## Built-in read-only sources

- Solana JSON-RPC: `getAccountInfo`, `getTokenSupply`, `getTokenLargestAccounts`, `getMultipleAccounts`, `getBalance`, and `getTokenAccountsByOwner` check mint state, supply, owners of the 20 largest accounts, and the creator's current balance/holdings when available. Token-2022 is rejected because extensions are not parsed. This does not enumerate every holder or reveal all insiders.
- The standard read-only history route uses Solana `getSignaturesForAddress` and `getTransaction`, returning a bounded page with signatures, slots, timestamps, and raw transaction response. When `SOLANA_RPC_HISTORY_MODE=helius` is explicitly configured with an eligible Helius endpoint/plan, it uses Helius `getTransactionsForAddress` and its `balanceChanged` token-account filter. Both return bounded history only; neither computes complete developer PnL or proves funding attribution. Each RPC observation records provider label, method, retrieval time, latency, and cache status without exposing endpoint credentials.
- DexScreener public API: `GET /token-pairs/v1/solana/{mint}` and `GET /tokens/v1/solana/{wrappedSolMint}` provide an indexed pool, reported USD liquidity, and a wrapped-SOL USD reference. Reported SOL liquidity is derived from indexer USD data; it is not an on-chain locked-liquidity check or direct reserve measurement.
- Jupiter Swap API v2: `GET /swap/v2/order` without a `taker` requests quote-only routes in both directions for the configured probe amount. The implementation never adds a signer, requests a transaction, or calls an execution endpoint. A quote does not simulate transfer restrictions or prove the eventual sell transaction can land.

Documentation: [Solana RPC methods](https://solana.com/docs/rpc/http), [Solana transaction history](https://solana.com/docs/rpc/http/gettransaction), [Helius `getTransactionsForAddress`](https://www.helius.dev/blog/introducing-gettransactionsforaddress), [DexScreener API reference](https://docs.dexscreener.com/api/reference), and [Jupiter Swap API](https://developers.jup.ag/docs/swap/index).

Those sources do not establish historic developer performance, related-wallet funding graphs, insider attribution, liquidity-provider identity, withdrawal intent, or independent transaction sellability. The external contract remains required for those checks, and the service does not independently validate its underlying research. Preserve source transaction IDs and timestamps in evidence; treat missing data as unknown. This contract is an interface, not an included third-party risk service.

## Durable PumpPortal observations and local market heuristics

Each deduplicated mint event is stored in `token_observations` with the source event, field-by-field `source_observed` / `unavailable` status, ingestion time, optional explicit event timestamp and creation timestamp, source name, and a bounded five-minute derived window. A transaction timestamp is not treated as token creation time except on an explicit create event. `confidence` intentionally remains null because receipt from the stream is not an independently calibrated probability or chain verification. Query authenticated `GET /tokens/{mint}/observations` for these records. Recent rolling market windows are rebuilt from up to 20,000 persisted chain events at startup.

The deterministic behavior checks reject stale observations, a large reported liquidity decline, and sustained sell pressure using configurable thresholds. A wallet appearing on both sides is only a warning; it is not automatically called wash trading or added to the kill list. These stream-derived heuristics do not replace independent transaction, holder, pool, or sellability verification. A missing risk provider still prevents entry.
