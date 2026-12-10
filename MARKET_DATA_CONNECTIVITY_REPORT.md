# HAISE AI HUNTER PRO — Market Data Connectivity

**Latest probe:** 24 November 2026, 10:53 UTC. These are point-in-time read-only results.

| Source | State | Verification and limitation |
|---|---|---|
| PumpPortal | Healthy, connected, persisting | Current process persisted 111 real discovery events. Public create/migration discovery only; paid trade/account streams remain disabled. |
| DexScreener | Healthy | Real health/enrichment probe; upstream indexing coverage varies. |
| Jupiter | Healthy | Read-only quote probe; quote does not prove sellability. |
| RugCheck | Healthy | Real cached report adapter; supplemental only; paid refresh not used. |
| Helius RPC | Healthy | Current RPC health/getSlot paths work. A real risk scan used Helius token-account reads. |
| Helius DAS | On-demand verified, periodic state not_probed | Actual getAssetsByOwner response contained 73 indexed holdings, complete for that request. |
| PublicNode | Basic health healthy; configured as fallback | Actual failover getSlot succeeded. getTokenLargestAccounts returned HTTP 403; other holder/supply reads can fail. Best-effort only, no SLA. |
| Ankr | Disabled | No configured Ankr usage; previous Solana entitlement error was not resolved with a paid upgrade. |
| Separate risk provider | Unconfigured | Integrated native RPC and RugCheck checks are used; missing mandatory evidence stays unknown and blocks entries. |

The authenticated current app snapshot reported provider success ages around 1 second for PumpPortal, 10 for DexScreener, 7 for Jupiter, and 94 for RugCheck. Both RPC providers last passed health within about 4 seconds. The scanner is healthy only because new events were received and persisted; it is not marked healthy from socket connection alone.

A real token analysis reconciled 41 token accounts and supply; one owner controlled about 79.48%. Pool liquidity was below threshold; sellability was unavailable. That candidate was rejected. No current opportunity passed mandatory risk checks.

### Sources

- [PumpPortal real-time data API](https://pumpportal.fun/data-api/real-time/)
- [Solana cluster endpoints and public RPC limits](https://solana.com/docs/references/clusters)
- [PublicNode Solana RPC](https://solana.publicnode.com/)
- [Helius DAS](https://www.helius.dev/docs/das-api)
- [DexScreener API reference](https://docs.dexscreener.com/api/reference)
- [Jupiter Swap API](https://developers.jup.ag/docs/swap)
- [RugCheck OpenAPI schema](https://api.rugcheck.xyz/swagger/doc.json)

No paid subscription or metered trade stream was enabled. Provider health can change after this snapshot.
## Final connectivity snapshot — 24 November 2026 16:48 UTC

- Active service: verified HAISE listener PID 37704 at `127.0.0.1:8000`; database path is the project `haise.db`; crawler state `receiving_and_persisting`; 21 fresh events persisted after final restart.
- PumpPortal and DexScreener reported healthy at the final provider check. Jupiter and Pump curve RPC had recent successful checks inside their configured freshness interval. Helius and PublicNode RPC reported healthy.
- RugCheck and Helius DAS were `not_probed` in this final restarted process. RugCheck had a successful probe before the final restart; Helius DAS has prior on-demand holdings evidence in the earlier report. The separate token-risk provider remains unconfigured; Ankr is disabled.
- PumpPortal had two observed upstream disconnects (connection close and HTTP 502). Exponential reconnect succeeded; 21 events persisted after the restart. This verifies recovery for this interval only.
- The browser root returned HTTP 200 and authenticated provider/research API routes succeeded. `LIVE_TRADING_ENABLED=false`; paper entries remain paused.
