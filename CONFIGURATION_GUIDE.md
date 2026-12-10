# Configuration Guide

Save a replacement Helius key through **Providers & settings → Provider setup** in the authenticated local dashboard. The local API stores it in this project's `.env` file. The response confirms the save without returning any credential.

| Setting | Current safe value | Notes |
|---|---|---|
| LIVE_TRADING_ENABLED | false | Required. This development release remains read-only/paper-only. |
| PAPER_TRADING | true | Simulator only. |
| SOLANA_KEYPAIR_JSON | empty | Do not provide a wallet key or seed phrase. |
| PUMPPORTAL_SUBSCRIBE_TRADES | false | Avoids paid/metered trade and account streams; public discovery stream is used. |
| API_CONTROL_TOKEN | random private value | Protects dashboard controls and private operational data. Never print it. |
| DATABASE_URL | project-root haise.db | SQLite is the working local database; PostgreSQL is not required for local operation. |
| PAPER_ENTRY_STRATEGY | disabled | Current candidate evidence does not pass mandatory checks. |
| SOLANA_RPC_URL | public Solana RPC | A saved and loaded Helius API key takes precedence as the read-only primary. |
| HELIUS_API_KEY | optional | Save locally and check the live Helius row under RPC health after restart. |
| SOLANA_RPC_FALLBACK_URLS | PublicNode | Free best-effort fallback. getSlot failover was verified, but largest-holder and other holder/supply methods can be denied or fail. This is not a complete risk-capable backup RPC. |
| Ankr | disabled | Do not enable the previous endpoint without valid Solana entitlement. No paid plan was selected. |
| RUGCHECK_ENABLED | configured locally | Actual cached-report integration is healthy. No paid refresh request; the report is supplemental and does not prove sellability. |
| TOKEN_RISK_PROVIDER_URL | unset | Native Solana checks and RugCheck are used. Missing required evidence remains unknown and rejects entries. |
| Telegram bot/chat/admin values | configured locally | Current setup flags confirm presence. The user and earlier authenticated test confirmed outbound delivery. |
| JUPITER_API_KEY | optional | Read-only quote is connectivity evidence only, never proof a token can be sold. |

### Helius and J7Tracker setup

1. Enter the replacement in **Providers & settings → Provider setup → Helius API key** at the local dashboard and click **Save Helius key**. Review the old key's state in the owning [Helius dashboard](https://dashboard.helius.dev/).
2. Use a separate authorized J7Tracker browser login for the service. In a private browser profile, obtain that dedicated session's `__Host-j7_rt` cookie from `core.j7tracker.io`. Close the dedicated browser session without signing out and run `.\.venv\Scripts\python.exe tools\configure_j7tracker.py` from the project folder. Enter selected public handles and paste the credential into the hidden prompt. J7 rotates the credential on use, so reusing the same login session in a browser can revoke it. [J7Tracker authentication documentation](https://docs.j7tracker.io/docs#refreshing-the-jwt-from-a-server)
3. Load both settings in one controlled restart with `.\restart_windows.ps1 -Port 8000 -NoBrowser -NoPrompt`. The authenticated RPC health page reports Helius probe results. **Narrative intelligence** reports J7Tracker authorization, incoming frames and persisted evidence separately.

The J7 renewal worker encrypts the dedicated session under the Windows user account in `.runtime/j7-session.dpapi`. It locks rotation across processes and saves the new state before using the JWT. If the refresh response is lost or the provider rejects the token, the worker stops renewal and reports that a new session is needed. Select a new dedicated session when recovering and keep the expired or uncertain token out of further refresh requests.

### Secret and logging safety

HTTPX request-line logging is suppressed. Use the dashboard status fields to verify configuration and keep `.env` out of repositories, reports, and terminal output. Helius key revocation is an account operation that the HAISE configuration status cannot verify.

Position/exposure defaults are simulator guardrails, not permission or advice to use real funds. The system still rejects entries with unavailable mandatory risk evidence.
