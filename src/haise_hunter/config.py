import re
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import quote, urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_DATABASE_URL = f"sqlite+aiosqlite:///{(_PROJECT_ROOT / 'haise.db').as_posix()}"
PUBLIC_SOLANA_RPC_URL = "https://solana-rpc.publicnode.com"
TELEGRAM_ALERT_CATEGORIES = frozenset(
    {
        "critical-risk",
        "critical-system",
        "deployment-status",
        "daily-paper-summary",
        "hourly-paper-summary",
        "paper-entry",
        "paper-exit",
        "paper-position",
        "position-monitor",
        "provider-recovery",
        "provider-warning",
        "qualified-paper",
        "research-watchlist",
        "training",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: Literal["development", "production"] = "development"
    database_url: str = _DEFAULT_DATABASE_URL
    log_level: str = "INFO"
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    api_control_token: SecretStr | None = None

    pumpportal_api_key: SecretStr | None = None
    pumpportal_ws_url: str = "wss://pumpportal.fun/api/data"
    pumpportal_connect_timeout_s: float = Field(default=8.0, gt=0, le=60)
    pumpportal_retry_max_s: int = Field(default=300, ge=30, le=3600)
    pumpportal_subscribe_trades: bool = False
    pumpportal_max_token_subscriptions: int = Field(default=250, ge=0, le=5000)
    pump_rpc_discovery_enabled: bool = False
    j7tracker_access_token: SecretStr | None = None
    j7tracker_watched_handles: str = ""
    tracked_wallets: str = ""
    solana_rpc_url: SecretStr | None = None
    solana_rpc_fallback_urls: SecretStr | None = None
    helius_api_key: SecretStr | None = None
    ankr_api_key: SecretStr | None = None
    solana_rpc_history_mode: Literal["standard", "helius"] = "standard"
    rpc_request_timeout_s: float = Field(default=8.0, gt=0, le=60)
    rpc_retry_max_attempts: int = Field(default=2, ge=0, le=5)
    rpc_cache_ttl_s: float = Field(default=1.0, ge=0, le=30)
    rpc_min_interval_s: float = Field(default=0.25, ge=0, le=5)
    rpc_health_interval_s: int = Field(default=30, ge=5, le=600)
    token_risk_provider_url: str | None = None
    token_risk_provider_api_key: SecretStr | None = None
    rugcheck_enabled: bool = False
    rugcheck_min_interval_s: float = Field(default=1.0, ge=0.25, le=10.0)
    rugcheck_cache_ttl_s: float = Field(default=30.0, ge=0, le=900.0)
    jupiter_api_key: SecretStr | None = None
    risk_probe_amount_sol: float = Field(default=0.05, gt=0, le=1)

    initial_portfolio_sol: float = Field(default=1.0, gt=0)
    max_position_sol: float = Field(default=0.05, gt=0)
    max_open_positions: int = Field(default=2, ge=1)
    max_open_exposure_sol: float = Field(default=0.10, gt=0)
    max_consecutive_losses: int = Field(default=3, ge=1, le=20)
    max_daily_loss_sol: float = Field(default=0.05, gt=0)
    max_drawdown_fraction: float = Field(default=0.10, gt=0, le=1)
    max_slippage_bps: int = Field(default=500, ge=1, le=10_000)
    max_top_holder_fraction: float = Field(default=0.20, gt=0, le=1)
    max_developer_holding_fraction: float = Field(default=0.10, ge=0, le=1)
    max_insider_holding_fraction: float = Field(default=0.20, ge=0, le=1)
    max_holder_scan_accounts: int = Field(default=5000, ge=100, le=50_000)
    min_liquidity_sol: float = Field(default=5.0, ge=0)
    max_market_data_age_s: int = Field(default=90, ge=5, le=900)
    max_liquidity_drop_fraction: float = Field(default=0.40, gt=0, le=1)
    market_behavior_min_trades: int = Field(default=5, ge=2, le=1000)
    max_sell_pressure_fraction: float = Field(default=0.80, gt=0, le=1)
    min_unique_buyers: int = Field(default=8, ge=1)
    min_buy_sell_ratio: float = Field(default=1.3, gt=0)
    min_opportunity_score: float = Field(default=70, ge=0, le=100)
    paper_trading: bool = True
    paper_entry_strategy: Literal[
        "disabled",
        "momentum_heuristic",
        "early_launch_momentum",
        "volume_acceleration",
        "smart_money_confirmation",
        "migration_momentum",
        "liquidity_breakout",
        "buyer_growth_acceleration",
        "momentum_continuation",
        "bonding_curve_progression",
        "pullback_recovery",
    ] = "disabled"
    strategy_early_launch_max_age_s: int = Field(default=120, ge=10, le=3600)
    strategy_min_volume_acceleration: float = Field(default=1.5, gt=1, le=100)
    strategy_min_volume_baseline_sol: float = Field(default=0.1, gt=0)
    strategy_min_smart_wallets: int = Field(default=2, ge=1, le=100)
    strategy_migration_max_age_s: int = Field(default=180, ge=10, le=3600)
    strategy_min_liquidity_breakout_fraction: float = Field(default=0.10, gt=0, le=10)
    strategy_min_buyer_growth: int = Field(default=3, ge=1, le=1000)
    strategy_min_trade_velocity: float = Field(default=8.0, gt=0, le=10_000)
    strategy_min_window_volume_sol: float = Field(default=0.1, gt=0)
    strategy_continuation_min_trades_5m: int = Field(default=10, ge=2, le=10_000)
    strategy_continuation_min_buyers_15m: int = Field(default=8, ge=1, le=10_000)
    strategy_continuation_min_price_change: float = Field(default=0.02, ge=0, le=10)
    strategy_bonding_curve_min_progress_fraction: float = Field(default=0.05, ge=0, le=1)
    strategy_bonding_curve_min_progress_delta_fraction: float = Field(default=0.01, ge=0, le=1)
    strategy_pullback_min_drawdown_fraction: float = Field(default=0.08, gt=0, le=1)
    strategy_pullback_min_recovery_fraction: float = Field(default=0.03, gt=0, le=10)
    pump_curve_swap_fee_bps_each_side: int = Field(default=125, ge=0, le=5000)
    strategy_momentum_heuristic_cooldown_s: int = Field(default=300, ge=0, le=86_400)
    strategy_early_launch_cooldown_s: int = Field(default=600, ge=0, le=86_400)
    strategy_volume_acceleration_cooldown_s: int = Field(default=300, ge=0, le=86_400)
    strategy_smart_money_cooldown_s: int = Field(default=900, ge=0, le=86_400)
    strategy_migration_cooldown_s: int = Field(default=600, ge=0, le=86_400)
    strategy_liquidity_breakout_cooldown_s: int = Field(default=600, ge=0, le=86_400)
    strategy_buyer_growth_cooldown_s: int = Field(default=300, ge=0, le=86_400)
    strategy_momentum_continuation_cooldown_s: int = Field(default=600, ge=0, le=86_400)
    strategy_bonding_curve_cooldown_s: int = Field(default=300, ge=0, le=86_400)
    strategy_pullback_recovery_cooldown_s: int = Field(default=600, ge=0, le=86_400)

    stop_loss_fraction: float = Field(default=0.25, gt=0, le=1)
    partial_take_profit_fraction: float = Field(default=0.50, gt=0, le=10)
    partial_take_profit_size_fraction: float = Field(default=0.50, gt=0, lt=1)
    take_profit_fraction: float = Field(default=1.50, gt=0, le=100)
    trailing_drawdown_fraction: float = Field(default=0.25, gt=0, le=1)
    max_holding_seconds: int = Field(default=21_600, ge=60, le=2_592_000)
    position_monitor_enabled: bool = True
    position_monitor_interval_s: int = Field(default=15, ge=5, le=300)

    live_trading_enabled: bool = False
    live_trading_ack: str = ""
    live_allowed_program_ids: str = ""
    solana_keypair_json: SecretStr | None = None
    pumpportal_trade_local_url: str = "https://pumpportal.fun/api/trade-local"
    trade_pool: str = "auto"
    trade_priority_fee_sol: float = Field(default=0.00005, ge=0)
    estimated_swap_fee_bps: int = Field(default=50, ge=0, le=5000)
    estimated_network_fee_sol: float = Field(default=0.00002, ge=0)
    live_sol_reserve: float = Field(default=0.02, ge=0)
    paper_slippage_bps: int = Field(default=150, ge=0, le=5000)
    paper_failure_rate: float = Field(default=0.01, ge=0, le=1)

    telegram_bot_token: SecretStr | None = None
    telegram_allowed_chat_ids: str = ""
    telegram_allowed_user_ids: str = ""
    telegram_alerts_enabled: bool = True
    telegram_notification_categories: str = "*"
    telegram_quiet_hours: str = ""

    @field_validator(
        "tracked_wallets", "telegram_allowed_chat_ids", "telegram_allowed_user_ids", mode="before"
    )
    @classmethod
    def normalize_csv(cls, value: str | None) -> str:
        return value or ""

    @field_validator("telegram_notification_categories")
    @classmethod
    def validate_telegram_categories(cls, value: str) -> str:
        normalized = {item.strip().lower() for item in value.split(",") if item.strip()}
        if not normalized or normalized == {"*"}:
            return "*"
        if "*" in normalized:
            raise ValueError("use '*' alone to enable all Telegram alert categories")
        unknown = normalized - TELEGRAM_ALERT_CATEGORIES
        if unknown:
            raise ValueError("unknown Telegram notification categories")
        return ",".join(sorted(normalized))

    @field_validator("telegram_quiet_hours")
    @classmethod
    def validate_telegram_quiet_hours(cls, value: str) -> str:
        value = value.strip()
        if not value:
            return ""
        if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d-(?:[01]\d|2[0-3]):[0-5]\d", value):
            raise ValueError("Telegram quiet hours must use HH:MM-HH:MM local time")
        return value

    @field_validator(
        "api_control_token",
        "pumpportal_api_key",
        "solana_rpc_url",
        "solana_rpc_fallback_urls",
        "helius_api_key",
        "j7tracker_access_token",
        "ankr_api_key",
        "solana_keypair_json",
        "token_risk_provider_api_key",
        "jupiter_api_key",
        "telegram_bot_token",
        mode="before",
    )
    @classmethod
    def blank_secrets_are_missing(cls, value: str | SecretStr | None) -> str | None:
        if isinstance(value, SecretStr):
            value = value.get_secret_value()
        return value if value and value.strip() else None

    @field_validator("token_risk_provider_url")
    @classmethod
    def require_secure_provider_url(cls, value: str | None) -> str | None:
        if not value:
            return None
        parsed = urlsplit(value)
        local_hosts = {"localhost", "127.0.0.1", "::1"}
        if parsed.username or parsed.password:
            raise ValueError("risk provider URL must not embed credentials")
        if parsed.scheme != "https" and parsed.hostname not in local_hosts:
            raise ValueError("risk provider URL must use HTTPS")
        if not parsed.hostname:
            raise ValueError("risk provider URL must include a hostname")
        return value

    @field_validator("pumpportal_ws_url")
    @classmethod
    def validate_pumpportal_ws_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        local_hosts = {"localhost", "127.0.0.1", "::1"}
        if (
            not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.fragment
            or (parsed.scheme != "wss" and parsed.hostname not in local_hosts)
        ):
            raise ValueError("PumpPortal WebSocket URL must use WSS and must not embed credentials")
        if any(item.partition("=")[0].lower() == "api-key" for item in parsed.query.split("&")):
            raise ValueError("configure PUMPPORTAL_API_KEY separately; do not place it in the URL")
        return value

    @field_validator("solana_rpc_url")
    @classmethod
    def validate_rpc_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        _validate_rpc_endpoint(value.get_secret_value())
        return value

    @field_validator("solana_rpc_fallback_urls")
    @classmethod
    def validate_rpc_fallbacks(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        urls = [part.strip() for part in value.get_secret_value().split(",") if part.strip()]
        if len(urls) != len(set(urls)):
            raise ValueError("SOLANA_RPC_FALLBACK_URLS contains duplicate endpoints")
        for endpoint in urls:
            _validate_rpc_endpoint(endpoint)
        return value

    @model_validator(mode="after")
    def validate_execution_mode(self) -> "Settings":
        if self.live_trading_enabled:
            raise ValueError(
                "LIVE_TRADING_ENABLED is locked off in this development release; live signing and submission require a separately approved release gate"
            )
        if self.risk_probe_amount_sol > self.max_position_sol:
            raise ValueError("RISK_PROBE_AMOUNT_SOL cannot exceed MAX_POSITION_SOL")
        if self.max_open_exposure_sol > self.initial_portfolio_sol:
            raise ValueError("MAX_OPEN_EXPOSURE_SOL cannot exceed INITIAL_PORTFOLIO_SOL")
        if not self.live_trading_enabled and not self.paper_trading:
            raise ValueError("PAPER_TRADING must remain enabled in this development release")
        return self

    @property
    def wallet_addresses(self) -> list[str]:
        return [item.strip() for item in self.tracked_wallets.split(",") if item.strip()]

    @property
    def telegram_chat_ids(self) -> set[str]:
        return {item.strip() for item in self.telegram_allowed_chat_ids.split(",") if item.strip()}

    @property
    def telegram_user_ids(self) -> set[str]:
        return {item.strip() for item in self.telegram_allowed_user_ids.split(",") if item.strip()}

    @property
    def telegram_notification_category_ids(self) -> set[str]:
        return (
            set(TELEGRAM_ALERT_CATEGORIES)
            if self.telegram_notification_categories == "*"
            else {
                item.strip()
                for item in self.telegram_notification_categories.split(",")
                if item.strip()
            }
        )

    @property
    def allowed_program_ids(self) -> set[str]:
        return {item.strip() for item in self.live_allowed_program_ids.split(",") if item.strip()}

    @property
    def rpc_fallback_urls(self) -> list[str]:
        configured = (
            [
                item.strip()
                for item in self.solana_rpc_fallback_urls.get_secret_value().split(",")
                if item.strip()
            ]
            if self.solana_rpc_fallback_urls
            else []
        )
        if self.ankr_api_key:
            configured.append(
                "https://rpc.ankr.com/solana/"
                + quote(self.ankr_api_key.get_secret_value(), safe="")
            )
        primary = self.primary_rpc_url.get_secret_value() if self.primary_rpc_url else None
        return list(dict.fromkeys(url for url in configured if url != primary))

    @property
    def primary_rpc_url(self) -> SecretStr | None:
        """Prefer Helius when explicitly configured; otherwise preserve the chosen endpoint."""
        if self.helius_api_key:
            return SecretStr(
                "https://mainnet.helius-rpc.com/?api-key="
                + quote(self.helius_api_key.get_secret_value(), safe="")
            )
        return self.solana_rpc_url

    @property
    def helius_das_url(self) -> str | None:
        if not self.helius_api_key:
            return None
        return self.primary_rpc_url.get_secret_value()

    def strategy_cooldown_seconds(self, strategy_id: str) -> int:
        fields = {
            "momentum_heuristic": "strategy_momentum_heuristic_cooldown_s",
            "early_launch_momentum": "strategy_early_launch_cooldown_s",
            "volume_acceleration": "strategy_volume_acceleration_cooldown_s",
            "smart_money_confirmation": "strategy_smart_money_cooldown_s",
            "migration_momentum": "strategy_migration_cooldown_s",
            "liquidity_breakout": "strategy_liquidity_breakout_cooldown_s",
            "buyer_growth_acceleration": "strategy_buyer_growth_cooldown_s",
            "momentum_continuation": "strategy_momentum_continuation_cooldown_s",
            "bonding_curve_progression": "strategy_bonding_curve_cooldown_s",
            "pullback_recovery": "strategy_pullback_recovery_cooldown_s",
        }
        field_name = fields.get(strategy_id, "strategy_momentum_heuristic_cooldown_s")
        return int(getattr(self, field_name, 300))


@lru_cache
def get_settings() -> Settings:
    return Settings()


def _validate_rpc_endpoint(value: str) -> None:
    parsed = urlsplit(value)
    local_hosts = {"localhost", "127.0.0.1", "::1"}
    if not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError(
            "Solana RPC endpoint must be a URL without embedded credentials or fragment"
        )
    if parsed.scheme != "https" and parsed.hostname not in local_hosts:
        raise ValueError("Solana RPC endpoint must use HTTPS except for localhost")
