import asyncio
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr

from haise_hunter.config import Settings
from haise_hunter.providers import HeliusDasClient
from haise_hunter.secure_config import atomic_update_env_file


def test_provider_keys_build_separate_helius_primary_and_ankr_fallback() -> None:
    settings = Settings(
        _env_file=None,
        solana_rpc_url="https://api.mainnet.solana.com",
        helius_api_key=SecretStr("helius-test-key"),
        ankr_api_key=SecretStr("ankr-test-key"),
    )
    assert settings.primary_rpc_url.get_secret_value() == (
        "https://mainnet.helius-rpc.com/?api-key=helius-test-key"
    )
    assert settings.rpc_fallback_urls == ["https://rpc.ankr.com/solana/ankr-test-key"]
    assert "helius-test-key" not in repr(settings)


def test_atomic_env_update_preserves_other_values_and_deduplicates_targets(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "KEEP_THIS=value\nHELIUS_API_KEY=old\nHELIUS_API_KEY=duplicate\n# comment\n",
        encoding="utf-8",
    )
    written = atomic_update_env_file(
        env_file,
        {
            "HELIUS_API_KEY": "new-key",
            "ANKR_API_KEY": "ankr-key",
            "SOLANA_RPC_FALLBACK_URLS": "https://solana-rpc.publicnode.com",
        },
    )
    content = env_file.read_text(encoding="utf-8")
    assert written == ["ANKR_API_KEY", "HELIUS_API_KEY", "SOLANA_RPC_FALLBACK_URLS"]
    assert content.count("HELIUS_API_KEY=") == 1
    assert 'HELIUS_API_KEY="new-key"' in content
    assert 'ANKR_API_KEY="ankr-key"' in content
    assert 'SOLANA_RPC_FALLBACK_URLS="https://solana-rpc.publicnode.com"' in content
    assert "KEEP_THIS=value" in content
    assert "# comment" in content
    assert "new-key" not in repr(written)


@pytest.mark.asyncio
async def test_helius_das_get_assets_by_owner_is_bounded_and_redacts_api_key() -> None:
    captured = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        captured["host"] = request.url.host
        captured["method"] = request.content.decode()
        captured["api_key"] = request.url.params.get("api-key")
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": "haise-wallet-assets",
                "result": {
                    "total": 1,
                    "items": [
                        {
                            "id": "So11111111111111111111111111111111111111112",
                            "content": {"metadata": {"name": "Wrapped SOL", "symbol": "SOL"}},
                            "token_info": {
                                "balance": "1234",
                                "decimals": 2,
                                "token_program": "spl",
                            },
                        }
                    ],
                },
            },
        )

    key = "das-test-key"
    client = HeliusDasClient(
        Settings(_env_file=None, helius_api_key=SecretStr(key)),
        transport=httpx.MockTransport(handler),
    )
    result = await client.assets_by_owner("11111111111111111111111111111111")
    assert captured["host"] == "mainnet.helius-rpc.com"
    assert captured["api_key"] == key
    assert '"method":"getAssetsByOwner"' in captured["method"]
    assert '"limit":100' in captured["method"]
    assert result["source"] == "Helius DAS getAssetsByOwner"
    assert result["assets"][0]["symbol"] == "SOL"
    assert result["complete"] is True
    assert key not in repr(result)


@pytest.mark.asyncio
async def test_helius_das_rejects_invalid_owner_without_network_call() -> None:
    client = HeliusDasClient(
        Settings(_env_file=None, helius_api_key="test-key"),
        transport=httpx.MockTransport(lambda _request: pytest.fail("unexpected network call")),
    )
    with pytest.raises(ValueError, match="Wallet address is invalid"):
        await client.assets_by_owner("not-a-wallet")


def test_api_provider_setup_writes_only_allowlisted_keys_without_returning_secrets(
    tmp_path, monkeypatch
) -> None:
    from haise_hunter import api

    env_file = tmp_path / ".env"
    env_file.write_text(
        "API_CONTROL_TOKEN=preserved\nLIVE_TRADING_ENABLED=false\n", encoding="utf-8"
    )
    monkeypatch.setattr(api, "_project_root", tmp_path)
    monkeypatch.delenv("HELIUS_API_KEY", raising=False)
    monkeypatch.delenv("ANKR_API_KEY", raising=False)
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_ALLOWED_CHAT_IDS", raising=False)
    monkeypatch.delenv("TELEGRAM_ALLOWED_USER_IDS", raising=False)
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/configuration/setup",
        "raw_path": b"/configuration/setup",
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 49152),
        "server": ("127.0.0.1", 8000),
        "root_path": "",
    }
    from starlette.requests import Request as StarletteRequest

    secret = "never-return-this-key"
    response = asyncio.run(
        api.save_provider_setup(
            api.ProviderSetupInput(helius_api_key=secret, ankr_api_key="fallback-key"),
            StarletteRequest(scope),
        )
    )
    text = env_file.read_text(encoding="utf-8")
    assert response["saved"] is True
    assert response["restart_required"] is True
    assert response["credentials_returned"] is False
    assert secret not in repr(response)
    assert 'HELIUS_API_KEY="never-return-this-key"' in text
    assert 'ANKR_API_KEY="fallback-key"' in text
    assert "API_CONTROL_TOKEN=preserved" in text
    assert "LIVE_TRADING_ENABLED=false" in text


def test_api_provider_setup_rejects_nonlocal_callers(tmp_path, monkeypatch) -> None:
    from starlette.requests import Request as StarletteRequest

    from haise_hunter import api

    monkeypatch.setattr(api, "_project_root", tmp_path)
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/configuration/setup",
        "raw_path": b"/configuration/setup",
        "query_string": b"",
        "headers": [],
        "client": ("192.0.2.5", 49152),
        "server": ("192.0.2.1", 8000),
        "root_path": "",
    }
    with pytest.raises(Exception, match="Credential setup is available only"):
        asyncio.run(
            api.save_provider_setup(
                api.ProviderSetupInput(helius_api_key="never-saved"), StarletteRequest(scope)
            )
        )


@pytest.mark.asyncio
async def test_provider_setup_status_lists_fallbacks_without_disclosing_endpoint_credentials(
    monkeypatch,
) -> None:
    from haise_hunter import api

    credentialed_fallback = "https://rpc.ankr.com/solana/do-not-return-this-key"
    monkeypatch.setattr(
        api.settings,
        "solana_rpc_fallback_urls",
        SecretStr(f"https://solana-rpc.publicnode.com,{credentialed_fallback}"),
    )
    monkeypatch.setattr(api.settings, "ankr_api_key", None)
    monkeypatch.setattr(api.settings, "helius_api_key", None)
    monkeypatch.setattr(api.settings, "solana_rpc_url", SecretStr("https://api.mainnet.solana.com"))

    result = await api.provider_setup_status()

    assert result["rpc"]["fallbacks"] == ["PublicNode", "Ankr"]
    assert result["rpc"]["primary"] == "Solana public RPC"
    assert "do-not-return-this-key" not in repr(result)


@pytest.mark.asyncio
async def test_authenticated_provider_setup_route_saves_locally_and_returns_no_secret(
    tmp_path, monkeypatch
) -> None:
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=setup-control-token\nLIVE_TRADING_ENABLED=false\n")
    monkeypatch.setattr(api, "_project_root", tmp_path)
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("setup-control-token"))
    for key in (
        "HELIUS_API_KEY",
        "ANKR_API_KEY",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_ALLOWED_CHAT_IDS",
        "TELEGRAM_ALLOWED_USER_IDS",
    ):
        monkeypatch.delenv(key, raising=False)
    client_transport = httpx.ASGITransport(app=api.app)
    secret = "route-test-do-not-display"
    async with httpx.AsyncClient(transport=client_transport, base_url="http://127.0.0.1") as client:
        denied = await client.post("/configuration/setup", json={"helius_api_key": secret})
        saved = await client.post(
            "/configuration/setup",
            headers={"Authorization": "Bearer setup-control-token"},
            json={"helius_api_key": secret, "ankr_api_key": "ankr-fallback-test"},
        )
    assert denied.status_code == 401
    assert saved.status_code == 200
    assert secret not in saved.text
    assert saved.json()["restart_required"] is True
    assert 'HELIUS_API_KEY="route-test-do-not-display"' in env_file.read_text()
    assert "LIVE_TRADING_ENABLED=false" in env_file.read_text()


@pytest.mark.asyncio
async def test_public_rpc_fallback_setup_preserves_other_fallbacks(tmp_path, monkeypatch) -> None:
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=public-fallback-control\nLIVE_TRADING_ENABLED=false\n")
    monkeypatch.setattr(api, "_project_root", tmp_path)
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("public-fallback-control"))
    monkeypatch.setattr(
        api.settings,
        "solana_rpc_fallback_urls",
        SecretStr("https://custom-free-rpc.example/readonly"),
    )
    monkeypatch.delenv("SOLANA_RPC_FALLBACK_URLS", raising=False)

    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        saved = await client.post(
            "/configuration/setup",
            headers={"Authorization": "Bearer public-fallback-control"},
            json={"enable_public_rpc_fallback": True},
        )

    assert saved.status_code == 200
    assert saved.json()["public_rpc_fallback_enabled"] is True
    assert saved.json()["restart_required"] is True
    text = env_file.read_text()
    assert "https://custom-free-rpc.example/readonly" in text
    assert "https://solana-rpc.publicnode.com" in text
    assert "public-fallback-control" not in saved.text


@pytest.mark.asyncio
async def test_paper_strategy_configuration_is_local_paper_only_and_persisted(
    tmp_path, monkeypatch
) -> None:
    from pydantic import SecretStr

    from haise_hunter import api
    from haise_hunter.control_auth import ControlTokenResolver

    env_file = tmp_path / ".env"
    env_file.write_text("API_CONTROL_TOKEN=paper-config-control\nLIVE_TRADING_ENABLED=false\n")
    monkeypatch.setattr(api, "_project_root", tmp_path)
    monkeypatch.setattr(api, "control_token_resolver", ControlTokenResolver(env_file))
    monkeypatch.setattr(api.settings, "api_control_token", SecretStr("paper-config-control"))
    monkeypatch.setattr(api.settings, "paper_entry_strategy", "disabled")
    monkeypatch.delenv("PAPER_ENTRY_STRATEGY", raising=False)

    transport = httpx.ASGITransport(app=api.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        saved = await client.post(
            "/configuration/paper-strategy",
            headers={"Authorization": "Bearer paper-config-control"},
            json={"strategy_id": "momentum_continuation"},
        )

    assert saved.status_code == 200
    assert saved.json() == {
        "saved": True,
        "written_keys": ["PAPER_ENTRY_STRATEGY"],
        "strategy_id": "momentum_continuation",
        "strategy_stage": "unvalidated_experimental_paper_only",
        "restart_required": False,
        "live_trading_enabled": False,
        "paper_trading": True,
    }
    assert 'PAPER_ENTRY_STRATEGY="momentum_continuation"' in env_file.read_text()
    assert api.settings.paper_entry_strategy == "momentum_continuation"
