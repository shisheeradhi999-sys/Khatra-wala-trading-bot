"""Read-only HAISE runtime monitor; never logs API credentials or response bodies."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parents[1]


def _write_json_line(path: Path, value: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")


async def run(minutes: float, interval: float, base_url: str, output: Path) -> dict[str, Any]:
    os.chdir(ROOT)
    from haise_hunter.config import Settings

    settings = Settings()
    secret = settings.api_control_token.get_secret_value() if settings.api_control_token else ""
    headers = {"Authorization": f"Bearer {secret}"} if secret else {}
    output.parent.mkdir(parents=True, exist_ok=True)
    start = datetime.now(UTC)
    finish_after = asyncio.get_running_loop().time() + minutes * 60
    samples = 0
    health_failures = 0
    restarts = 0
    initial_instance: str | None = None
    previous_instance: str | None = None
    previous_counter: int | None = None
    persisted_event_delta = 0
    crawler_connected_samples = 0
    provider_successes: dict[str, int] = {}
    provider_failures: dict[str, int] = {}
    provider_stale_samples: dict[str, int] = {}
    rpc_healthy_samples = 0
    rpc_unhealthy_samples = 0
    rpc_stale_samples = 0

    async with httpx.AsyncClient(base_url=base_url, timeout=12.0) as client:
        while True:
            checked_at = datetime.now(UTC)
            sample: dict[str, Any] = {"checked_at": checked_at.isoformat()}
            try:
                health_response = await client.get("/health")
                sample["health_http_status"] = health_response.status_code
                health_body = health_response.json() if health_response.is_success else {}
                sample["health"] = health_body.get("status")
                status_response = await client.get("/status")
                sample["status_http_status"] = status_response.status_code
                status_body = status_response.json() if status_response.is_success else {}
                instance = status_body.get("instance_id")
                sample["instance_id"] = instance
                sample["crawler_state"] = status_body.get("crawler_state")
                sample["crawler_ready"] = status_body.get("crawler_ready") is True
                sample["persisted_event_count"] = status_body.get(
                    "crawler_persisted_token_event_count"
                )
                sample["live_enabled"] = status_body.get("live_enabled")
                sample["paused"] = status_body.get("paused")
                if initial_instance is None:
                    initial_instance = instance
                if previous_instance is not None and instance != previous_instance:
                    restarts += 1
                    previous_counter = None
                if (
                    instance == previous_instance
                    and isinstance(sample["persisted_event_count"], int)
                    and previous_counter is not None
                ):
                    persisted_event_delta += max(
                        0, sample["persisted_event_count"] - previous_counter
                    )
                if isinstance(sample["persisted_event_count"], int):
                    previous_counter = sample["persisted_event_count"]
                previous_instance = instance
                if sample["crawler_ready"]:
                    crawler_connected_samples += 1

                provider_response = await client.get("/providers/health", headers=headers)
                sample["provider_health_http_status"] = provider_response.status_code
                provider_body = provider_response.json() if provider_response.is_success else {}
                providers = provider_body.get("providers") or []
                if isinstance(providers, dict):
                    providers = [dict(value or {}, name=name) for name, value in providers.items()]
                sample["providers"] = {}
                for provider in providers:
                    if not isinstance(provider, dict):
                        continue
                    name = str(provider.get("name") or "unknown")
                    healthy = provider.get("healthy")
                    sample["providers"][name] = {
                        "configured": provider.get("configured"),
                        "healthy": healthy,
                        "health_state": provider.get("health_state"),
                        "stale": provider.get("stale") is True,
                        "last_success_age_seconds": provider.get("last_success_age_seconds"),
                        "last_success_at": provider.get("last_success_at"),
                        "last_error_type": provider.get("last_error_type"),
                    }
                    if healthy is True:
                        provider_successes[name] = provider_successes.get(name, 0) + 1
                    elif healthy is False:
                        provider_failures[name] = provider_failures.get(name, 0) + 1
                    if provider.get("stale") is True:
                        provider_stale_samples[name] = provider_stale_samples.get(name, 0) + 1
                rpc_response = await client.get("/rpc/health", headers=headers)
                sample["rpc_health_http_status"] = rpc_response.status_code
                rpc_body = rpc_response.json() if rpc_response.is_success else {}
                rpc_providers = rpc_body.get("providers") or []
                sample["rpc_configured"] = rpc_body.get("configured") is True
                sample["rpc_providers"] = [
                    {
                        "provider": item.get("provider"),
                        "healthy": item.get("healthy"),
                        "health_state": item.get("health_state"),
                        "stale": item.get("stale") is True,
                        "last_success_age_seconds": item.get("last_success_age_seconds"),
                        "latency_ms": item.get("latency_ms"),
                        "consecutive_failures": item.get("consecutive_failures"),
                    }
                    for item in rpc_providers
                    if isinstance(item, dict)
                ]
                rpc_healthy = sample["rpc_configured"] and any(
                    item.get("healthy") is True for item in sample["rpc_providers"]
                )
                if rpc_healthy:
                    rpc_healthy_samples += 1
                else:
                    rpc_unhealthy_samples += 1
                if any(item.get("stale") is True for item in sample["rpc_providers"]):
                    rpc_stale_samples += 1
                sample["sample_healthy"] = bool(
                    sample.get("health") == "ok"
                    and status_response.is_success
                    and provider_response.is_success
                    and rpc_response.is_success
                    and sample.get("crawler_ready") is True
                    and rpc_healthy
                    and sample.get("live_enabled") is False
                    and sample.get("paused") is True
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                sample["sample_healthy"] = False
                sample["error_type"] = type(exc).__name__
            if not sample.get("sample_healthy"):
                health_failures += 1
            _write_json_line(output, sample)
            samples += 1
            if asyncio.get_running_loop().time() >= finish_after:
                break
            await asyncio.sleep(interval)

    summary = {
        "started_at": start.isoformat(),
        "finished_at": datetime.now(UTC).isoformat(),
        "requested_minutes": minutes,
        "interval_seconds": interval,
        "samples": samples,
        "health_failures": health_failures,
        "observed_instance_restarts": restarts,
        "initial_instance_id": initial_instance,
        "crawler_connected_samples": crawler_connected_samples,
        "persisted_events_during_probe": persisted_event_delta,
        "rpc_healthy_samples": rpc_healthy_samples,
        "rpc_unhealthy_samples": rpc_unhealthy_samples,
        "rpc_stale_samples": rpc_stale_samples,
        "provider_healthy_samples": provider_successes,
        "provider_unhealthy_samples": provider_failures,
        "provider_stale_samples": provider_stale_samples,
        "log_path": str(output.resolve()),
    }
    summary_path = output.with_suffix(".summary.json")
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=float, default=30)
    parser.add_argument("--interval", type=float, default=60)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "outputs" / "runtime-stability-20261124.jsonl",
    )
    args = parser.parse_args()
    if args.minutes <= 0 or args.interval < 5:
        parser.error("--minutes must be positive and --interval must be at least 5 seconds")
    asyncio.run(run(args.minutes, args.interval, args.base_url, args.output))


if __name__ == "__main__":
    main()
