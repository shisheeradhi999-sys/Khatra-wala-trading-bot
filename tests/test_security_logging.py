import logging
import sys
from io import StringIO

from haise_hunter.security_logging import SecretRedactionFilter, configure_safe_logging


def test_log_filter_redacts_provider_and_telegram_credentials_from_urls() -> None:
    record = logging.LogRecord(
        "httpx",
        logging.INFO,
        "test.py",
        1,
        "Request %s",
        (
            "https://api.telegram.org/bot123456:telegramSecretToken/sendMessage "
            "https://mainnet.helius-rpc.com/?api-key=heliusSecretKey "
            "https://rpc.ankr.com/solana/" + "a" * 64
        ),
        None,
    )

    assert SecretRedactionFilter().filter(record) is True
    rendered = record.getMessage()

    assert "telegramSecretToken" not in rendered
    assert "heliusSecretKey" not in rendered
    assert "a" * 64 not in rendered
    assert rendered.count("[REDACTED]") == 3


def test_log_filter_redacts_configured_secrets_and_structured_credentials() -> None:
    secret = "configuredTelegramCredentialValue"
    record = logging.LogRecord(
        "haise",
        logging.INFO,
        "test.py",
        1,
        'configuration={"api_control_token": "%s", "bot_token": "anotherLongSecret"}',
        (secret,),
        None,
    )

    SecretRedactionFilter((secret,)).filter(record)
    rendered = record.getMessage()

    assert secret not in rendered
    assert "anotherLongSecret" not in rendered
    assert rendered.count("[REDACTED]") >= 2


def test_log_filter_redacts_exception_traceback_before_formatter_runs() -> None:
    secret = "configuredProviderCredentialValue"
    try:
        raise RuntimeError(f"request failed for https://provider.invalid/path/{secret}")
    except RuntimeError:
        exception_info = sys.exc_info()

    record = logging.LogRecord("haise", logging.ERROR, "test.py", 1, "provider failed", (), None)
    record.exc_info = exception_info
    SecretRedactionFilter((secret,)).filter(record)

    assert secret not in (record.exc_text or "")
    assert record.exc_info is None
    assert "RuntimeError" in (record.exc_text or "")
    assert "[REDACTED]" in (record.exc_text or "")


def test_configured_logger_redacts_secret_before_any_handler_formats_it() -> None:
    secret = "dynamicRuntimeCredentialValue"
    configure_safe_logging((secret,))
    output = StringIO()
    handler = logging.StreamHandler(output)
    logger = logging.getLogger("haise.security_logging.test")
    previous_level = logger.level
    previous_propagate = logger.propagate
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        logger.warning("provider returned credential %s", secret)
    finally:
        logger.removeHandler(handler)
        handler.close()
        logger.setLevel(previous_level)
        logger.propagate = previous_propagate

    rendered = output.getvalue()
    assert secret not in rendered
    assert "[REDACTED]" in rendered


def test_secret_redaction_preserves_uvicorn_access_formatter_arguments() -> None:
    from uvicorn.logging import AccessFormatter

    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        ("127.0.0.1:1234", "GET", "/?api-key=very-secret-key", "1.1", 200),
        None,
    )

    assert SecretRedactionFilter().filter(record) is True
    formatted = AccessFormatter().format(record)

    assert "very-secret-key" not in formatted
    assert "[REDACTED]" in formatted
    assert "200" in formatted
