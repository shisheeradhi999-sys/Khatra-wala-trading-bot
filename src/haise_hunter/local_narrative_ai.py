"""Optional CPU-only sentence-embedding research for narrative topic candidates.

Embeddings are descriptive nearest-prototype similarities, not probabilities,
wallet attribution, token identity, trade signals, or execution permissions.
"""

from __future__ import annotations

import hashlib
import threading
import time
from pathlib import Path
from typing import Any

MODEL_REVISION = "10dbd2f06a8baf40ad285b037edda610c1b9a57c"
MODEL_SHA256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
MODEL_ROOT = Path(__file__).resolve().parents[2] / "models" / "local_narrative"
MAX_TOKENS = 128

TOPIC_PROTOTYPES: dict[str, str] = {
    "solana": "A factual news update about Solana blockchain, SOL, or SPL tokens.",
    "memecoin": "A report about a meme coin, viral token, or community cryptocurrency launch.",
    "exchange_listing": "An official cryptocurrency exchange announcement about a token listing or delisting.",
    "regulation": "A verified legal, government, or regulatory development affecting cryptocurrency.",
    "crypto_markets": "A market report about Bitcoin, Ethereum, cryptocurrency prices, or digital asset flows.",
    "artificial_intelligence": "A technology announcement or report about artificial intelligence or machine learning.",
    "internet_culture": "A current internet culture, online community, or viral social trend report.",
    "cybersecurity": "A security incident, exploit, vulnerability, or confirmed cryptocurrency hack report.",
}

_lock = threading.RLock()
_classifier: LocalSemanticClassifier | None = None
_last_error: str | None = None


class LocalSemanticClassifier:
    def __init__(self, model_path: Path, tokenizer_path: Path) -> None:
        import numpy as np
        import onnxruntime as ort
        from tokenizers import Tokenizer

        available_bytes = None
        try:
            import psutil

            available_bytes = int(psutil.virtual_memory().available)
        except ImportError:
            pass
        if available_bytes is not None and available_bytes < 700 * 1024**2:
            raise RuntimeError("available RAM is below the 700 MiB model-load guard")
        hasher = hashlib.sha256()
        with model_path.open("rb") as model_file:
            for block in iter(lambda: model_file.read(1024 * 1024), b""):
                hasher.update(block)
        digest = hasher.hexdigest()
        if digest != MODEL_SHA256:
            raise RuntimeError("local ONNX artifact SHA-256 does not match its pinned release")

        options = ort.SessionOptions()
        options.intra_op_num_threads = 1
        options.inter_op_num_threads = 1
        options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        self.session = ort.InferenceSession(
            str(model_path),
            sess_options=options,
            providers=["CPUExecutionProvider"],
        )
        self.tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self.tokenizer.enable_truncation(MAX_TOKENS)
        self.numpy = np
        self.inputs = {item.name for item in self.session.get_inputs()}
        if not {"input_ids", "attention_mask"}.issubset(self.inputs):
            raise RuntimeError("ONNX artifact does not expose expected sentence-transformer inputs")
        self.prototypes = {
            name: self._embed(description) for name, description in TOPIC_PROTOTYPES.items()
        }
        self.inference_count = 0
        self.total_inference_ms = 0.0
        self.last_inference_ms: float | None = None
        self.available_ram_at_load = available_bytes

    def _embed(self, text: str) -> Any:
        np = self.numpy
        encoded = self.tokenizer.encode(text)
        feed: dict[str, Any] = {
            "input_ids": np.asarray([encoded.ids], dtype=np.int64),
            "attention_mask": np.asarray([encoded.attention_mask], dtype=np.int64),
        }
        if "token_type_ids" in self.inputs:
            feed["token_type_ids"] = np.asarray([encoded.type_ids], dtype=np.int64)
        outputs = self.session.run(None, feed)
        token_embeddings = np.asarray(outputs[0], dtype=np.float32)
        mask = feed["attention_mask"].astype(np.float32)[..., None]
        embedding = (token_embeddings * mask).sum(axis=1) / np.maximum(mask.sum(axis=1), 1.0)
        norm = np.linalg.norm(embedding, axis=1, keepdims=True)
        return embedding / np.maximum(norm, 1e-12)

    def classify(self, text: str) -> list[dict[str, Any]]:
        start = time.perf_counter()
        vector = self._embed(text)
        similarities = {
            topic: float((vector @ prototype.T)[0, 0])
            for topic, prototype in self.prototypes.items()
        }
        elapsed = (time.perf_counter() - start) * 1000
        self.inference_count += 1
        self.total_inference_ms += elapsed
        self.last_inference_ms = elapsed
        return [
            {
                "topic": topic,
                "cosine_similarity": round(score, 5),
                "interpretation": "nearest descriptive text prototype; not a probability or a trading signal",
                "model_revision": MODEL_REVISION,
            }
            for topic, score in sorted(
                similarities.items(), key=lambda item: item[1], reverse=True
            )[:3]
        ]


def semantic_topic_candidates(text: str) -> tuple[list[dict[str, Any]], str | None]:
    """Return nearest descriptive topic prototypes, or an honest fallback reason."""
    global _classifier, _last_error
    with _lock:
        if _classifier is None:
            if (
                not (MODEL_ROOT / "model.onnx").is_file()
                or not (MODEL_ROOT / "tokenizer.json").is_file()
            ):
                return [], "model_assets_not_installed"
            try:
                _classifier = LocalSemanticClassifier(
                    MODEL_ROOT / "model.onnx", MODEL_ROOT / "tokenizer.json"
                )
                _last_error = None
            except (ImportError, OSError, RuntimeError, ValueError) as exc:
                _last_error = type(exc).__name__
                return [], _last_error
        try:
            return _classifier.classify(text[:2400]), None
        except (OSError, RuntimeError, ValueError) as exc:
            _last_error = type(exc).__name__
            return [], _last_error


def classifier_status() -> dict[str, Any]:
    with _lock:
        installed = (MODEL_ROOT / "model.onnx").is_file() and (
            MODEL_ROOT / "tokenizer.json"
        ).is_file()
        return {
            "enabled": installed,
            "state": "loaded"
            if _classifier is not None
            else ("assets_ready_not_loaded" if installed else "assets_not_installed"),
            "model": "sentence-transformers/all-MiniLM-L6-v2 ONNX CPU",
            "model_revision": MODEL_REVISION,
            "model_sha256": MODEL_SHA256 if installed else None,
            "inference_count": _classifier.inference_count if _classifier else 0,
            "last_inference_ms": round(_classifier.last_inference_ms, 3)
            if _classifier and _classifier.last_inference_ms is not None
            else None,
            "mean_inference_ms": round(
                _classifier.total_inference_ms / _classifier.inference_count, 3
            )
            if _classifier and _classifier.inference_count
            else None,
            "available_ram_at_load_bytes": _classifier.available_ram_at_load
            if _classifier
            else None,
            "last_error_type": _last_error,
            "permissions": "CPU-only descriptive topic matching; cannot affect token identity, risk gates, strategy signals, or orders",
        }
