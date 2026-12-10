from haise_hunter import local_narrative_ai


def test_optional_local_model_reports_missing_assets_without_guessing(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setattr(local_narrative_ai, "MODEL_ROOT", tmp_path)
    monkeypatch.setattr(local_narrative_ai, "_classifier", None)
    monkeypatch.setattr(local_narrative_ai, "_last_error", None)

    candidates, error = local_narrative_ai.semantic_topic_candidates(
        "A verified Solana exchange listing announcement."
    )

    assert candidates == []
    assert error == "model_assets_not_installed"
    assert local_narrative_ai.classifier_status()["state"] == "assets_not_installed"
