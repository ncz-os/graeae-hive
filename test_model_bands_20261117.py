import json
from pathlib import Path

import pytest

from hive.core.model_bands import ModelBands


@pytest.fixture
def bands(monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(Path("tests/fixtures/model-strength-20261117.json").resolve()))
    return ModelBands()


@pytest.mark.parametrize(
    "model,band",
    [
        ("qwen38", "S2"),
        ("Qwen3.8-27B", "S2"),
        ("tydeus-coder", "S2"),
        ("muse-spark-1.3-contributor", "S2"),
        ("gemini-3.6-flash", "S2"),
        ("deepseek-flash", "S1"),
        ("gemini-4-argon", "S1"),
        ("muse-wonder", "S1"),
        ("mimo-v2.6-pro", "S3"),
        ("mimo-v2.6-flash", "S3"),
        ("MiniMax-M3", "S3"),
        ("unknown-model", "S4"),
    ],
)
def test_real_scores(bands, model, band):
    assert bands.band(model) == band


def test_override_and_equivalence(bands, monkeypatch, tmp_path):
    path = tmp_path / "bands.json"
    path.write_text(json.dumps({"tydeus-coder": "S1", "equivalent": [["qwen38", "new-model"]]}))
    monkeypatch.setenv("HIVE_MODEL_BANDS_FILE", str(path))
    bands = ModelBands()
    assert bands.band("Qwen3.8-27B") == bands.band("new-model") == "S1"


def test_edges(bands, monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_BAND_EDGES", "[0.9, 0.8, 0.7]")
    assert ModelBands().band("qwen38") == "S3"
