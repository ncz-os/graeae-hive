import json

from hive import _fastjson


def test_install_keeps_stdlib_semantics(monkeypatch):
    stdlib = json.loads
    try:
        _fastjson._INSTALLED = False
        _fastjson.install()
        assert json.loads('{"a":[1,2,{"b":null}]}') == {"a": [1, 2, {"b": None}]}
        assert json.loads(b'{"x":1}') == {"x": 1}
        # inputs orjson rejects but the stdlib accepts must still parse
        assert json.loads("NaN") != json.loads("NaN")  # NaN
        assert json.loads("Infinity") == float("inf")
        # kwargs route straight to the stdlib
        assert json.loads("[1.5]", parse_float=str) == ["1.5"]
        # errors stay ValueError (JSONDecodeError)
        try:
            json.loads("{not json")
        except ValueError:
            pass
        else:
            raise AssertionError("expected ValueError")
    finally:
        json.loads = stdlib
        _fastjson._INSTALLED = False


def test_disabled_by_env(monkeypatch):
    monkeypatch.setenv("HIVE_FASTJSON", "0")
    _fastjson._INSTALLED = False
    assert _fastjson.install() is False
