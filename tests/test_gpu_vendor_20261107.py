"""Characterisation: `gpu_vendor` (FB899).

The vendor of the first GPU a watcher reported, from the five known names, or
`"unknown"` when the list says nothing and `None` when there is no list.
"""

from __future__ import annotations

import pytest

from hive.cp.host_caps import gpu_vendor


@pytest.mark.parametrize(
    ("entry", "vendor"),
    [
        ({"vendor": "NVIDIA", "model": "H100"}, "nvidia"),
        ({"vendor": "AMD", "model": "MI300"}, "amd"),
        ({"vendor": "Intel", "model": "Arc A770"}, "intel"),
        ({"vendor": "Apple", "model": "M3 Max"}, "apple"),
        ({"vendor": "Qualcomm", "model": "Adreno"}, "qualcomm"),
        ("nvidia geforce rtx 4090", "nvidia"),
        ("AMD Radeon RX 7900", "amd"),
        ("intel arc", "intel"),
    ],
)
def test_a_known_vendor_is_detected(entry, vendor):
    assert gpu_vendor([entry]) == vendor


def test_matching_is_case_insensitive():
    assert gpu_vendor([{"vendor": "nViDiA"}]) == "nvidia"
    assert gpu_vendor(["QUALCOMM Adreno"]) == "qualcomm"


def test_the_first_entry_decides():
    assert gpu_vendor([{"vendor": "Intel"}, {"vendor": "NVIDIA"}]) == "intel"
    assert gpu_vendor([{"vendor": "NVIDIA"}, {"vendor": "AMD"}]) == "nvidia"


def test_the_table_order_decides_a_mixed_entry():
    mixed = {"vendor": "AMD", "model": "NVIDIA-compatible"}
    assert gpu_vendor([mixed]) == "nvidia"
    assert gpu_vendor([{"vendor": "AMD", "model": "Radeon"}]) == "amd"
    assert gpu_vendor([{"vendor": "Intel", "driver": "apple-ish"}]) == "intel"


def test_only_the_entry_values_are_inspected():
    assert gpu_vendor([{"nvidia": {"model": "H100"}}]) == "unknown"
    assert gpu_vendor([{"model": "H100", "note": "nvidia"}]) == "nvidia"


@pytest.mark.parametrize(
    "entry",
    [{"vendor": "Matrox"}, {"model": "some card"}, {}, "generic vga", 42, None],
)
def test_an_unrecognised_entry_is_unknown(entry):
    assert gpu_vendor([entry]) == "unknown"


@pytest.mark.parametrize("gpus", [[], None, "", "nvidia", {}, ("nvidia",), 0, False])
def test_no_list_is_none(gpus):
    assert gpu_vendor(gpus) is None


def test_the_result_is_always_a_string_or_none():
    for gpus in ([], None, [{"vendor": "NVIDIA"}], [{"vendor": "Matrox"}]):
        result = gpu_vendor(gpus)
        assert result is None or isinstance(result, str)


def test_a_known_vendor_is_lowercased():
    assert gpu_vendor([{"vendor": "NVIDIA"}]) == "nvidia"
    assert gpu_vendor([{"vendor": "NVIDIA"}]).islower()


def test_values_are_joined_with_spaces_before_matching():
    assert gpu_vendor([{"a": "nvidia", "b": "h100"}]) == "nvidia"
    # the space between the joined values breaks a vendor split across them
    assert gpu_vendor([{"a": "nvi", "b": "dia"}]) == "unknown"


def test_the_result_never_raises():
    for gpus in ([{"vendor": "NVIDIA"}], [None], [[]], [{}], "x", 3):
        assert gpu_vendor(gpus) in {"nvidia", "amd", "intel", "apple", "qualcomm", "unknown", None}
