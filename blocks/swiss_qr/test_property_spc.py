from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from blocks.sdk.base import InvalidInputBlockError
from blocks.swiss_qr.handler import (
    _MOD10_TABLE,
    SwissQRBlock,
    validate_iban_mod97,
    validate_qrr_mod10,
    validate_scor_iso11649,
)

# Register deterministic CI profile as well as crisp local profile.
settings.register_profile("ci", derandomize=True, max_examples=100, deadline=None)


def _compute_iban_from_bban(country: str, bban: str) -> str:
    rearranged = f"{bban}{country}00"
    numeric = "".join(str(ord(c) - 55) if c.isalpha() else c for c in rearranged)
    check = 98 - (int(numeric) % 97)
    return f"{country}{check:02d}{bban}"


def _compute_qrr_from_26_digits(prefix26: str) -> str:
    carry = 0
    for ch in prefix26:
        carry = _MOD10_TABLE[(carry + int(ch)) % 10]
    check = (10 - carry) % 10
    return f"{prefix26}{check}"


def _compute_scor_from_ref(ref_body: str) -> str:
    rearranged = f"{ref_body}RF00"
    numeric = "".join(str(ord(c) - 55) if c.isalpha() else c for c in rearranged)
    check = 98 - (int(numeric) % 97)
    return f"RF{check:02d}{ref_body}"


@given(
    country=st.sampled_from(["CH", "LI"]),
    digits=st.text(alphabet="0123456789", min_size=17, max_size=17),
    mut_idx=st.integers(min_value=0, max_value=20),
    mut_delta=st.integers(min_value=1, max_value=9),
)
def test_iban_mod97_roundtrip_and_single_digit_mutation_detection(
    country: str, digits: str, mut_idx: int, mut_delta: int
) -> None:
    iban = _compute_iban_from_bban(country, digits)
    assert validate_iban_mod97(iban)

    # Single-digit mutation in the numeric portion must always fail Mod-97.
    if iban[mut_idx].isdigit():
        chars = list(iban)
        chars[mut_idx] = str((int(chars[mut_idx]) + mut_delta) % 10)
        assert not validate_iban_mod97("".join(chars))


@given(
    prefix26=st.text(alphabet="0123456789", min_size=26, max_size=26),
    mut_idx=st.integers(min_value=0, max_value=26),
    mut_delta=st.integers(min_value=1, max_value=9),
)
def test_qrr_mod10_roundtrip_and_single_digit_error_detection(
    prefix26: str, mut_idx: int, mut_delta: int
) -> None:
    qrr = _compute_qrr_from_26_digits(prefix26)
    assert validate_qrr_mod10(qrr)

    chars = list(qrr)
    chars[mut_idx] = str((int(chars[mut_idx]) + mut_delta) % 10)
    assert not validate_qrr_mod10("".join(chars))


@given(
    body=st.text(alphabet="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ", min_size=1, max_size=21),
    mut_idx=st.integers(min_value=2, max_value=24),
    mut_delta=st.integers(min_value=1, max_value=9),
)
def test_scor_iso11649_roundtrip_and_digit_mutation_detection(
    body: str, mut_idx: int, mut_delta: int
) -> None:
    scor = _compute_scor_from_ref(body)
    assert validate_scor_iso11649(scor)

    idx = mut_idx % len(scor)
    if idx >= 2 and scor[idx].isdigit():
        chars = list(scor)
        chars[idx] = str((int(chars[idx]) + mut_delta) % 10)
        assert not validate_scor_iso11649("".join(chars))


@given(payload=st.text(min_size=0, max_size=600))
def test_spc_parser_never_crashes_on_arbitrary_payloads(payload: str) -> None:
    blk = SwissQRBlock()
    try:
        blk._parse_spc_payload(payload)
    except (InvalidInputBlockError, ValidationError):
        pass


@given(s1=st.text(min_size=0, max_size=140))
def test_swico_s1_line_never_crashes_parser(s1: str) -> None:
    lines = [
        "SPC",
        "0200",
        "1",
        "CH4431999123000889012",
        "S",
        "Robert Schneider AG",
        "Rue du Lac",
        "1268",
        "2501",
        "Biel",
        "CH",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "10.00",
        "CHF",
        "S",
        "Pia",
        "Strasse",
        "1",
        "9400",
        "Rorschach",
        "CH",
        "QRR",
        "210000000003139471430009017",
        "Msg",
        "EPD",
        f"//S1/{s1.replace(chr(10), ' ')}",
    ]
    bill = SwissQRBlock()._parse_spc_payload("\n".join(lines))
    assert bill.iban == "CH4431999123000889012"
