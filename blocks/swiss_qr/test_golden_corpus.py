from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from PIL import Image, ImageDraw
import pytest
import qrcode

from blocks.sdk.base import BlockContext, InvalidInputBlockError
from blocks.swiss_qr.handler import SwissQRBlock

BASE_SPC_LINES = [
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
    "1949.75",
    "CHF",
    "S",
    "Pia-Maria Rutschmann-Schnyder",
    "Grosse Marktgasse",
    "28",
    "9400",
    "Rorschach",
    "CH",
    "QRR",
    "210000000003139471430009017",
    "Fattura #42",
    "EPD",
]


def _make_ctx(path: Path, mime: str, time_rem: float = 40.0) -> BlockContext:
    return BlockContext(
        job_id="golden-test",
        file_uri=path.as_uri(),
        file_path=path,
        mime=mime,
        pre_extracted_text="",
        hints={},
        is_active=lambda: True,
        time_remaining=lambda: time_rem,
    )


def test_zahlteil_upper_half_crop_decodes_via_full_first(tmp_path: Path) -> None:
    img = Image.new("RGB", (1200, 900), "white")
    qr = qrcode.make("\n".join(BASE_SPC_LINES)).convert("RGB").resize((320, 320))
    # QR placed entirely in y=60..380 (<45% height of 900 -> 405), verifying full-first decoding
    img.paste(qr, (320, 60))
    out_path = tmp_path / "upper_qr.png"
    img.save(out_path)

    res = SwissQRBlock().process(_make_ctx(out_path, "image/png"))
    assert res.confidence == 1.0
    assert res.data.decode_stage == "zxing_full"
    assert res.data.iban == "CH4431999123000889012"


def test_multipage_pdf_finds_qr_on_intermediate_page(tmp_path: Path) -> None:
    cover = Image.new("RGB", (595, 842), "white")
    qr_page = Image.new("RGB", (595, 842), "white")
    qr = qrcode.make("\n".join(BASE_SPC_LINES)).convert("RGB").resize((180, 180))
    qr_page.paste(qr, (200, 560))
    ImageDraw.Draw(qr_page).text((200, 520), "Sezione di pagamento", fill="black")
    terms = Image.new("RGB", (595, 842), "white")

    pdf_path = tmp_path / "inter_page3.pdf"
    cover.save(pdf_path, "PDF", save_all=True, append_images=[cover, qr_page, terms, terms])

    res = SwissQRBlock().process(_make_ctx(pdf_path, "application/pdf"))
    assert res.confidence == 1.0
    assert res.data.amount == Decimal("1949.75")


def test_six_ig23_combined_address_k_and_leading_zero_amount_emit_warnings_not_rejections() -> None:
    lines = list(BASE_SPC_LINES)
    # Combined address type K: line2 mandatory (CAP+City), line1 optional; leave line2 empty to test warning
    lines[4] = "K"
    lines[6] = "Bahnhofstrasse 10"
    lines[7] = ""  # missing line2 -> soft compliance warning, not hard rejection
    lines[8] = "8001"  # unexpected postal_code in K -> warning
    lines[9] = ""
    # Amount with leading zeros -> normalized to 10.00 + warning
    lines[18] = "0010.00"

    bill = SwissQRBlock()._parse_spc_payload("\n".join(lines), decode_stage="zxing_full")
    assert bill.amount == Decimal("10.00")
    assert bill.creditor.address_type == "K"
    assert "CREDITOR_DEPRECATED_COMBINED_ADDRESS_K" in bill.compliance_warnings
    assert "CREDITOR_COMBINED_ADDRESS_MISSING_LINE2" in bill.compliance_warnings
    assert "CREDITOR_COMBINED_ADDRESS_UNEXPECTED_POSTAL_CITY" in bill.compliance_warnings
    assert "AMOUNT_LEADING_ZEROS" in bill.compliance_warnings


def test_zero_amount_is_valid_per_six_spec() -> None:
    lines = list(BASE_SPC_LINES)
    lines[18] = "0.00"
    bill = SwissQRBlock()._parse_spc_payload("\n".join(lines))
    assert bill.amount == Decimal("0.00")


def test_swico_s1_with_tag33_escapes_and_alternative_schemes() -> None:
    lines = list(BASE_SPC_LINES)
    lines[29] = ""
    lines.append(r"//S1/10/X.66711\/88\\24/11/260301/20/REF-1/30/106017086/32/8.1:100/33/12.50/40/2:10;0:30")
    lines.append("Name AV1: UV;UltraPay005;12345")
    lines.append("Name AV2: XY;XYService;54321")

    bill = SwissQRBlock()._parse_spc_payload("\n".join(lines))
    assert bill.swico_s1 is not None
    assert bill.swico_s1.invoice_number == r"X.66711/88\24"
    assert bill.swico_s1.invoice_date == "260301"
    assert bill.swico_s1.vat_number == "106017086"
    assert bill.swico_s1.vat_details == "8.1:100"
    assert bill.swico_s1.vat_import_tax == "12.50"
    assert bill.swico_s1.payment_conditions == "2:10;0:30"
    assert len(bill.alternative_schemes) == 2


def test_malformed_swico_s1_does_not_fail_invoice() -> None:
    lines = list(BASE_SPC_LINES)
    lines.append("//S1/10")  # truncated value -> best-effort warning only
    bill = SwissQRBlock()._parse_spc_payload("\n".join(lines))
    assert bill.iban == "CH4431999123000889012"
    assert bill.billing_info == "//S1/10"
    assert "SWICO_S1_PARSE_WARNING" in bill.compliance_warnings


def test_low_time_budget_stops_before_expensive_fallback(tmp_path: Path) -> None:
    blank = Image.new("RGB", (595, 842), "white")
    pdf_path = tmp_path / "blank_3p.pdf"
    blank.save(pdf_path, "PDF", save_all=True, append_images=[blank, blank])

    # With < 2.5s budget remaining, expensive fallback passes must be skipped cleanly
    with pytest.raises(InvalidInputBlockError) as exc_info:
        SwissQRBlock().process(_make_ctx(pdf_path, "application/pdf", time_rem=1.0))
    assert exc_info.value.code == "QR_NOT_FOUND"
