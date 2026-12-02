from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
import qrcode
from pydantic import ValidationError

from blocks.sdk.base import BlockContext, InvalidInputBlockError
from blocks.swiss_qr.handler import (
    SwissQRBillSchema,
    SwissQRBlock,
    validate_iban_mod97,
    validate_qrr_mod10,
    validate_scor_iso11649,
)

# Official SIX sample SPC 0200 payload (QR-IBAN + QRR)
SAMPLE_QRR_SPC = "\n".join(
    [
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
        "Order dated 18.06.2020",
        "EPD",
    ]
)

# Standard IBAN + SCOR (ISO 11649)
SAMPLE_SCOR_SPC = "\n".join(
    [
        "SPC",
        "0200",
        "1",
        "CH5800791123000889012",
        "K",
        "Robert Schneider AG",
        "Rue du Lac 1268",
        "2501 Biel",
        "",
        "",
        "CH",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "EUR",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "SCOR",
        "RF18539007547034",
        "",
        "EPD",
    ]
)


def test_checksums_official() -> None:
    assert validate_iban_mod97("CH44 3199 9123 0008 8901 2")
    assert validate_iban_mod97("CH58 0079 1123 0008 8901 2")
    assert not validate_iban_mod97("CH0031999123000889012")
    assert validate_qrr_mod10("210000000003139471430009017")
    assert not validate_qrr_mod10("210000000003139471430009018")
    assert validate_scor_iso11649("RF18539007547034")
    assert not validate_scor_iso11649("RF19539007547034")


def test_parse_official_qrr_and_scor(tmp_path: Path) -> None:
    block = SwissQRBlock()

    # Generate real PNG with QR code for QRR
    qr_img = qrcode.make(SAMPLE_QRR_SPC)
    png_path = tmp_path / "qrr.png"
    qr_img.save(png_path)

    ctx = BlockContext(
        job_id="job-1",
        file_uri=png_path.as_uri(),
        file_path=png_path,
        mime="image/png",
        pre_extracted_text="",
        hints={},
        is_active=lambda: True,
    )
    out = block.process(ctx)
    assert out.confidence == 1.0
    assert out.data.iban == "CH4431999123000889012"
    assert out.data.is_qr_iban is True
    assert out.data.amount == Decimal("1949.75")
    assert out.data.currency == "CHF"
    assert out.data.reference_type == "QRR"
    assert out.data.creditor.address_type == "S"

    # SCOR without amount and with address_type K
    scor_img = qrcode.make(SAMPLE_SCOR_SPC)
    scor_path = tmp_path / "scor.png"
    scor_img.save(scor_path)

    out_scor = block.process(
        BlockContext(
            job_id="job-2",
            file_uri=scor_path.as_uri(),
            file_path=scor_path,
            mime="image/png",
            pre_extracted_text="",
            hints={},
            is_active=lambda: True,
        )
    )
    assert out_scor.data.is_qr_iban is False
    assert out_scor.data.amount is None
    assert out_scor.data.reference_type == "SCOR"
    assert out_scor.data.creditor.address_type == "K"


def test_serialization_json_schema_uses_string_for_decimal() -> None:
    schema = SwissQRBillSchema.model_json_schema(mode="serialization")
    amount_schema = schema["properties"]["amount"]
    # In serialization mode, Decimal serializes to string (not number|string)
    assert "number" not in str(amount_schema)
    assert "string" in str(amount_schema)


def test_rejects_invalid_spc_variants(tmp_path: Path) -> None:
    block = SwissQRBlock()

    # Missing EPD trailer
    bad_epd = SAMPLE_QRR_SPC.replace("\nEPD", "\nBAD")
    with pytest.raises(InvalidInputBlockError) as exc:
        block._parse_spc_payload(bad_epd)
    assert exc.value.code == "QR_MISSING_EPD"

    # QR-IBAN combined with NON instead of QRR -> Pydantic ValidationError
    bad_combo = SAMPLE_QRR_SPC.replace("QRR\n210000000003139471430009017", "NON\n")
    with pytest.raises(ValidationError):
        block._parse_spc_payload(bad_combo)

    # Image without QR -> QR_NOT_FOUND
    blank = qrcode.make("NOT_SWISS_QR")
    blank_path = tmp_path / "other.png"
    blank.save(blank_path)
    with pytest.raises(InvalidInputBlockError) as exc2:
        block.process(
            BlockContext(
                job_id="job-3",
                file_uri=blank_path.as_uri(),
                file_path=blank_path,
                mime="image/png",
                pre_extracted_text="",
                hints={},
                is_active=lambda: True,
            )
        )
    assert exc2.value.code == "QR_NOT_FOUND"


def test_multipage_pdf_renders_lazily_and_skips_page_zero(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from PIL import Image

    # Build a 2-page PDF: page 0 blank, page 1 (last page) has Swiss QR in bottom half
    page0 = Image.new("RGB", (595, 842), "white")
    page1 = Image.new("RGB", (595, 842), "white")
    qr_pil = qrcode.make(SAMPLE_QRR_SPC).convert("RGB").resize((240, 240))
    page1.paste(qr_pil, (180, 520))

    pdf_path = tmp_path / "multipage.pdf"
    page0.save(pdf_path, "PDF", save_all=True, append_images=[page1])

    block = SwissQRBlock()
    rendered_pages: list[int] = []
    orig_render = block._render_pdf_page_gray

    def spy_render(pdf, idx: int):
        rendered_pages.append(idx)
        return orig_render(pdf, idx)

    monkeypatch.setattr(block, "_render_pdf_page_gray", spy_render)

    out = block.process(
        BlockContext(
            job_id="job-pdf-lazy",
            file_uri=pdf_path.as_uri(),
            file_path=pdf_path,
            mime="application/pdf",
            pre_extracted_text="",
            hints={},
            is_active=lambda: True,
        )
    )
    assert out.data.iban == "CH4431999123000889012"
    assert out.data.amount == Decimal("1949.75")
    # Only the last page (index 1) should have been rendered; page 0 was skipped!
    assert rendered_pages == [1]
    assert block.needs_text is False

