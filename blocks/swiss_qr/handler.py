from __future__ import annotations

import logging
import math
import re
import threading
from decimal import Decimal, InvalidOperation
from typing import Literal

import cv2
import numpy as np
import pypdfium2 as pdfium
import zxingcpp
from pydantic import BaseModel, Field, model_validator

from blocks.sdk.base import (
    BaseExtractionBlock,
    BlockContext,
    BlockOutput,
    InvalidInputBlockError,
)
from blocks.sdk.server import serve_block

logger = logging.getLogger("puzzle.swiss_qr")

_MOD10_TABLE = (0, 9, 4, 6, 8, 2, 7, 1, 3, 5)
_PDFIUM_LOCK = threading.Lock()
_MAX_RENDER_PIXELS = 25_000_000
_MAX_MEDIABOX_PTS = 20_000.0  # ~7 meters at 72 dpi; guards against hostile MediaBox
_DEFAULT_RENDER_SCALE = 3.47  # ~250 DPI
_HIGH_DPI_SCALE = 5.28  # ~380 DPI
_MAX_SCAN_PAGES = 10
_MIN_BUDGET_SECONDS = 2.5

_PAYMENT_PART_KEYWORDS = (
    "zahlteil",
    "section paiement",
    "sezione di pagamento",
    "payment part",
    "part da pajament",
)


def validate_iban_mod97(iban: str) -> bool:
    cleaned = iban.replace(" ", "").upper()
    if len(cleaned) != 21 or not (cleaned.startswith("CH") or cleaned.startswith("LI")):
        return False
    if not cleaned[2:4].isdigit():
        return False
    rearranged = cleaned[4:] + cleaned[:4]
    numeric = "".join(str(ord(c) - 55) if c.isalpha() else c for c in rearranged)
    return numeric.isdigit() and int(numeric) % 97 == 1


def validate_qrr_mod10(ref: str) -> bool:
    digits = ref.replace(" ", "")
    if len(digits) != 27 or not digits.isdigit():
        return False
    carry = 0
    for ch in digits[:-1]:
        carry = _MOD10_TABLE[(carry + int(ch)) % 10]
    expected_check = (10 - carry) % 10
    return expected_check == int(digits[-1])


def validate_scor_iso11649(ref: str) -> bool:
    cleaned = ref.replace(" ", "").upper()
    if len(cleaned) < 5 or len(cleaned) > 25 or not cleaned.startswith("RF"):
        return False
    if not cleaned[2:4].isdigit() or not cleaned[4:].isalnum():
        return False
    rearranged = cleaned[4:] + cleaned[:4]
    numeric = "".join(str(ord(c) - 55) if c.isalpha() else c for c in rearranged)
    return numeric.isdigit() and int(numeric) % 97 == 1


def compute_is_qr_iban(iban: str) -> bool:
    cleaned = iban.replace(" ", "").upper()
    if len(cleaned) != 21 or not cleaned[4:9].isdigit():
        return False
    iid = int(cleaned[4:9])
    return 30000 <= iid <= 31999


class PartyAddress(BaseModel):
    address_type: Literal["S", "K"]
    name: str = Field(min_length=1, max_length=70)
    line1: str = Field(default="", max_length=70)
    line2: str = Field(default="", max_length=70)
    postal_code: str = Field(default="", max_length=16)
    city: str = Field(default="", max_length=35)
    country: str = Field(pattern=r"^[A-Z]{2}$")


class SwicoS1BillingInfo(BaseModel):
    invoice_number: str = ""
    invoice_date: str = ""
    customer_ref: str = ""
    vat_number: str = ""
    vat_date: str = ""
    vat_details: str = ""
    vat_import_tax: str = ""
    payment_conditions: str = ""
    raw: str = ""


def parse_swico_s1(raw_billing: str) -> tuple[SwicoS1BillingInfo | None, bool]:
    """Best-effort Swico S1 parser supporting tags 10,11,20,30,31,32,33,40 and \\/ / \\\\ escapes."""
    text = raw_billing.strip()
    if not text.startswith("//S1/"):
        return None, False

    body = text[5:]
    # Tokenize keeping escaped sequences (\/ and \\) intact inside tag values.
    parts: list[str] = []
    buf: list[str] = []
    i = 0
    while i < len(body):
        ch = body[i]
        if ch == "\\" and i + 1 < len(body) and body[i + 1] in ("/", "\\"):
            buf.append(body[i + 1])
            i += 2
            continue
        if ch == "/":
            parts.append("".join(buf))
            buf.clear()
            i += 1
            continue
        buf.append(ch)
        i += 1
    parts.append("".join(buf))

    if len(parts) < 2:
        return None, True

    known_tags = {"10", "11", "20", "30", "31", "32", "33", "40"}
    fields: dict[str, str] = {}
    idx = 0
    seen_tags: set[str] = set()
    had_warning = False

    while idx < len(parts):
        tag = parts[idx].strip()
        if idx + 1 >= len(parts):
            had_warning = True
            break
        val = parts[idx + 1]
        idx += 2
        if tag in seen_tags or not tag.isdigit():
            had_warning = True
            continue
        seen_tags.add(tag)
        if tag in known_tags:
            fields[tag] = val

    if not fields:
        return None, True

    info = SwicoS1BillingInfo(
        invoice_number=fields.get("10", ""),
        invoice_date=fields.get("11", ""),
        customer_ref=fields.get("20", ""),
        vat_number=fields.get("30", ""),
        vat_date=fields.get("31", ""),
        vat_details=fields.get("32", ""),
        vat_import_tax=fields.get("33", ""),
        payment_conditions=fields.get("40", ""),
        raw=text,
    )
    return info, had_warning


class SwissQRBillSchema(BaseModel):
    iban: str
    is_qr_iban: bool
    creditor: PartyAddress
    debtor: PartyAddress | None = None
    amount: Decimal | None = Field(
        default=None, ge=Decimal("0.00"), max_digits=12, decimal_places=2
    )
    currency: Literal["CHF", "EUR"]
    reference_type: Literal["QRR", "SCOR", "NON"]
    reference: str = ""
    unstructured_message: str = ""
    billing_info: str = ""
    swico_s1: SwicoS1BillingInfo | None = None
    alternative_schemes: list[str] = Field(default_factory=list)
    compliance_warnings: list[str] = Field(default_factory=list)
    decode_stage: str = ""

    @model_validator(mode="after")
    def verify_swiss_standards(self) -> SwissQRBillSchema:
        if not validate_iban_mod97(self.iban):
            raise ValueError("Checksum IBAN Mod-97 non valido")

        expected_qr = compute_is_qr_iban(self.iban)
        if self.is_qr_iban != expected_qr:
            raise ValueError("Flag is_qr_iban incoerente con IID dell'IBAN")

        if self.is_qr_iban:
            if self.reference_type != "QRR":
                raise ValueError("Un QR-IBAN (IID 30000-31999) richiede reference_type=QRR")
            if not validate_qrr_mod10(self.reference):
                raise ValueError("Cifra di controllo QRR Mod-10 ricorsivo non valida")
        else:
            if self.reference_type == "QRR":
                raise ValueError("Riferimento QRR richiede un QR-IBAN (IID 30000-31999)")
            if self.reference_type == "SCOR" and not validate_scor_iso11649(self.reference):
                raise ValueError("Riferimento SCOR ISO 11649 (RF) non valido")
            if self.reference_type == "NON" and self.reference:
                raise ValueError("Con reference_type=NON il campo reference deve essere vuoto")

        return self


def _check_party_compliance(role: str, addr: PartyAddress, warnings: list[str]) -> None:
    if addr.address_type == "K":
        warnings.append(f"{role}_DEPRECATED_COMBINED_ADDRESS_K")
        if not addr.line2:
            warnings.append(f"{role}_COMBINED_ADDRESS_MISSING_LINE2")
        if addr.postal_code or addr.city:
            warnings.append(f"{role}_COMBINED_ADDRESS_UNEXPECTED_POSTAL_CITY")
    else:
        if not addr.postal_code or not addr.city:
            warnings.append(f"{role}_STRUCTURED_ADDRESS_INCOMPLETE")


def _extract_spc_from_barcodes(barcodes: list[zxingcpp.Barcode]) -> str | None:
    for barcode in barcodes:
        if barcode.text:
            normalized = barcode.text.replace("\r\n", "\n")
            if normalized.startswith("SPC\n"):
                return normalized
    return None


def _has_budget(ctx: BlockContext) -> bool:
    if not ctx.is_active():
        return False
    try:
        return float(ctx.time_remaining()) > _MIN_BUDGET_SECONDS
    except Exception:
        return True


class SwissQRBlock(BaseExtractionBlock[SwissQRBillSchema]):
    @property
    def name(self) -> str:
        return "swiss_qr_v1"

    @property
    def version(self) -> str:
        return "1.1.0"

    @property
    def description(self) -> str:
        return "Estrazione e validazione SIX Swiss QR-Bill IG 2.3/2.4 + Swico S1 da PDF e immagini"

    @property
    def needs_text(self) -> bool:
        return False

    @property
    def supported_mimes(self) -> list[str]:
        return ["application/pdf", "image/png", "image/jpeg", "image/webp"]

    @property
    def output_model(self) -> type[SwissQRBillSchema]:
        return SwissQRBillSchema

    def process(self, ctx: BlockContext) -> BlockOutput[SwissQRBillSchema]:
        raw_payload, decode_stage = self._find_qr_payload(ctx)
        if not raw_payload:
            raise InvalidInputBlockError(
                "Nessun codice Swiss QR (header SPC) rilevato nel documento",
                code="QR_NOT_FOUND",
            )

        bill = self._parse_spc_payload(raw_payload, decode_stage=decode_stage)
        # Confidence is deterministic (1.0) once ECC + IBAN/QRR/SCOR checksums pass.
        return BlockOutput(data=bill, confidence=1.0)

    def _find_qr_payload(self, ctx: BlockContext) -> tuple[str | None, str]:
        if ctx.mime == "application/pdf":
            return self._process_pdf(ctx)

        gray = cv2.imread(str(ctx.file_path), cv2.IMREAD_GRAYSCALE)
        if gray is None:
            raise InvalidInputBlockError("Impossibile decodificare l'immagine", code="IMAGE_DECODE_FAILED")

        raw, stage = self._decode_fast(gray)
        if raw:
            return raw, stage
        if _has_budget(ctx):
            raw, stage = self._decode_fallback_image(gray)
            if raw:
                return raw, stage
        return None, ""

    def _process_pdf(self, ctx: BlockContext) -> tuple[str | None, str]:
        rendered_pages: list[tuple[int, np.ndarray]] = []

        with _PDFIUM_LOCK:
            pdf = None
            try:
                pdf = pdfium.PdfDocument(str(ctx.file_path))
                total_pages = len(pdf)
                if total_pages == 0:
                    raise InvalidInputBlockError("PDF senza pagine", code="PDF_EMPTY")

                fast_indices = [total_pages - 1]
                if total_pages > 1:
                    fast_indices.append(0)

                # Pass 0a: Fast-path [last, 0] with Stage 0 only (0ms extra on standard bills).
                for idx in fast_indices:
                    if not ctx.is_active():
                        return None, ""
                    img = self._render_pdf_page_gray(pdf, idx)
                    rendered_pages.append((idx, img))
                    raw, stage = self._decode_fast(img)
                    if raw:
                        return raw, stage

                # Pass 0b: Intermediate pages routed by lightweight pypdfium2 payment-part text check.
                candidate_indices: list[int] = []
                if total_pages > 2 and _has_budget(ctx):
                    mid_indices = [i for i in range(total_pages - 2, 0, -1)]
                    prioritized: list[int] = []
                    others: list[int] = []
                    for idx in mid_indices:
                        if self._page_looks_like_payment_part(pdf, idx):
                            prioritized.append(idx)
                        else:
                            others.append(idx)
                    budget_slots = max(0, _MAX_SCAN_PAGES - len(fast_indices))
                    candidate_indices = (prioritized + others)[:budget_slots]

                    for idx in candidate_indices:
                        if not _has_budget(ctx):
                            return None, ""
                        img = self._render_pdf_page_gray(pdf, idx)
                        rendered_pages.append((idx, img))
                        raw, stage = self._decode_fast(img)
                        if raw:
                            return raw, stage

                # Pass 1a: Expensive zxing binarizer/denoise/upscale stages on rendered pages.
                for _, img in rendered_pages:
                    if not _has_budget(ctx):
                        return None, ""
                    raw, stage = self._decode_fallback_image(img)
                    if raw:
                        return raw, stage

                # Pass 1b: Re-render top candidate pages at ~380 DPI (for low-res PDF scans).
                for idx in (fast_indices + candidate_indices)[:3]:
                    if not _has_budget(ctx):
                        return None, ""
                    hi_img = self._render_pdf_page_gray(pdf, idx, scale=_HIGH_DPI_SCALE)
                    h = hi_img.shape[0]
                    for label, view in (
                        ("pdf_high_dpi_bottom", hi_img[int(h * 0.45) :, :]),
                        ("pdf_high_dpi_full", hi_img),
                    ):
                        found = _extract_spc_from_barcodes(
                            zxingcpp.read_barcodes(
                                view, formats=zxingcpp.BarcodeFormats(zxingcpp.BarcodeFormat.QRCode)
                            )
                        )
                        if found:
                            return found, label
                return None, ""
            except InvalidInputBlockError:
                raise
            except Exception as exc:
                raise InvalidInputBlockError(f"Apertura PDF fallita: {exc}", code="PDF_OPEN_FAILED") from exc
            finally:
                if pdf is not None:
                    pdf.close()

    def _page_looks_like_payment_part(self, pdf: pdfium.PdfDocument, idx: int) -> bool:
        try:
            page = pdf[idx]
            try:
                tp = page.get_textpage()
                try:
                    txt = tp.get_text_bounded().lower()
                finally:
                    tp.close()
                return any(kw in txt for kw in _PAYMENT_PART_KEYWORDS)
            finally:
                page.close()
        except Exception:
            return False

    def _render_pdf_page_gray(
        self, pdf: pdfium.PdfDocument, idx: int, scale: float = _DEFAULT_RENDER_SCALE
    ) -> np.ndarray:
        page = pdf[idx]
        try:
            w_pt, h_pt = page.get_size()
            if w_pt <= 0 or h_pt <= 0 or w_pt > _MAX_MEDIABOX_PTS or h_pt > _MAX_MEDIABOX_PTS:
                raise InvalidInputBlockError(
                    "MediaBox PDF fuori dai limiti consentiti",
                    code="PDF_MEDIABOX_TOO_LARGE",
                )
            est_pixels = (w_pt * scale) * (h_pt * scale)
            if est_pixels > _MAX_RENDER_PIXELS:
                scale = math.sqrt(_MAX_RENDER_PIXELS / (w_pt * h_pt))

            bitmap = page.render(scale=scale, grayscale=True)
            try:
                arr = np.asarray(bitmap.to_numpy(), dtype=np.uint8)
                return arr.copy()
            finally:
                bitmap.close()
        finally:
            page.close()

    def _decode_fast(self, gray: np.ndarray) -> tuple[str | None, str]:
        qr_fmt = zxingcpp.BarcodeFormats(zxingcpp.BarcodeFormat.QRCode)
        # Full image first (avoids cutting cropped Zahlteil where QR sits in the upper half).
        found = _extract_spc_from_barcodes(zxingcpp.read_barcodes(gray, formats=qr_fmt))
        if found:
            return found, "zxing_full"

        h = gray.shape[0]
        if h > 100:
            bottom_half = gray[int(h * 0.45) :, :]
            found = _extract_spc_from_barcodes(zxingcpp.read_barcodes(bottom_half, formats=qr_fmt))
            if found:
                return found, "zxing_crop_bottom"
        return None, ""

    def _decode_fallback_image(self, gray: np.ndarray) -> tuple[str | None, str]:
        qr_fmt = zxingcpp.BarcodeFormats(zxingcpp.BarcodeFormat.QRCode)
        h, w = gray.shape[:2]
        candidates: list[tuple[str, np.ndarray]] = [("full", gray)]
        if h > 100:
            candidates.append(("crop", gray[int(h * 0.45) :, :]))

        # Native zxing-cpp binarizers & denoiser before OpenCV fallback.
        for suffix, img in candidates:
            found = _extract_spc_from_barcodes(
                zxingcpp.read_barcodes(img, formats=qr_fmt, binarizer=zxingcpp.Binarizer.GlobalHistogram)
            )
            if found:
                return found, f"zxing_global_hist_{suffix}"

            found = _extract_spc_from_barcodes(
                zxingcpp.read_barcodes(img, formats=qr_fmt, binarizer=zxingcpp.Binarizer.FixedThreshold)
            )
            if found:
                return found, f"zxing_fixed_thresh_{suffix}"

            found = _extract_spc_from_barcodes(
                zxingcpp.read_barcodes(img, formats=qr_fmt, try_denoise=True)
            )
            if found:
                return found, f"zxing_denoise_{suffix}"

        # Upscale 2x for small low-res images where modules are < 2px wide.
        if max(h, w) < 1800:
            up = cv2.resize(gray, None, fx=2.0, fy=2.0, interpolation=cv2.INTER_CUBIC)
            found = _extract_spc_from_barcodes(zxingcpp.read_barcodes(up, formats=qr_fmt))
            if found:
                return found, "zxing_upscale_2x"

        # Final fallback: per-call cv2.QRCodeDetector (thread-safe).
        detector = cv2.QRCodeDetector()
        for suffix, img in candidates:
            data, _, _ = detector.detectAndDecode(img)
            if data:
                normalized = data.replace("\r\n", "\n")
                if normalized.startswith("SPC\n"):
                    return normalized, f"cv2_{suffix}"
        return None, ""

    def _parse_spc_payload(self, raw: str, decode_stage: str = "") -> SwissQRBillSchema:
        lines = raw.split("\n")
        if len(lines) < 31 or lines[0] != "SPC" or lines[1] != "0200":
            raise InvalidInputBlockError("Header SPC 0200 non conforme", code="QR_INVALID_SPC")

        if lines[2].strip() != "1":
            raise InvalidInputBlockError("Coding type SPC non supportato (atteso 1)", code="QR_INVALID_CODING")

        if lines[30].strip() != "EPD":
            raise InvalidInputBlockError("Trailer EPD mancante nel payload SPC", code="QR_MISSING_EPD")

        iban = lines[3].replace(" ", "").upper()
        if not validate_iban_mod97(iban):
            raise InvalidInputBlockError("IBAN nel payload QR non valido", code="QR_INVALID_IBAN")

        warnings: list[str] = []

        def parse_party(offset: int, role: str) -> PartyAddress | None:
            addr_type = lines[offset].strip()
            if not addr_type:
                return None
            if addr_type not in ("S", "K"):
                raise InvalidInputBlockError("Tipo indirizzo SPC non valido", code="QR_INVALID_ADDR_TYPE")
            party = PartyAddress(
                address_type=addr_type,  # type: ignore[arg-type]
                name=lines[offset + 1].strip(),
                line1=lines[offset + 2].strip(),
                line2=lines[offset + 3].strip(),
                postal_code=lines[offset + 4].strip(),
                city=lines[offset + 5].strip(),
                country=lines[offset + 6].strip(),
            )
            _check_party_compliance(role, party, warnings)
            return party

        creditor = parse_party(4, "CREDITOR")
        if creditor is None:
            raise InvalidInputBlockError("Dati creditore mancanti nel QR", code="QR_MISSING_CREDITOR")
        debtor = parse_party(20, "DEBTOR")

        amount_raw = lines[18].strip()
        amount: Decimal | None = None
        if amount_raw:
            if not re.fullmatch(r"\d+(?:\.\d{1,2})?", amount_raw):
                raise InvalidInputBlockError("Formato importo non valido nel QR", code="QR_INVALID_AMOUNT")
            if re.match(r"^0\d+", amount_raw):
                warnings.append("AMOUNT_LEADING_ZEROS")
            try:
                amount = Decimal(amount_raw).quantize(Decimal("0.01"))
            except InvalidOperation as exc:
                raise InvalidInputBlockError("Importo non numerico nel QR", code="QR_INVALID_AMOUNT") from exc

        unstructured_msg = lines[29].strip()
        billing_info = lines[31].strip() if len(lines) > 31 else ""
        if len(unstructured_msg) + len(billing_info) > 140:
            warnings.append("ADDITIONAL_INFO_TOO_LONG")

        swico_s1: SwicoS1BillingInfo | None = None
        if billing_info.startswith("//S1/"):
            swico_s1, swico_warn = parse_swico_s1(billing_info)
            if swico_warn:
                warnings.append("SWICO_S1_PARSE_WARNING")

        alt_schemes = [ln.strip() for ln in lines[32:34] if ln.strip()]

        return SwissQRBillSchema(
            iban=iban,
            is_qr_iban=compute_is_qr_iban(iban),
            creditor=creditor,
            debtor=debtor,
            amount=amount,
            currency=lines[19].strip(),  # type: ignore[arg-type]
            reference_type=lines[27].strip(),  # type: ignore[arg-type]
            reference=lines[28].strip(),
            unstructured_message=unstructured_msg,
            billing_info=billing_info,
            swico_s1=swico_s1,
            alternative_schemes=alt_schemes,
            compliance_warnings=warnings,
            decode_stage=decode_stage,
        )


if __name__ == "__main__":
    from blocks.sdk.server import parse_block_args

    args = parse_block_args()
    serve_block(SwissQRBlock(), port=args.port, uds_path=args.uds, max_workers=1, max_concurrent_rpcs=1)
