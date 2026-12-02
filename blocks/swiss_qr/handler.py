from __future__ import annotations

import argparse
import logging
import math
import threading
from decimal import Decimal, InvalidOperation
from typing import Literal, Optional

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

_MOD10_TABLE = (0, 9, 4, 6, 8, 2, 7, 1, 3, 5)
_PDFIUM_LOCK = threading.Lock()
_MAX_RENDER_PIXELS = 25_000_000
_MAX_MEDIABOX_PTS = 20_000.0  # ~7 meters at 72 dpi; guards against hostile MediaBox
_DEFAULT_RENDER_SCALE = 3.47  # ~250 DPI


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


class SwissQRBillSchema(BaseModel):
    iban: str
    is_qr_iban: bool
    creditor: PartyAddress
    debtor: Optional[PartyAddress] = None
    amount: Optional[Decimal] = Field(default=None, ge=Decimal("0.00"), max_digits=12, decimal_places=2)
    currency: Literal["CHF", "EUR"]
    reference_type: Literal["QRR", "SCOR", "NON"]
    reference: str = ""
    unstructured_message: str = ""

    @model_validator(mode="after")
    def verify_swiss_standards(self) -> "SwissQRBillSchema":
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


class SwissQRBlock(BaseExtractionBlock[SwissQRBillSchema]):
    @property
    def name(self) -> str:
        return "swiss_qr_v1"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Estrazione e validazione SIX Swiss QR-Bill (SPC 0200) da PDF e immagini"

    @property
    def supported_mimes(self) -> list[str]:
        return ["application/pdf", "image/png", "image/jpeg", "image/webp"]

    @property
    def output_model(self) -> type[SwissQRBillSchema]:
        return SwissQRBillSchema

    def process(self, ctx: BlockContext) -> BlockOutput[SwissQRBillSchema]:
        images = self._load_candidate_images(str(ctx.file_path), ctx.mime)

        raw_payload: Optional[str] = None
        for img in images:
            if not ctx.is_active():
                break
            data = self._decode_qr(img)
            if data and data.startswith("SPC\n"):
                raw_payload = data
                break

        if not raw_payload:
            raise InvalidInputBlockError(
                "Nessun codice Swiss QR (header SPC) rilevato nel documento",
                code="QR_NOT_FOUND",
            )

        bill = self._parse_spc_payload(raw_payload)
        return BlockOutput(data=bill, confidence=1.0)

    def _load_candidate_images(self, file_path: str, mime: str) -> list[np.ndarray]:
        if mime == "application/pdf":
            with _PDFIUM_LOCK:
                pdf = None
                try:
                    pdf = pdfium.PdfDocument(file_path)
                    total_pages = len(pdf)
                    if total_pages == 0:
                        raise InvalidInputBlockError("PDF senza pagine", code="PDF_EMPTY")

                    page_indices = [total_pages - 1]
                    if total_pages > 1:
                        page_indices.append(0)

                    rendered: list[np.ndarray] = []
                    for idx in page_indices:
                        page = pdf[idx]
                        try:
                            w_pt, h_pt = page.get_size()
                            if w_pt <= 0 or h_pt <= 0 or w_pt > _MAX_MEDIABOX_PTS or h_pt > _MAX_MEDIABOX_PTS:
                                raise InvalidInputBlockError(
                                    "MediaBox PDF fuori dai limiti consentiti",
                                    code="PDF_MEDIABOX_TOO_LARGE",
                                )
                            scale = _DEFAULT_RENDER_SCALE
                            est_pixels = (w_pt * scale) * (h_pt * scale)
                            if est_pixels > _MAX_RENDER_PIXELS:
                                scale = math.sqrt(_MAX_RENDER_PIXELS / (w_pt * h_pt))

                            bitmap = page.render(scale=scale)
                            pil_img = bitmap.to_pil()
                            rendered.append(cv2.cvtColor(np.array(pil_img), cv2.COLOR_RGB2BGR))
                        finally:
                            page.close()
                    return rendered
                except InvalidInputBlockError:
                    raise
                except Exception as exc:
                    raise InvalidInputBlockError(f"Apertura PDF fallita: {exc}", code="PDF_OPEN_FAILED") from exc
                finally:
                    if pdf is not None:
                        pdf.close()

        img = cv2.imread(file_path)
        if img is None:
            raise InvalidInputBlockError("Impossibile decodificare l'immagine", code="IMAGE_DECODE_FAILED")
        return [img]

    def _decode_qr(self, img: np.ndarray) -> Optional[str]:
        # Primary: zxing-cpp handles dense Swiss QR codes with central cross reliably.
        rgb = cv2.cvtColor(img, cv2.COLOR_BGR2RGB)
        for barcode in zxingcpp.read_barcodes(rgb):
            if barcode.text:
                normalized = barcode.text.replace("\r\n", "\n")
                if normalized.startswith("SPC\n"):
                    return normalized

        h, _ = img.shape[:2]
        bottom_half = rgb[int(h * 0.45) :, :]
        for barcode in zxingcpp.read_barcodes(bottom_half):
            if barcode.text:
                normalized = barcode.text.replace("\r\n", "\n")
                if normalized.startswith("SPC\n"):
                    return normalized

        # Fallback: per-call cv2.QRCodeDetector (thread-safe).
        detector = cv2.QRCodeDetector()
        data, _, _ = detector.detectAndDecode(img)
        if data:
            return data.replace("\r\n", "\n")

        data, _, _ = detector.detectAndDecode(img[int(h * 0.45) :, :])
        return data.replace("\r\n", "\n") if data else None

    def _parse_spc_payload(self, raw: str) -> SwissQRBillSchema:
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

        def parse_party(offset: int) -> Optional[PartyAddress]:
            addr_type = lines[offset].strip()
            if not addr_type:
                return None
            if addr_type not in ("S", "K"):
                raise InvalidInputBlockError("Tipo indirizzo SPC non valido", code="QR_INVALID_ADDR_TYPE")
            return PartyAddress(
                address_type=addr_type,  # type: ignore[arg-type]
                name=lines[offset + 1].strip(),
                line1=lines[offset + 2].strip(),
                line2=lines[offset + 3].strip(),
                postal_code=lines[offset + 4].strip(),
                city=lines[offset + 5].strip(),
                country=lines[offset + 6].strip(),
            )

        creditor = parse_party(4)
        if creditor is None:
            raise InvalidInputBlockError("Dati creditore mancanti nel QR", code="QR_MISSING_CREDITOR")

        amount_raw = lines[18].strip()
        amount: Optional[Decimal] = None
        if amount_raw:
            try:
                amount = Decimal(amount_raw)
            except InvalidOperation as exc:
                raise InvalidInputBlockError("Importo non numerico nel QR", code="QR_INVALID_AMOUNT") from exc

        return SwissQRBillSchema(
            iban=iban,
            is_qr_iban=compute_is_qr_iban(iban),
            creditor=creditor,
            debtor=parse_party(20),
            amount=amount,
            currency=lines[19].strip(),  # type: ignore[arg-type]
            reference_type=lines[27].strip(),  # type: ignore[arg-type]
            reference=lines[28].strip(),
            unstructured_message=lines[29].strip(),
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()
    serve_block(SwissQRBlock(), port=args.port, max_workers=1, max_concurrent_rpcs=1)
