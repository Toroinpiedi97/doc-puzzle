#!/usr/bin/env python3
"""Swiss QR-Bill decode quality benchmark & ablation evaluator (Piano C1).

Supports both built-in realistic degraded cases (Zahlteil crops, intermediate pages,
3600x4800 smartphone perspective photos, faded scans, rotations, low-DPI PDFs) and an
optional directory of real external PDF/image samples via --real-dir.
"""

from __future__ import annotations

import argparse
import os
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

import cv2
import numpy as np
from PIL import Image, ImageDraw, ImageFilter
import qrcode

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "blocks" / "gen"))

from blocks.sdk.base import BlockContext, BlockError  # noqa: E402
from blocks.swiss_qr.handler import SwissQRBlock  # noqa: E402

SAMPLE_SPC = "\n".join(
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
        "Eval Corpus",
        "EPD",
    ]
)


@dataclass
class EvalCase:
    name: str
    path: Path
    mime: str
    expected_iban: str | None = "CH4431999123000889012"


def make_six_qr_with_cross(px_size: int = 460) -> Image.Image:
    qr = qrcode.QRCode(
        version=None,
        error_correction=qrcode.constants.ERROR_CORRECT_M,
        box_size=8,
        border=2,
    )
    qr.add_data(SAMPLE_SPC)
    qr.make(fit=True)
    img = qr.make_image(fill_color="black", back_color="white").convert("RGB")
    img = img.resize((px_size, px_size), Image.Resampling.NEAREST)

    # Draw official SIX 7x7mm Swiss cross centered (approx 15.2% of 46mm).
    draw = ImageDraw.Draw(img)
    cross_box = int(px_size * 0.16)
    cx, cy = px_size // 2, px_size // 2
    half = cross_box // 2
    draw.rectangle([cx - half, cy - half, cx + half, cy + half], fill="black")
    arm_w = max(2, int(cross_box * 0.24))
    arm_l = max(4, int(cross_box * 0.66))
    draw.rectangle(
        [cx - arm_l // 2, cy - arm_w // 2, cx + arm_l // 2, cy + arm_w // 2], fill="white"
    )
    draw.rectangle(
        [cx - arm_w // 2, cy - arm_l // 2, cx + arm_w // 2, cy + arm_l // 2], fill="white"
    )
    return img


def make_a4_bill_image(include_title: str = "Zahlteil", dpi_scale: float = 2.0) -> Image.Image:
    w, h = int(595 * dpi_scale), int(842 * dpi_scale)
    page = Image.new("RGB", (w, h), "white")
    draw = ImageDraw.Draw(page)
    qr_px = int(130 * dpi_scale)  # ~46mm at 72pt * scale
    qr = make_six_qr_with_cross(qr_px)
    # Place QR in payment section (bottom third, middle column)
    qr_x = int(w * 0.36)
    qr_y = int(h * 0.66)
    page.paste(qr, (qr_x, qr_y))
    draw.text((int(w * 0.36), int(h * 0.61)), include_title, fill="black")
    draw.text((int(w * 0.08), int(h * 0.10)), "Invoice #2026-EVAL", fill="black")
    return page


def build_realistic_corpus(out_dir: Path) -> list[EvalCase]:
    cases: list[EvalCase] = []
    rng = np.random.default_rng(20261203)

    # 1. Clean standard A4 2-page PDF (QR on last page)
    p0 = Image.new("RGB", (595, 842), "white")
    ImageDraw.Draw(p0).text((60, 80), "Cover Page / Riepilogo", fill="black")
    p_qr = make_a4_bill_image("Zahlteil", dpi_scale=1.0)
    clean_pdf = out_dir / "01_clean_a4_2p.pdf"
    p0.save(clean_pdf, "PDF", save_all=True, append_images=[p_qr])
    cases.append(EvalCase("01_clean_a4_2p_pdf", clean_pdf, "application/pdf"))

    # 2. Cropped Zahlteil photo where QR sits in TOP HALF of image (stresses bottom-crop bug!)
    zahlteil = Image.new("RGB", (1400, 900), "white")
    qr_big = make_six_qr_with_cross(360)
    zahlteil.paste(qr_big, (380, 110))  # center-top (y=110..470 out of 900 -> cut by bottom 45%!)
    crop_path = out_dir / "02_zahlteil_cropped_top.png"
    zahlteil.save(crop_path)
    cases.append(EvalCase("02_zahlteil_cropped_top", crop_path, "image/png"))

    # 3. 5-page PDF with QR on intermediate page 3 (index 2) + terms on pages 4 & 5
    inter_pdf = out_dir / "03_multipage_qr_page3.pdf"
    p_terms = Image.new("RGB", (595, 842), "white")
    ImageDraw.Draw(p_terms).text((50, 80), "Allgemeine Geschaeftsbedingungen / T&C", fill="black")
    p0.save(inter_pdf, "PDF", save_all=True, append_images=[p0, make_a4_bill_image("Sezione di pagamento", 1.0), p_terms, p_terms])
    cases.append(EvalCase("03_multipage_qr_page3", inter_pdf, "application/pdf"))

    # 4. Smartphone 12MP perspective + uneven lighting + JPEG Q45 (full A4 inside frame)
    a4_hi = make_a4_bill_image("Section paiement", dpi_scale=3.0)
    canvas = Image.new("RGB", (3000, 4000), (195, 190, 182))
    a4_small = a4_hi.resize((2200, 3100), Image.Resampling.BILINEAR)
    canvas.paste(a4_small, (380, 420))
    arr = np.array(canvas, dtype=np.float32)
    # Apply perspective warp (slight tilt)
    src = np.float32([[380, 420], [2580, 420], [2580, 3520], [380, 3520]])
    dst = np.float32([[440, 480], [2530, 390], [2610, 3490], [340, 3580]])
    mat = cv2.getPerspectiveTransform(src, dst)
    warped = cv2.warpPerspective(arr, mat, (3000, 4000), borderValue=(195, 190, 182))
    # Smooth shadow gradient across width/height
    grad = np.linspace(0.55, 1.0, 3000, dtype=np.float32)[None, :, None]
    warped = np.clip(warped * grad, 0, 255).astype(np.uint8)
    photo_path = out_dir / "04_smartphone_12mp_persp.jpg"
    cv2.imwrite(str(photo_path), warped, [cv2.IMWRITE_JPEG_QUALITY, 45])
    cases.append(EvalCase("04_smartphone_12mp_persp", photo_path, "image/jpeg"))

    # 5. Rotated 90° and 180° scans
    rot90 = make_a4_bill_image("Zahlteil", dpi_scale=1.6).rotate(90, expand=True)
    rot90_path = out_dir / "05_rotated_90.png"
    rot90.save(rot90_path)
    cases.append(EvalCase("05_rotated_90", rot90_path, "image/png"))

    rot180 = make_a4_bill_image("Zahlteil", dpi_scale=1.6).rotate(180, expand=True)
    rot180_path = out_dir / "06_rotated_180.png"
    rot180.save(rot180_path)
    cases.append(EvalCase("06_rotated_180", rot180_path, "image/png"))

    # 6. Severe uneven shadow + low contrast + slight blur
    faded = make_a4_bill_image("Zahlteil", dpi_scale=1.8).filter(ImageFilter.GaussianBlur(radius=1.1))
    f_arr = np.array(faded, dtype=np.float32)
    shadow = np.linspace(0.28, 0.92, f_arr.shape[1], dtype=np.float32)[None, :, None]
    f_arr = np.clip(f_arr * shadow + 25.0, 0, 255).astype(np.uint8)
    faded_path = out_dir / "07_low_contrast_blur.jpg"
    Image.fromarray(f_arr).save(faded_path, quality=60)
    cases.append(EvalCase("07_low_contrast_blur", faded_path, "image/jpeg"))

    # 7. Salt & pepper / scanner grain
    noisy = np.array(make_a4_bill_image("Zahlteil", dpi_scale=1.6), dtype=np.int16)
    noise = rng.normal(0, 24, size=noisy.shape).astype(np.int16)
    noisy = np.clip(noisy + noise, 0, 255).astype(np.uint8)
    noisy_path = out_dir / "08_scanner_grain.png"
    Image.fromarray(noisy).save(noisy_path)
    cases.append(EvalCase("08_scanner_grain", noisy_path, "image/png"))

    # 8. Low-res 150-DPI scanned PDF with slight defocus
    scan_a4 = make_a4_bill_image("Zahlteil", dpi_scale=1.4).filter(
        ImageFilter.GaussianBlur(radius=0.8)
    )
    lowres_img = scan_a4.resize((720, 1020), Image.Resampling.BILINEAR)
    lowres_pdf = out_dir / "09_lowres_scanned.pdf"
    lowres_img.save(lowres_pdf, "PDF")
    cases.append(EvalCase("09_lowres_scanned_pdf", lowres_pdf, "application/pdf"))

    return cases


def load_real_dir(real_dir: Path) -> list[EvalCase]:
    mime_map = {
        ".pdf": "application/pdf",
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
    }
    cases: list[EvalCase] = []
    for p in sorted(real_dir.rglob("*")):
        if p.is_file() and p.suffix.lower() in mime_map:
            cases.append(EvalCase(f"real:{p.name}", p, mime_map[p.suffix.lower()], expected_iban=None))
    return cases


def run_eval(cases: list[EvalCase]) -> tuple[int, int, list[float]]:
    blk = SwissQRBlock()
    ok_count = 0
    latencies: list[float] = []

    print(f"{'CASE':<30} {'STATUS':<8} {'MS':>8}  {'STAGE / ERROR'}")
    print("-" * 76)
    for idx, c in enumerate(cases):
        ctx = BlockContext(
            job_id=f"eval-{idx}",
            file_uri=c.path.as_uri(),
            file_path=c.path,
            mime=c.mime,
            pre_extracted_text="",
            hints={},
            is_active=lambda: True,
        )
        t0 = time.perf_counter()
        try:
            out = blk.process(ctx)
            ms = (time.perf_counter() - t0) * 1000.0
            latencies.append(ms)
            if c.expected_iban and out.data.iban != c.expected_iban:
                print(f"{c.name:<30} {'MISMATCH':<8} {ms:8.1f}  iban={out.data.iban}")
                continue
            ok_count += 1
            stage = getattr(out.data, "decode_stage", "") or "fast"
            print(f"{c.name:<30} {'OK':<8} {ms:8.1f}  stage={stage} conf={out.confidence}")
        except BlockError as exc:
            ms = (time.perf_counter() - t0) * 1000.0
            latencies.append(ms)
            print(f"{c.name:<30} {'FAIL':<8} {ms:8.1f}  {exc.code}: {exc.message}")

    total = len(cases)
    rate = (ok_count / total * 100.0) if total else 0.0
    p50 = statistics.median(latencies) if latencies else 0.0
    p95 = max(latencies) if len(latencies) < 20 else statistics.quantiles(latencies, n=20)[-1]
    print("-" * 76)
    print(f"Decode rate: {ok_count}/{total} ({rate:.1f}%) | p50={p50:.1f} ms | p95={p95:.1f} ms")
    return ok_count, total, latencies


def main() -> int:
    parser = argparse.ArgumentParser(description="Evaluate SwissQRBlock decode rate & latency.")
    parser.add_argument("--real-dir", type=Path, default=None, help="Optional folder of real PDF/image bills")
    parser.add_argument("--min-rate", type=float, default=0.0, help="Fail if decode rate %% is below threshold")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="dp-eval-qr-") as tmp:
        cases = build_realistic_corpus(Path(tmp))
        if args.real_dir and args.real_dir.exists():
            cases.extend(load_real_dir(args.real_dir))
        ok_count, total, _ = run_eval(cases)
        rate = (ok_count / total * 100.0) if total else 0.0
        if rate < args.min_rate:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
