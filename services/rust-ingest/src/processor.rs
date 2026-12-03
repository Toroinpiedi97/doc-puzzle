use crate::errors::IngestError;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

const ALLOWED_MIMES: &[&str] = &["application/pdf", "image/png", "image/jpeg", "image/webp"];

#[derive(Debug, Clone)]
pub struct InspectionLimits {
    pub max_bytes: u64,
    pub max_pages: u32,
    pub max_pixels: u64,
    pub max_text_bytes: usize,
    pub skip_text_extraction: bool,
}

impl Default for InspectionLimits {
    fn default() -> Self {
        Self {
            max_bytes: 25 * 1024 * 1024,
            max_pages: 100,
            max_pixels: 50_000_000,
            max_text_bytes: 512 * 1024,
            skip_text_extraction: false,
        }
    }
}

#[derive(Debug)]
pub struct InspectionResult {
    pub sha256: String,
    pub mime: String,
    pub extracted_text: String,
    pub text_truncated: bool,
    pub requires_ocr: bool,
    pub page_count: u32,
    pub image_width: u32,
    pub image_height: u32,
}

pub fn inspect_file(path: &Path, limits: &InspectionLimits) -> Result<InspectionResult, IngestError> {
    let file = File::open(path)?;
    let size = file.metadata()?.len();

    if size == 0 || size > limits.max_bytes {
        return Err(IngestError::SizeViolation {
            size,
            limit: limits.max_bytes,
        });
    }

    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut hasher = Sha256::new();
    let mut header_buf = [0u8; 8192];

    // Loop until header_buf is filled or EOF to avoid false MIME rejection on short reads.
    let mut header_len = 0usize;
    while header_len < header_buf.len() {
        let n = reader.read(&mut header_buf[header_len..])?;
        if n == 0 {
            break;
        }
        header_len += n;
    }

    let detected_mime = infer::get(&header_buf[..header_len])
        .map(|k| k.mime_type().to_string())
        .ok_or_else(|| IngestError::UnsupportedMime("sconosciuto".into()))?;

    if !ALLOWED_MIMES.contains(&detected_mime.as_str()) {
        return Err(IngestError::UnsupportedMime(detected_mime));
    }

    hasher.update(&header_buf[..header_len]);
    let mut chunk = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        hasher.update(&chunk[..n]);
    }
    let sha256 = hex::encode(hasher.finalize());

    if detected_mime == "application/pdf" {
        let (page_count, extracted_text, text_truncated, requires_ocr) = inspect_pdf_safe(
            path,
            limits.max_pages,
            limits.max_text_bytes,
            limits.skip_text_extraction,
        )?;

        return Ok(InspectionResult {
            sha256,
            mime: detected_mime,
            extracted_text,
            text_truncated,
            requires_ocr,
            page_count,
            image_width: 0,
            image_height: 0,
        });
    }

    let dims = imagesize::blob_size(&header_buf[..header_len])
        .or_else(|_| imagesize::size(path))
        .map_err(|e| IngestError::UnsupportedMime(format!("header immagine non valido: {e}")))?;

    let width = u32::try_from(dims.width).unwrap_or(u32::MAX);
    let height = u32::try_from(dims.height).unwrap_or(u32::MAX);
    let pixels = (width as u64).saturating_mul(height as u64);

    if pixels == 0 || pixels > limits.max_pixels {
        return Err(IngestError::ImageTooLarge {
            width,
            height,
            pixels,
            limit: limits.max_pixels,
        });
    }

    Ok(InspectionResult {
        sha256,
        mime: detected_mime,
        extracted_text: String::new(),
        text_truncated: false,
        requires_ocr: true,
        page_count: 1,
        image_width: width,
        image_height: height,
    })
}

fn inspect_pdf_safe(
    path: &Path,
    max_pages: u32,
    max_text_bytes: usize,
    skip_text_extraction: bool,
) -> Result<(u32, String, bool, bool), IngestError> {
    let path_for_lopdf = path.to_path_buf();
    let doc_res = std::panic::catch_unwind(move || lopdf::Document::load(&path_for_lopdf));
    let doc = match doc_res {
        Ok(Ok(d)) => d,
        Ok(Err(e)) => return Err(IngestError::PdfCorrupted(e.to_string())),
        Err(_) => {
            return Err(IngestError::PdfCorrupted(
                "panic interno durante caricamento struttura PDF".into(),
            ))
        }
    };

    if doc.is_encrypted() {
        return Err(IngestError::PdfEncrypted);
    }

    let pages = doc.get_pages();
    let page_count = u32::try_from(pages.len()).unwrap_or(u32::MAX);
    if page_count == 0 {
        return Err(IngestError::PdfCorrupted("PDF privo di pagine".into()));
    }
    if page_count > max_pages {
        return Err(IngestError::TooManyPages {
            pages: page_count,
            limit: max_pages,
        });
    }

    guard_pdf_decompression(&doc)?;

    if skip_text_extraction {
        return Ok((page_count, String::new(), false, true));
    }

    let path_owned = path.to_path_buf();
    let extracted_res = std::panic::catch_unwind(move || pdf_extract::extract_text(&path_owned));

    let raw_text = match extracted_res {
        Ok(Ok(text)) => text,
        Ok(Err(err)) => return Err(IngestError::PdfCorrupted(err.to_string())),
        Err(_) => {
            return Err(IngestError::PdfCorrupted(
                "panic interno durante estrazione testo PDF".into(),
            ))
        }
    };

    let cleaned = raw_text.trim();
    let needs_ocr = cleaned.len() < 30;
    let (truncated_text, was_truncated) = truncate_utf8(cleaned, max_text_bytes);

    Ok((page_count, truncated_text, was_truncated, needs_ocr))
}

const MAX_PDF_OBJECTS: usize = 50_000;
const MAX_STREAM_DECOMPRESSED_BYTES: usize = 16 * 1024 * 1024;
const MAX_TOTAL_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

fn guard_pdf_decompression(doc: &lopdf::Document) -> Result<(), IngestError> {
    use flate2::read::{DeflateDecoder, ZlibDecoder};
    use std::io::copy;

    if doc.objects.len() > MAX_PDF_OBJECTS {
        return Err(IngestError::PdfCorrupted(format!(
            "PDF supera il limite oggetti ({} > {})",
            doc.objects.len(),
            MAX_PDF_OBJECTS
        )));
    }

    let mut total_decompressed: usize = 0;
    let mut discard = std::io::sink();

    for obj in doc.objects.values() {
        let lopdf::Object::Stream(ref stream) = obj else {
            continue;
        };
        let is_flate = match stream.dict.get(b"Filter") {
            Ok(lopdf::Object::Name(name)) => name.as_slice() == b"FlateDecode",
            Ok(lopdf::Object::Array(arr)) => arr
                .iter()
                .any(|item| matches!(item, lopdf::Object::Name(n) if n.as_slice() == b"FlateDecode")),
            _ => false,
        };
        if !is_flate || stream.content.is_empty() {
            continue;
        }

        let cap = (MAX_STREAM_DECOMPRESSED_BYTES as u64).saturating_add(1);
        let mut zlib_dec = ZlibDecoder::new(stream.content.as_slice()).take(cap);
        let stream_bytes = match copy(&mut zlib_dec, &mut discard) {
            Ok(n) => n as usize,
            Err(_) => {
                let mut raw_dec = DeflateDecoder::new(stream.content.as_slice()).take(cap);
                copy(&mut raw_dec, &mut discard).unwrap_or(0) as usize
            }
        };

        if stream_bytes > MAX_STREAM_DECOMPRESSED_BYTES {
            return Err(IngestError::PdfCorrupted(
                "Stream FlateDecode PDF supera il limite massimo di decompressione".into(),
            ));
        }
        total_decompressed = total_decompressed.saturating_add(stream_bytes);
        if total_decompressed > MAX_TOTAL_DECOMPRESSED_BYTES {
            return Err(IngestError::PdfCorrupted(
                "Decompressione totale stream PDF supera il limite consentito".into(),
            ));
        }
    }
    Ok(())
}

fn truncate_utf8(s: &str, max_bytes: usize) -> (String, bool) {
    if s.len() <= max_bytes {
        return (s.to_string(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_string(), true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::resolve_staged_file;
    use std::io::Write;
    use tempfile::TempDir;

    fn write_temp_file(dir: &Path, name: &str, data: &[u8]) -> std::path::PathBuf {
        let p = dir.join(name);
        let mut f = File::create(&p).unwrap();
        f.write_all(data).unwrap();
        p
    }

    fn minimal_png(width: u32, height: u32) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        buf.extend_from_slice(&13u32.to_be_bytes());
        buf.extend_from_slice(b"IHDR");
        buf.extend_from_slice(&width.to_be_bytes());
        buf.extend_from_slice(&height.to_be_bytes());
        buf.extend_from_slice(&[8, 2, 0, 0, 0]);
        buf.extend_from_slice(&[0u8; 4]); // dummy CRC (imagesize reads IHDR dims)
        buf
    }

    #[test]
    fn rejects_empty_and_oversized_files() {
        let dir = TempDir::new().unwrap();
        let empty = write_temp_file(dir.path(), "empty.png", b"");
        let err = inspect_file(&empty, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::SizeViolation { size: 0, .. }));

        let big = write_temp_file(dir.path(), "big.png", &[1u8; 200]);
        let limits = InspectionLimits {
            max_bytes: 100,
            ..Default::default()
        };
        let err = inspect_file(&big, &limits).unwrap_err();
        assert!(matches!(err, IngestError::SizeViolation { .. }));
    }

    #[test]
    fn accepts_valid_png_and_blocks_decompression_bomb() {
        let dir = TempDir::new().unwrap();
        let ok_png = write_temp_file(dir.path(), "ok.png", &minimal_png(800, 600));
        let res = inspect_file(&ok_png, &InspectionLimits::default()).unwrap();
        assert_eq!(res.mime, "image/png");
        assert_eq!(res.image_width, 800);
        assert_eq!(res.image_height, 600);
        assert!(res.requires_ocr);

        let bomb_png = write_temp_file(dir.path(), "bomb.png", &minimal_png(30_000, 30_000));
        let err = inspect_file(&bomb_png, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::ImageTooLarge { .. }));
    }

    #[test]
    fn rejects_zip_disguised_as_pdf() {
        let dir = TempDir::new().unwrap();
        // PK\x03\x04 ZIP header renamed to .pdf
        let fake_pdf = write_temp_file(dir.path(), "evil.pdf", b"PK\x03\x04\x14\x00\x00\x00");
        let err = inspect_file(&fake_pdf, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::UnsupportedMime(m) if m == "application/zip"));
    }

    #[test]
    fn handles_corrupted_and_truncated_pdf_without_panic() {
        let dir = TempDir::new().unwrap();
        let garbage_pdf = write_temp_file(
            dir.path(),
            "garbage.pdf",
            b"%PDF-1.7\n\xff\xfe\xfd\x00random_corrupt_bytes_without_xref",
        );
        let err = inspect_file(&garbage_pdf, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::PdfCorrupted(_)));

        let truncated_pdf = write_temp_file(dir.path(), "trunc.pdf", b"%PDF-1.4\n1 0 obj\n<<");
        let err2 = inspect_file(&truncated_pdf, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err2, IngestError::PdfCorrupted(_)));
    }

    #[test]
    fn detects_encrypted_pdf() {
        use lopdf::dictionary;

        let dir = TempDir::new().unwrap();
        let mut doc = lopdf::Document::with_version("1.5");
        let pages_id = doc.new_object_id();
        let page_id = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "MediaBox" => vec![0.into(), 0.into(), 200.into(), 200.into()],
        });
        doc.objects.insert(
            pages_id,
            lopdf::Object::Dictionary(dictionary! {
                "Type" => "Pages",
                "Kids" => vec![page_id.into()],
                "Count" => 1,
            }),
        );
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
        });
        let encrypt_id = doc.add_object(dictionary! {
            "Filter" => "Standard",
            "V" => 1,
            "R" => 2,
            "O" => lopdf::Object::string_literal(vec![0u8; 32]),
            "U" => lopdf::Object::string_literal(vec![0u8; 32]),
            "P" => -4,
        });
        doc.trailer.set("Root", catalog_id);
        doc.trailer.set("Encrypt", encrypt_id);

        let pdf_path = dir.path().join("encrypted.pdf");
        doc.save(&pdf_path).unwrap();

        let err = inspect_file(&pdf_path, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::PdfEncrypted));
    }

    #[test]
    fn blocks_path_outside_staging_and_symlink_traversal() {
        let staging = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let secret = write_temp_file(outside.path(), "secret.png", &minimal_png(10, 10));

        let canonical_staging = std::fs::canonicalize(staging.path()).unwrap();
        let uri_outside = format!("file://{}", secret.display());
        let err = resolve_staged_file(&uri_outside, &canonical_staging).unwrap_err();
        assert!(matches!(err, IngestError::PathOutsideStaging));

        #[cfg(unix)]
        {
            let link_path = staging.path().join("job-evil.bin");
            std::os::unix::fs::symlink(&secret, &link_path).unwrap();
            let uri_link = format!("file://{}", link_path.display());
            let err2 = resolve_staged_file(&uri_link, &canonical_staging).unwrap_err();
            assert!(matches!(err2, IngestError::PathOutsideStaging));
        }
    }

    #[test]
    fn skip_text_extraction_fast_path_preserves_page_limit() {
        use lopdf::dictionary;

        let dir = TempDir::new().unwrap();
        let mut doc = lopdf::Document::with_version("1.5");
        let pages_id = doc.new_object_id();
        let p1 = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        });
        let p2 = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        });
        doc.objects.insert(
            pages_id,
            lopdf::Object::Dictionary(dictionary! {
                "Type" => "Pages",
                "Kids" => vec![p1.into(), p2.into()],
                "Count" => 2,
            }),
        );
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
        });
        doc.trailer.set("Root", catalog_id);

        let pdf_path = dir.path().join("two_pages.pdf");
        doc.save(&pdf_path).unwrap();

        let limits = InspectionLimits {
            skip_text_extraction: true,
            max_pages: 10,
            ..Default::default()
        };
        let res = inspect_file(&pdf_path, &limits).unwrap();
        assert_eq!(res.page_count, 2);
        assert!(res.extracted_text.is_empty());
        assert!(res.requires_ocr);

        let strict_limits = InspectionLimits {
            skip_text_extraction: true,
            max_pages: 1,
            ..Default::default()
        };
        let err = inspect_file(&pdf_path, &strict_limits).unwrap_err();
        assert!(matches!(err, IngestError::TooManyPages { pages: 2, limit: 1 }));
    }

    #[test]
    fn blocks_flate_zip_bomb_pdf() {
        use flate2::write::ZlibEncoder;
        use flate2::Compression;
        use lopdf::dictionary;

        let dir = TempDir::new().unwrap();
        let mut doc = lopdf::Document::with_version("1.5");
        let pages_id = doc.new_object_id();

        // Compress 18 MiB of zeroes (> 16 MiB stream decompression cap) into ~18 KiB compressed stream
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::best());
        let chunk = vec![b'0'; 1024 * 1024];
        for _ in 0..18 {
            enc.write_all(&chunk).unwrap();
        }
        let compressed = enc.finish().unwrap();

        let stream_obj = lopdf::Stream::new(
            dictionary! { "Filter" => "FlateDecode" },
            compressed,
        );
        let stream_id = doc.add_object(stream_obj);
        let page_id = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
            "Contents" => stream_id,
        });
        doc.objects.insert(
            pages_id,
            lopdf::Object::Dictionary(dictionary! {
                "Type" => "Pages",
                "Kids" => vec![page_id.into()],
                "Count" => 1,
            }),
        );
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
        });
        doc.trailer.set("Root", catalog_id);

        let bomb_pdf = dir.path().join("zip_bomb.pdf");
        doc.save(&bomb_pdf).unwrap();

        let err = inspect_file(&bomb_pdf, &InspectionLimits::default()).unwrap_err();
        assert!(matches!(err, IngestError::PdfCorrupted(_)));
    }
}
