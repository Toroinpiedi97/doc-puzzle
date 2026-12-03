#![no_main]

use libfuzzer_sys::fuzz_target;
use rust_ingest::processor::{inspect_file, InspectionLimits};
use std::io::Write;

fuzz_target!(|data: &[u8]| {
    if data.len() > 2 * 1024 * 1024 {
        return;
    }
    let tmp = std::env::temp_dir().join(format!("dp-fuzz-{}.bin", std::process::id()));
    if let Ok(mut f) = std::fs::File::create(&tmp) {
        if f.write_all(data).is_ok() {
            let _ = inspect_file(&tmp, &InspectionLimits::default());
        }
    }
    let _ = std::fs::remove_file(&tmp);
});
