//! A CSV file in the report directory that a sampler appends to as it goes, so the samples
//! survive a run that is stopped before its report is written.

use super::shared::Shared;
use std::fs::File;
use std::io::Write;

pub struct SampleFile {
    file: Option<File>,
    has_header: bool,
}

impl SampleFile {
    /// Replaces what an earlier run left under `name`. A failure is noted once and the
    /// samples then stay in memory only.
    pub fn create(shared: &Shared, name: &str) -> Self {
        let dir = &shared.config.report_dir;
        let file = std::fs::create_dir_all(dir).and_then(|()| File::create(dir.join(name)));
        if let Err(error) = &file {
            shared.note("run", format!("{name} is not written: {error}"));
        }
        Self {
            file: file.ok(),
            has_header: false,
        }
    }

    /// Appends the rows of `csv`, whose first line is the header.
    pub fn append(&mut self, csv: &str) {
        let Some(file) = &mut self.file else { return };
        let text = match csv.split_once('\n') {
            Some((_, rows)) if self.has_header => rows,
            _ => csv,
        };
        if file.write_all(text.as_bytes()).is_ok() {
            self.has_header = true;
        }
    }
}
