//! A CSV file in the report directory that a sampler appends to as it goes, so the samples
//! survive a run that is stopped before its report is written.

use super::shared::Shared;
use std::fs::File;
use std::io::{ErrorKind, Write};
use std::path::PathBuf;

pub struct SampleFile {
    path: PathBuf,
    file: Option<File>,
    has_header: bool,
    /// What the file does not hold yet, kept for the next append when a write fails.
    pending: Vec<u8>,
    failure_noted: bool,
}

impl SampleFile {
    /// Replaces what an earlier run left under `name`.
    pub fn create(shared: &Shared, name: &str) -> Self {
        let mut file = Self::at(shared.config.report_dir.join(name));
        file.write_pending(shared);
        file
    }

    fn at(path: PathBuf) -> Self {
        Self {
            path,
            file: None,
            has_header: false,
            pending: Vec::new(),
            failure_noted: false,
        }
    }

    /// Appends the rows of `csv`, whose first line is the header. After a failure, noted
    /// once, the next append carries on from the last byte written.
    pub fn append(&mut self, shared: &Shared, csv: &str) {
        self.queue(csv);
        self.write_pending(shared);
    }

    fn queue(&mut self, csv: &str) {
        let text = match csv.split_once('\n') {
            Some((_, rows)) if self.has_header => rows,
            _ => csv,
        };
        self.pending.extend_from_slice(text.as_bytes());
        self.has_header = true;
    }

    fn write_pending(&mut self, shared: &Shared) {
        if let Err(error) = self.flush() {
            if !self.failure_noted {
                self.failure_noted = true;
                shared.note(
                    "run",
                    format!("{} is behind its samples: {error}", self.path.display()),
                );
            }
        }
    }

    /// Opens the file if no earlier attempt did, which truncates it only before the first
    /// write.
    fn flush(&mut self) -> std::io::Result<()> {
        if self.file.is_none() {
            if let Some(dir) = self.path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            self.file = Some(File::create(&self.path)?);
        }
        if let Some(file) = &mut self.file {
            drain_into(file, &mut self.pending)?;
        }
        Ok(())
    }
}

/// Writes `pending` to `out`, removing each part as it is written, so an error leaves
/// exactly what is still to be written.
fn drain_into(out: &mut impl Write, pending: &mut Vec<u8>) -> std::io::Result<()> {
    while !pending.is_empty() {
        match out.write(pending) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(written) => {
                pending.drain(..written);
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{drain_into, SampleFile};
    use std::io::Write;

    /// Accepts `room` bytes, then fails until given more.
    struct Disk {
        held: Vec<u8>,
        room: usize,
    }

    impl Write for Disk {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.room == 0 {
                return Err(std::io::Error::other("full"));
            }
            let taken = bytes.len().min(self.room);
            self.held.extend_from_slice(&bytes[..taken]);
            self.room -= taken;
            Ok(taken)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_partial_write_resumes_where_it_stopped() {
        let mut disk = Disk {
            held: Vec::new(),
            room: 7,
        };
        let mut pending = b"a,b\n1,2\n".to_vec();
        assert!(drain_into(&mut disk, &mut pending).is_err());
        pending.extend_from_slice(b"3,4\n");
        disk.room = 100;
        drain_into(&mut disk, &mut pending).expect("room again");
        assert_eq!(disk.held, b"a,b\n1,2\n3,4\n");
        assert!(pending.is_empty());
    }

    #[test]
    fn rows_queued_before_the_file_opens_are_kept() {
        let dir = std::env::temp_dir().join(format!("awa-sample-file-{}", std::process::id()));
        // A file where the directory belongs makes the first attempts fail.
        std::fs::write(&dir, "").expect("blocking file");
        let mut file = SampleFile::at(dir.join("samples.csv"));
        file.queue("a,b\n1,2\n");
        assert!(file.flush().is_err());
        std::fs::remove_file(&dir).expect("unblock");
        file.queue("a,b\n3,4\n");
        file.flush().expect("the directory can be created");
        let text = std::fs::read_to_string(dir.join("samples.csv")).expect("samples");
        std::fs::remove_dir_all(&dir).expect("clean up");
        assert_eq!(text, "a,b\n1,2\n3,4\n");
    }
}
