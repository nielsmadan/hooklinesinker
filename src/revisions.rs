use crate::persistence::{write_json_private, write_private_atomic};
use crate::protocol::{MAX_STATUS_SEQUENCE, StatusRevision};
use std::fs::{self, File};
use std::io::{self, Read};
use std::ops::Range;
use std::path::Path;

const RESERVATION_SIZE: u64 = 32;
const MAX_CLOCK_BYTES: u64 = 512;

pub(crate) struct RevisionAllocator<'a> {
    path: &'a Path,
    available: Option<RevisionBlock>,
    failure: Option<io::Error>,
}

struct RevisionBlock {
    ledger_id: String,
    sequences: Range<u64>,
}

impl<'a> RevisionAllocator<'a> {
    pub(crate) const fn new(path: &'a Path) -> Self {
        Self {
            path,
            available: None,
            failure: None,
        }
    }

    pub(crate) fn next(
        &mut self,
        has_revised_records: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<StatusRevision> {
        self.ensure(1, has_revised_records)?;
        let block = self.available.as_mut().expect("reserved revision block");
        let sequence = block.sequences.start;
        block.sequences.start += 1;
        Ok(StatusRevision::new(block.ledger_id.clone(), sequence))
    }

    pub(crate) fn ensure(
        &mut self,
        count: u64,
        has_revised_records: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<()> {
        if self
            .available
            .as_ref()
            .is_some_and(|block| block.sequences.end - block.sequences.start >= count)
        {
            return Ok(());
        }
        if let Some(error) = &self.failure {
            return Err(io::Error::new(error.kind(), error.to_string()));
        }
        match reserve_block(self.path, count, has_revised_records) {
            Ok(block) => {
                self.available = Some(block);
                Ok(())
            }
            Err(error) => {
                self.failure = Some(io::Error::new(error.kind(), error.to_string()));
                Err(error)
            }
        }
    }
}

fn reserve_block(
    path: &Path,
    count: u64,
    has_revised_records: impl FnOnce() -> io::Result<bool>,
) -> io::Result<RevisionBlock> {
    let (ledger_id, last_reserved) = if let Some(clock) = read_clock(path)? {
        (clock.ledger_id().to_owned(), clock.sequence())
    } else {
        require_uninitialized(path, has_revised_records)?;
        (
            new_ledger_id().map_err(|e| clock_error("initialize", path, &e))?,
            0,
        )
    };
    if MAX_STATUS_SEQUENCE - last_reserved < count {
        return Err(clock_error(
            "reserve",
            path,
            &io::Error::other("status revision sequence exhausted"),
        ));
    }
    let reserved = (last_reserved + RESERVATION_SIZE.max(count)).min(MAX_STATUS_SEQUENCE);
    let clock = StatusRevision::new(ledger_id.clone(), reserved);
    // The clock and its initialization marker must be durable before a revision can be published.
    persist_clock(path, &clock).map_err(|e| clock_error("persist", path, &e))?;
    Ok(RevisionBlock {
        ledger_id,
        sequences: (last_reserved + 1)..(reserved + 1),
    })
}

fn persist_clock(path: &Path, clock: &StatusRevision) -> io::Result<()> {
    write_json_private(path, clock)?;
    let marker = path.with_extension("initialized");
    if !clock_file_exists(&marker)? {
        write_private_atomic(&marker, b"")
            .map_err(|e| clock_error("write marker for", path, &e))?;
    }
    #[cfg(unix)]
    File::open(
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new(".")),
    )?
    .sync_all()?;
    Ok(())
}

pub(crate) fn require_uninitialized(
    path: &Path,
    has_revised_records: impl FnOnce() -> io::Result<bool>,
) -> io::Result<()> {
    if clock_file_exists(&path.with_extension("initialized"))? || has_revised_records()? {
        return Err(missing_clock(path));
    }
    Ok(())
}

pub(crate) fn require_initialization_evidence(path: &Path) -> io::Result<()> {
    if clock_file_exists(&path.with_extension("initialized"))? || clock_file_exists(path)? {
        return Ok(());
    }
    Err(missing_clock(path))
}

fn missing_clock(path: &Path) -> io::Error {
    clock_error(
        "open",
        path,
        &io::Error::new(io::ErrorKind::NotFound, "missing for an initialized ledger"),
    )
}

fn clock_file_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(clock_error("inspect", path, &e)),
    }
}

pub(crate) fn read_clock(path: &Path) -> io::Result<Option<StatusRevision>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(clock_error("read", path, &e)),
    };
    if !metadata.is_file() || metadata.len() > MAX_CLOCK_BYTES {
        return Err(invalid_clock(path, "expected a small regular file"));
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(MAX_CLOCK_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|e| clock_error("read", path, &e))?;
    if bytes.len() as u64 > MAX_CLOCK_BYTES {
        return Err(invalid_clock(path, "clock exceeds the size limit"));
    }
    let clock: StatusRevision =
        serde_json::from_slice(&bytes).map_err(|e| invalid_clock(path, &e.to_string()))?;
    let id = clock.ledger_id();
    if id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid_clock(
            path,
            "expected a 32-digit hexadecimal ledger ID",
        ));
    }
    Ok(Some(clock))
}

fn invalid_clock(path: &Path, detail: &str) -> io::Error {
    clock_error(
        "parse",
        path,
        &io::Error::new(io::ErrorKind::InvalidData, detail.to_owned()),
    )
}

fn clock_error(action: &str, path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!(
            "failed to {action} status revision clock {}: {error}",
            path.display()
        ),
    )
}

fn new_ledger_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}
