use crate::details::sanitize;
use serde::Deserialize;
use std::borrow::Cow;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

const INDEX_READ_LIMIT: u64 = 8 * 1024 * 1024;
const CHUNK_SIZE: usize = 64 * 1024;
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

#[derive(Deserialize)]
struct IndexEntry<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    thread_name: String,
}

pub(crate) fn session_title(home: &Path, session_id: &str) -> Option<String> {
    let mut file = File::open(home.join("session_index.jsonl")).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    read_title(&mut file, session_id, INDEX_READ_LIMIT).ok()?
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty()
        || haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

fn parse_title(line: &[u8], session_id: &str) -> Option<String> {
    if line.is_empty()
        || (!contains_subslice(line, session_id.as_bytes()) && !line.contains(&b'\\'))
    {
        return None;
    }
    let entry: IndexEntry<'_> = serde_json::from_slice(line).ok()?;
    (entry.id == session_id)
        .then(|| sanitize(&entry.thread_name))
        .filter(|name| !name.is_empty())
}

fn read_title(
    reader: &mut (impl Read + Seek),
    session_id: &str,
    limit: u64,
) -> io::Result<Option<String>> {
    read_title_chunked(reader, session_id, limit, CHUNK_SIZE)
}

fn read_title_chunked(
    reader: &mut (impl Read + Seek),
    session_id: &str,
    limit: u64,
    chunk_size: usize,
) -> io::Result<Option<String>> {
    let length = reader.seek(SeekFrom::End(0))?;
    if length == 0 || limit == 0 {
        return Ok(None);
    }
    let min_offset = length.saturating_sub(limit);
    let mut cursor = length;
    let mut carry = Vec::new();
    let mut scratch = Vec::new();
    let mut buf = vec![0u8; chunk_size.max(1)];

    while cursor > min_offset {
        let step = u64::try_from(buf.len()).unwrap_or(u64::MAX);
        let chunk_start = cursor.saturating_sub(step).max(min_offset);
        let chunk_len = usize::try_from(cursor - chunk_start).unwrap_or(buf.len());
        reader.seek(SeekFrom::Start(chunk_start))?;
        reader.read_exact(&mut buf[..chunk_len])?;
        cursor = chunk_start;

        let chunk = &buf[..chunk_len];
        let Some(last_nl) = chunk.iter().rposition(|&b| b == b'\n') else {
            scratch.clear();
            scratch.extend_from_slice(chunk);
            scratch.extend_from_slice(&carry);
            std::mem::swap(&mut carry, &mut scratch);
            continue;
        };

        let after_last = &chunk[last_nl + 1..];
        if !after_last.is_empty() || !carry.is_empty() {
            scratch.clear();
            scratch.extend_from_slice(after_last);
            scratch.extend_from_slice(&carry);
            if let Some(title) = parse_title(&scratch, session_id) {
                return Ok(Some(title));
            }
        }

        let first_nl = chunk.iter().position(|&b| b == b'\n').unwrap_or(last_nl);
        if first_nl < last_nl {
            for line in chunk[first_nl + 1..last_nl].split(|&b| b == b'\n').rev() {
                if let Some(title) = parse_title(line, session_id) {
                    return Ok(Some(title));
                }
            }
        }

        carry.clear();
        carry.extend_from_slice(&chunk[..first_nl]);
    }

    if min_offset == 0 {
        let first_line = carry.strip_prefix(UTF8_BOM).unwrap_or(&carry);
        return Ok(parse_title(first_line, session_id));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn newest_usable_name_wins_despite_bad_or_unrelated_entries() {
        let index = concat!(
            "{\"id\":\"s\",\"thread_name\":\"Old\"}\n",
            "{\"id\":\"s\",\"thread_name\":\"  New\\nname\\u200b  \"}\n",
            "{\"id\":\"s\",\"thread_name\":\"  \"}\n",
            "{\"id\":\"s\",\"thread_name\":42}\n",
            "{\"id\":\"other\",\"thread_name\":\"Other\"}\n",
            "{\"id\":\"s\",\"thread_name\":\"unfinished"
        );
        assert_eq!(
            read_title(&mut Cursor::new(index), "s", INDEX_READ_LIMIT).unwrap(),
            Some("Newname".into())
        );
        assert_eq!(
            read_title(&mut Cursor::new(index), "missing", INDEX_READ_LIMIT).unwrap(),
            None
        );
    }

    #[test]
    fn bounded_tail_discards_the_partial_first_line() {
        let latest = "{\"id\":\"s\",\"thread_name\":\"Latest\"}\n";
        let index = format!("{}\n{latest}", "x".repeat(256));
        assert_eq!(
            read_title(&mut Cursor::new(&index), "s", latest.len() as u64 + 5).unwrap(),
            Some("Latest".into())
        );
        assert_eq!(
            read_title(&mut Cursor::new(&index), "s", latest.len() as u64 - 5).unwrap(),
            None
        );
    }

    #[test]
    fn escaped_session_ids_utf8_bom_crlf_and_invalid_utf8_lines_are_handled() {
        let mut index = Vec::new();
        index.extend_from_slice(UTF8_BOM);
        index.extend_from_slice(b"{\"id\":\"bom-id\",\"thread_name\":\"From BOM\"}\r\n");
        index.extend_from_slice(b"\xff\xfe not utf8\n");
        index.extend_from_slice(b"{\"id\":\"s\\u002d1\",\"thread_name\":\"Escaped dash\"}\r\n");
        index.extend_from_slice(b"{\"id\":\"a\\/b\",\"thread_name\":\"Escaped slash\"}\n");
        index.extend_from_slice(b"{\"id\":\"s\\\"q\",\"thread_name\":\"Escaped quote\"}\n");

        assert_eq!(
            read_title(&mut Cursor::new(&index), "bom-id", INDEX_READ_LIMIT).unwrap(),
            Some("From BOM".into())
        );
        assert_eq!(
            read_title(&mut Cursor::new(&index), "s-1", INDEX_READ_LIMIT).unwrap(),
            Some("Escaped dash".into())
        );
        assert_eq!(
            read_title(&mut Cursor::new(&index), "a/b", INDEX_READ_LIMIT).unwrap(),
            Some("Escaped slash".into())
        );
        assert_eq!(
            read_title(&mut Cursor::new(&index), "s\"q", INDEX_READ_LIMIT).unwrap(),
            Some("Escaped quote".into())
        );
    }

    #[test]
    fn backward_chunk_scan_reassembles_split_lines_and_stops_early() {
        struct CountingReader<R> {
            inner: R,
            bytes_read: usize,
        }

        impl<R: Read> Read for CountingReader<R> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let n = self.inner.read(buf)?;
                self.bytes_read += n;
                Ok(n)
            }
        }

        impl<R: Seek> Seek for CountingReader<R> {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.inner.seek(pos)
            }
        }

        let padding = "{\"id\":\"other\",\"thread_name\":\"Ignore\"}\n".repeat(40);
        let tail = "{\"id\":\"target\",\"thread_name\":\"Found near EOF\"}\n";
        let full = format!("{padding}{tail}");

        let mut reader = CountingReader {
            inner: Cursor::new(full.as_bytes()),
            bytes_read: 0,
        };
        assert_eq!(
            read_title_chunked(&mut reader, "target", INDEX_READ_LIMIT, 64).unwrap(),
            Some("Found near EOF".into())
        );
        assert!(
            reader.bytes_read <= 128,
            "expected early stop near EOF, read {} bytes",
            reader.bytes_read
        );

        // Single line straddling multiple small chunks without losing the leading BOM.
        let mut single = UTF8_BOM.to_vec();
        single.extend_from_slice(b"{\"id\":\"wide\",\"thread_name\":\"Across chunks\"}");
        assert_eq!(
            read_title_chunked(&mut Cursor::new(single), "wide", INDEX_READ_LIMIT, 12).unwrap(),
            Some("Across chunks".into())
        );
    }

    #[test]
    fn session_title_ignores_missing_and_directory_paths() {
        let dir = std::env::temp_dir().join(format!("hls-codex-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("session_index.jsonl")).unwrap();
        assert_eq!(session_title(&dir, "s"), None);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(session_title(&dir, "s"), None);
    }
}
