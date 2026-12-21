use std::fs::File;
use std::io;
use std::path::Path;

use sha2::{Digest, Sha256};

pub(super) fn sha256_file(path: &Path) -> io::Result<(u64, String)> {
    let mut hasher = Sha256::new();
    let size = io::copy(&mut File::open(path)?, &mut hasher)?;
    Ok((size, format!("{:x}", hasher.finalize())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_checksums_match_snapshot_format() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for (bytes, expected) in [
            (
                "",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                "abc",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
        ] {
            std::fs::write(file.path(), bytes).unwrap();
            assert_eq!(
                sha256_file(file.path()).unwrap(),
                (bytes.len() as u64, expected.to_owned())
            );
        }
    }
}
