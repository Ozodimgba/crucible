//! How a snapshot stores the bank's own state, as far as we need it.

use std::io::{self, Read};

/// The total lamports that exist, as the bank's file says.
///
/// Agave does not let us read this without loading the whole bank. It comes
/// after these, all numbers little endian:
///
/// - recent blockhashes: last index 8, last hash 1 + 32 if there is one,
///   count 8, each 56, max age 8
/// - ancestors: count 8, each 16
/// - hash 32, parent hash 32, parent slot 8
/// - hard forks: count 8, each 16
/// - transaction count 8, tick height 8, signature count 8
pub fn total_lamports(mut file: impl Read) -> io::Result<u64> {
    let file = &mut file;
    skip(file, 8)?;
    match read::<1>(file)? {
        [0] => {}
        [1] => skip(file, 32)?,
        [other] => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the bank's file is not as expected: {other} is neither 0 nor 1"),
            ));
        }
    }
    skip_list(file, 56)?;
    skip(file, 8)?;
    skip_list(file, 16)?;
    skip(file, 32 + 32 + 8)?;
    skip_list(file, 16)?;
    skip(file, 8 + 8 + 8)?;
    read(file).map(u64::from_le_bytes)
}

fn read<const N: usize>(file: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    file.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn skip(file: &mut impl Read, bytes: u64) -> io::Result<()> {
    let skipped = io::copy(&mut file.by_ref().take(bytes), &mut io::sink())?;
    if skipped < bytes {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// Skip a list: how many items, then the items.
fn skip_list(file: &mut impl Read, item_size: u64) -> io::Result<()> {
    let count = u64::from_le_bytes(read(file)?);
    skip(file, count.saturating_mul(item_size))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The start of a bank's file, with one blockhash, ancestor and hard fork.
    pub(crate) fn bank_file(total_lamports: u64) -> Vec<u8> {
        let one = 1u64.to_le_bytes();
        let mut file = vec![0; 8];
        file.push(1);
        file.extend([7; 32]);
        for (item_size, after) in [(56, 8), (16, 72), (16, 24)] {
            file.extend(one);
            file.extend(vec![7; item_size + after]);
        }
        file.extend(total_lamports.to_le_bytes());
        file
    }

    #[test]
    fn finds_the_total() {
        assert_eq!(total_lamports(&bank_file(1_234)[..]).unwrap(), 1_234);
    }

    #[test]
    fn a_file_that_ends_early_is_an_error() {
        let file = bank_file(1_234);
        assert!(total_lamports(&file[..file.len() - 1]).is_err());
        assert!(total_lamports(&file[..60]).is_err());
        assert!(total_lamports(&b"bank state"[..]).is_err());
    }
}
