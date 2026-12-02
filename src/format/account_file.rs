//! How a snapshot stores accounts in a file.

use std::io::{self, Read, Write};

use solana_pubkey::Pubkey;

// One account, all numbers little endian:
//
//   [ write version 8 | data length 8 | key 32 ]
//   [ lamports 8 | rent epoch 8 | owner 32 | executable 1 | unused 7 ]
//   [ old hash 32 ]
//   [ data ... ] then zeros up to the next multiple of 8
//
// Agave no longer uses the write version and the old hash.
const HEADER_SIZE: usize = 136;
const DATA_LENGTH_OFFSET: usize = 8;
const KEY_OFFSET: usize = 16;
const LAMPORTS_OFFSET: usize = 48;
const RENT_EPOCH_OFFSET: usize = 56;
const OWNER_OFFSET: usize = 64;
const EXECUTABLE_OFFSET: usize = 96;
/// Each account starts on a multiple of this.
const ALIGNMENT: u64 = 8;
/// The most data one account can hold.
const MAX_DATA_LENGTH: u64 = 10 * 1024 * 1024;

/// One account as a snapshot stores it.
#[derive(Debug, PartialEq, Eq)]
pub struct StoredAccount<'a> {
    pub key: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

/// Reads account files, reusing one buffer for the data.
#[derive(Default)]
pub struct AccountFileReader {
    data: Vec<u8>,
}

impl AccountFileReader {
    /// Hand every account in a file of `size` bytes to `visit`. Returns the count.
    pub fn read(
        &mut self,
        mut file: impl Read,
        size: u64,
        mut visit: impl FnMut(StoredAccount),
    ) -> io::Result<u64> {
        let mut left = size;
        let mut accounts = 0;
        // A tail too short for an account is padding.
        while left >= HEADER_SIZE as u64 {
            let mut header = [0u8; HEADER_SIZE];
            file.read_exact(&mut header)?;
            left -= HEADER_SIZE as u64;

            let data_length = read_u64(&header, DATA_LENGTH_OFFSET);
            if data_length > MAX_DATA_LENGTH || data_length > left {
                return Err(bad_file(format!(
                    "account {accounts} says it has {data_length} bytes of data, with {left} \
                     bytes left in the file"
                )));
            }
            self.data.resize(data_length as usize, 0);
            file.read_exact(&mut self.data)?;
            left -= data_length;

            let padding = data_length.next_multiple_of(ALIGNMENT) - data_length;
            let padding = padding.min(left);
            io::copy(&mut file.by_ref().take(padding), &mut io::sink())?;
            left -= padding;

            visit(StoredAccount {
                key: read_key(&header, KEY_OFFSET),
                lamports: read_u64(&header, LAMPORTS_OFFSET),
                rent_epoch: read_u64(&header, RENT_EPOCH_OFFSET),
                owner: read_key(&header, OWNER_OFFSET),
                executable: header[EXECUTABLE_OFFSET] != 0,
                data: &self.data,
            });
            accounts += 1;
        }
        Ok(accounts)
    }
}

/// Write one account the way [`AccountFileReader`] reads it.
pub fn write_account(mut out: impl Write, account: &StoredAccount) -> io::Result<()> {
    let mut header = [0u8; HEADER_SIZE];
    let data_length = account.data.len() as u64;
    header[DATA_LENGTH_OFFSET..][..8].copy_from_slice(&data_length.to_le_bytes());
    header[KEY_OFFSET..][..32].copy_from_slice(account.key.as_ref());
    header[LAMPORTS_OFFSET..][..8].copy_from_slice(&account.lamports.to_le_bytes());
    header[RENT_EPOCH_OFFSET..][..8].copy_from_slice(&account.rent_epoch.to_le_bytes());
    header[OWNER_OFFSET..][..32].copy_from_slice(account.owner.as_ref());
    header[EXECUTABLE_OFFSET] = account.executable as u8;
    out.write_all(&header)?;
    out.write_all(account.data)?;
    let padding = (data_length.next_multiple_of(ALIGNMENT) - data_length) as usize;
    out.write_all(&[0u8; ALIGNMENT as usize][..padding])
}

fn read_u64(header: &[u8; HEADER_SIZE], offset: usize) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&header[offset..offset + 8]);
    u64::from_le_bytes(bytes)
}

fn read_key(header: &[u8; HEADER_SIZE], offset: usize) -> Pubkey {
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&header[offset..offset + 32]);
    Pubkey::new_from_array(bytes)
}

fn bad_file(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn account_bytes(
        key: Pubkey,
        lamports: u64,
        owner: Pubkey,
        executable: bool,
        data: &[u8],
    ) -> Vec<u8> {
        let account = StoredAccount {
            key,
            lamports,
            rent_epoch: u64::MAX,
            owner,
            executable,
            data,
        };
        let mut bytes = Vec::new();
        write_account(&mut bytes, &account).unwrap();
        bytes
    }

    #[test]
    fn a_written_account_has_the_layout_agave_uses() {
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let bytes = account_bytes(key, 7, owner, true, &[1, 2, 3]);
        // 136 bytes of header, 3 of data, 5 of padding.
        assert_eq!(bytes.len(), 144);
        assert_eq!(bytes[8..16], 3u64.to_le_bytes());
        assert_eq!(bytes[16..48], *key.as_ref());
        assert_eq!(bytes[48..56], 7u64.to_le_bytes());
        assert_eq!(bytes[64..96], *owner.as_ref());
        assert_eq!(bytes[96], 1);
        assert_eq!(bytes[136..139], [1, 2, 3]);
        assert_eq!(bytes[139..], [0; 5]);
    }

    /// Key, lamports, owner, executable, data.
    type Account = (Pubkey, u64, Pubkey, bool, Vec<u8>);

    fn read_all(file: &[u8]) -> io::Result<Vec<Account>> {
        let mut seen = Vec::new();
        let count = AccountFileReader::default().read(file, file.len() as u64, |account| {
            seen.push((
                account.key,
                account.lamports,
                account.owner,
                account.executable,
                account.data.to_vec(),
            ));
        })?;
        assert_eq!(count as usize, seen.len());
        Ok(seen)
    }

    #[test]
    fn reads_every_account_in_a_file() {
        let (alice, bob, carol) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let owner = Pubkey::new_unique();
        // These need 3, 0 and 7 bytes of padding.
        let mut file = account_bytes(alice, 10, owner, false, &[1, 2, 3, 4, 5]);
        file.extend(account_bytes(bob, 20, owner, true, &[9; 16]));
        file.extend(account_bytes(carol, 0, owner, false, &[7]));

        assert_eq!(
            read_all(&file).unwrap(),
            vec![
                (alice, 10, owner, false, vec![1, 2, 3, 4, 5]),
                (bob, 20, owner, true, vec![9; 16]),
                (carol, 0, owner, false, vec![7]),
            ]
        );
    }

    #[test]
    fn an_empty_file_has_no_accounts() {
        assert_eq!(read_all(&[]).unwrap(), vec![]);
    }

    #[test]
    fn fails_when_an_account_says_it_is_longer_than_the_file() {
        let mut file = account_bytes(
            Pubkey::new_unique(),
            1,
            Pubkey::new_unique(),
            false,
            &[0; 64],
        );
        file.truncate(file.len() - 32);
        assert!(read_all(&file).is_err());
    }
}
