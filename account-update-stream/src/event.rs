use {
    agave_event_system::{
        Event, event, event_metadata::monotonic_timestamp_ns, stream_name::StreamName,
    },
    solana_account::{AccountSharedData, ReadableAccount},
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_transaction::sanitized::SanitizedTransaction,
    std::mem::size_of,
};

pub const ACCOUNT_UPDATE_STREAM: StreamName = agave_event_system::stream_name!("accounts.update");

pub const CELL_SIZE: usize = size_of::<<AccountUpdate as Event>::QueueCell>();

// An all-zero ed25519 signature never verifies, so it is free to mean "no transaction".
const NO_SIGNATURE: [u8; 64] = [0; 64];

/// One chunk of a committed account; every chunk repeats the header.
// One page per cell: most stores fit whole, larger accounts are chunked.
#[event(max_serialized_size = 4096)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountUpdate {
    /// `CLOCK_MONOTONIC` nanoseconds when the update was handed to the stream.
    pub published_at_ns: u64,
    pub slot: u64,
    pub bank_id: u64,
    /// Global `AccountsDb` write version; orders writes to the same account across lanes.
    pub write_version: u64,
    pub pubkey: [u8; 32],
    pub owner: [u8; 32],
    pub lamports: u64,
    pub executable: bool,
    pub txn_signature: [u8; 64],
    pub chunk_index: u32,
    pub chunk_count: u32,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountHeader {
    pub published_at_ns: u64,
    pub slot: Slot,
    pub bank_id: u64,
    pub write_version: u64,
    pub pubkey: Pubkey,
    pub owner: Pubkey,
    pub lamports: u64,
    pub executable: bool,
    pub txn_signature: Option<Signature>,
}

impl AccountHeader {
    pub fn at_commit(
        slot: Slot,
        bank_id: BankId,
        pubkey: &Pubkey,
        account: &AccountSharedData,
        txn: &Option<&SanitizedTransaction>,
        write_version: u64,
    ) -> Self {
        Self {
            published_at_ns: monotonic_timestamp_ns(),
            slot,
            bank_id: bank_id.into(),
            write_version,
            pubkey: *pubkey,
            owner: *account.owner(),
            lamports: account.lamports(),
            executable: account.executable(),
            txn_signature: txn.map(|txn| *txn.signature()),
        }
    }
}

impl AccountUpdate {
    pub fn header(&self) -> AccountHeader {
        AccountHeader {
            published_at_ns: self.published_at_ns,
            slot: self.slot,
            bank_id: self.bank_id,
            write_version: self.write_version,
            pubkey: Pubkey::new_from_array(self.pubkey),
            owner: Pubkey::new_from_array(self.owner),
            lamports: self.lamports,
            executable: self.executable,
            txn_signature: (self.txn_signature != NO_SIGNATURE)
                .then(|| Signature::from(self.txn_signature)),
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            published_at_ns: 0,
            slot: 0,
            bank_id: 0,
            write_version: 0,
            pubkey: [0; 32],
            owner: [0; 32],
            lamports: 0,
            executable: false,
            txn_signature: NO_SIGNATURE,
            chunk_index: 0,
            chunk_count: 0,
            data: Vec::new(),
        }
    }

    pub(crate) fn rewrite(
        &mut self,
        header: &AccountHeader,
        chunk_index: u32,
        chunk_count: u32,
        data: &[u8],
    ) {
        self.published_at_ns = header.published_at_ns;
        self.slot = header.slot;
        self.bank_id = header.bank_id;
        self.write_version = header.write_version;
        self.pubkey = header.pubkey.to_bytes();
        self.owner = header.owner.to_bytes();
        self.lamports = header.lamports;
        self.executable = header.executable;
        self.txn_signature = header.txn_signature.map_or(NO_SIGNATURE, <[u8; 64]>::from);
        self.chunk_index = chunk_index;
        self.chunk_count = chunk_count;
        self.data.clear();
        self.data.extend_from_slice(data);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use {super::*, agave_event_system::wincode};

    pub(crate) fn header_with_signature(txn_signature: Option<Signature>) -> AccountHeader {
        AccountHeader {
            published_at_ns: 7,
            slot: 42,
            bank_id: 3,
            write_version: 1_000,
            pubkey: Pubkey::new_unique(),
            owner: Pubkey::new_unique(),
            lamports: 1_234,
            executable: true,
            txn_signature,
        }
    }

    fn chunk(header: &AccountHeader, data: &[u8]) -> AccountUpdate {
        let mut update = AccountUpdate::empty();
        update.rewrite(header, 0, 1, data);
        update
    }

    #[test]
    fn header_survives_a_chunk_round_trip() {
        for txn_signature in [None, Some(Signature::from([9; 64]))] {
            let header = header_with_signature(txn_signature);
            assert_eq!(chunk(&header, b"data").header(), header);
        }
    }

    #[test]
    fn event_round_trips_through_wincode() {
        let update = chunk(
            &header_with_signature(Some(Signature::from([5; 64]))),
            b"bytes",
        );
        let encoded = wincode::serialize(&update).unwrap();
        let decoded: AccountUpdate = wincode::deserialize(&encoded).unwrap();
        assert_eq!(decoded, update);
    }

    #[test]
    fn event_decodes_from_a_cell_with_trailing_bytes() {
        let update = chunk(&header_with_signature(None), b"short");
        let mut cell = [0xAA; CELL_SIZE];
        wincode::serialize_into(cell.as_mut_slice(), &update).unwrap();
        let decoded: AccountUpdate = wincode::deserialize(&cell).unwrap();
        assert_eq!(decoded, update);
    }

    #[test]
    fn cell_is_one_page() {
        assert_eq!(CELL_SIZE, 4096);
    }
}
