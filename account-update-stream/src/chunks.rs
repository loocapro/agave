use {
    crate::event::{AccountHeader, AccountUpdate, CELL_SIZE},
    agave_event_system::wincode_dynamic::{SchemaDynamic, SerializedSize},
    thiserror::Error,
};

const FIXED_FIELDS_SIZE: usize = match <AccountUpdate as SchemaDynamic>::SERIALIZED_SIZE {
    SerializedSize::Static(size) | SerializedSize::Dynamic(size) => size,
};

// wincode's lower bound leaves out the u64 length prefix of `data`.
const DATA_LENGTH_PREFIX_SIZE: usize = size_of::<u64>();

pub const CHUNK_CAPACITY: usize = CELL_SIZE
    .checked_sub(FIXED_FIELDS_SIZE)
    .unwrap()
    .checked_sub(DATA_LENGTH_PREFIX_SIZE)
    .unwrap();

/// Reuses the chunk buffers of the previous account to avoid an allocation per store.
#[derive(Debug, Default)]
pub struct AccountChunks {
    chunks: Vec<AccountUpdate>,
}

impl AccountChunks {
    pub fn split(&mut self, header: &AccountHeader, data: &[u8]) -> &[AccountUpdate] {
        let chunk_count = data.len().div_ceil(CHUNK_CAPACITY).max(1);
        self.chunks.truncate(chunk_count);
        self.chunks.resize_with(chunk_count, AccountUpdate::empty);
        let chunk_count = u32::try_from(chunk_count)
            .expect("account data is bounded by MAX_PERMITTED_DATA_LENGTH");

        let pieces = data
            .chunks(CHUNK_CAPACITY)
            .chain(data.is_empty().then_some(&[][..]));
        for ((chunk_index, chunk), piece) in (0..).zip(&mut self.chunks).zip(pieces) {
            chunk.rewrite(header, chunk_index, chunk_count, piece);
        }
        &self.chunks
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct AssembledAccount {
    pub header: AccountHeader,
    pub data: Vec<u8>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AssemblyError {
    #[error("expected chunk {expected}, received chunk {received}")]
    UnexpectedChunk { expected: u32, received: u32 },
    #[error("chunk belongs to a different account update than the one being assembled")]
    ForeignChunk,
}

/// One per lane: a batch is contiguous within its lane, so chunks arrive in order.
#[derive(Debug, Default)]
pub struct ChunkAssembler {
    pending: Option<PendingAccount>,
}

#[derive(Debug)]
struct PendingAccount {
    header: AccountHeader,
    next_chunk: u32,
    chunk_count: u32,
    data: Vec<u8>,
}

impl ChunkAssembler {
    pub fn push(
        &mut self,
        chunk: AccountUpdate,
    ) -> Result<Option<AssembledAccount>, AssemblyError> {
        let expected = self
            .pending
            .as_ref()
            .map_or(0, |pending| pending.next_chunk);
        if chunk.chunk_index != expected {
            let error = AssemblyError::UnexpectedChunk {
                expected,
                received: chunk.chunk_index,
            };
            self.pending = (chunk.chunk_index == 0).then(|| PendingAccount::start(chunk));
            return Err(error);
        }

        let pending = match self.pending.take() {
            None => PendingAccount::start(chunk),
            Some(mut pending) if pending.header == chunk.header() => {
                pending.append(&chunk.data);
                pending
            }
            Some(_) => return Err(AssemblyError::ForeignChunk),
        };
        if pending.is_complete() {
            return Ok(Some(pending.finish()));
        }
        self.pending = Some(pending);
        Ok(None)
    }
}

impl PendingAccount {
    fn start(chunk: AccountUpdate) -> Self {
        let header = chunk.header();
        let remaining_chunks = usize::try_from(chunk.chunk_count.saturating_sub(1)).unwrap_or(0);
        let mut data = chunk.data;
        data.reserve(remaining_chunks.saturating_mul(CHUNK_CAPACITY));
        Self {
            header,
            next_chunk: 1,
            chunk_count: chunk.chunk_count,
            data,
        }
    }

    fn append(&mut self, data: &[u8]) {
        self.data.extend_from_slice(data);
        self.next_chunk = self.next_chunk.saturating_add(1);
    }

    fn is_complete(&self) -> bool {
        self.next_chunk >= self.chunk_count
    }

    fn finish(self) -> AssembledAccount {
        AssembledAccount {
            header: self.header,
            data: self.data,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, crate::event::tests::header_with_signature, agave_event_system::wincode,
        solana_signature::Signature,
    };

    fn account_data(len: usize) -> Vec<u8> {
        (0..len).map(|index| index.to_le_bytes()[0]).collect()
    }

    fn reassemble(chunks: &[AccountUpdate]) -> AssembledAccount {
        let mut assembler = ChunkAssembler::default();
        let (last, leading) = chunks.split_last().unwrap();
        for chunk in leading {
            assert_eq!(assembler.push(chunk.clone()), Ok(None));
        }
        assembler.push(last.clone()).unwrap().unwrap()
    }

    #[test]
    fn chunk_count_follows_the_cell_boundaries() {
        let header = header_with_signature(None);
        let mut chunks = AccountChunks::default();
        for (len, expected) in [
            (0, 1),
            (1, 1),
            (CHUNK_CAPACITY, 1),
            (CHUNK_CAPACITY + 1, 2),
            (2 * CHUNK_CAPACITY, 2),
            (2 * CHUNK_CAPACITY + 1, 3),
        ] {
            assert_eq!(
                chunks.split(&header, &account_data(len)).len(),
                expected,
                "len {len}"
            );
        }
    }

    #[test]
    fn full_chunk_fits_in_a_cell_and_one_more_byte_does_not() {
        let header = header_with_signature(Some(Signature::from([1; 64])));
        let mut chunks = AccountChunks::default();
        let mut full = chunks.split(&header, &account_data(CHUNK_CAPACITY))[0].clone();
        let mut cell = [0; CELL_SIZE];
        wincode::serialize_into(cell.as_mut_slice(), &full).unwrap();

        full.data.push(0);
        assert!(wincode::serialize_into(cell.as_mut_slice(), &full).is_err());
    }

    #[test]
    fn split_then_assemble_round_trips() {
        let header = header_with_signature(Some(Signature::from([3; 64])));
        let mut chunks = AccountChunks::default();
        for len in [0, 1, CHUNK_CAPACITY, CHUNK_CAPACITY + 1, 10 * 1024 * 1024] {
            let data = account_data(len);
            let assembled = reassemble(chunks.split(&header, &data));
            assert_eq!(assembled, AssembledAccount { header, data }, "len {len}");
        }
    }

    #[test]
    fn reused_scratch_does_not_leak_the_previous_account() {
        let mut chunks = AccountChunks::default();
        chunks.split(
            &header_with_signature(None),
            &account_data(3 * CHUNK_CAPACITY),
        );

        let header = header_with_signature(None);
        let small = chunks.split(&header, b"small");
        assert_eq!(small.len(), 1);
        assert_eq!(reassemble(small).data, b"small");
    }

    #[test]
    fn assembler_rejects_a_missing_chunk() {
        let header = header_with_signature(None);
        let mut chunks = AccountChunks::default();
        let split = chunks.split(&header, &account_data(3 * CHUNK_CAPACITY));
        let mut assembler = ChunkAssembler::default();

        assert_eq!(assembler.push(split[0].clone()), Ok(None));
        assert_eq!(
            assembler.push(split[2].clone()),
            Err(AssemblyError::UnexpectedChunk {
                expected: 1,
                received: 2
            })
        );
        assert_eq!(
            assembler.push(split[1].clone()),
            Err(AssemblyError::UnexpectedChunk {
                expected: 0,
                received: 1
            })
        );
    }

    #[test]
    fn assembler_restarts_on_a_first_chunk_while_another_account_is_pending() {
        let mut chunks = AccountChunks::default();
        let torn = chunks
            .split(
                &header_with_signature(None),
                &account_data(2 * CHUNK_CAPACITY),
            )
            .to_vec();
        let next = chunks
            .split(
                &header_with_signature(None),
                &account_data(2 * CHUNK_CAPACITY),
            )
            .to_vec();
        let mut assembler = ChunkAssembler::default();

        assert_eq!(assembler.push(torn[0].clone()), Ok(None));
        assert_eq!(
            assembler.push(next[0].clone()),
            Err(AssemblyError::UnexpectedChunk {
                expected: 1,
                received: 0
            })
        );
        assert_eq!(
            assembler.push(next[1].clone()).unwrap().unwrap().data,
            account_data(2 * CHUNK_CAPACITY)
        );
    }

    #[test]
    fn assembler_rejects_a_chunk_of_another_account() {
        let mut chunks = AccountChunks::default();
        let first = chunks
            .split(
                &header_with_signature(None),
                &account_data(2 * CHUNK_CAPACITY),
            )
            .to_vec();
        let second = chunks
            .split(
                &header_with_signature(None),
                &account_data(2 * CHUNK_CAPACITY),
            )
            .to_vec();
        let mut assembler = ChunkAssembler::default();

        assert_eq!(assembler.push(first[0].clone()), Ok(None));
        assert_eq!(
            assembler.push(second[1].clone()),
            Err(AssemblyError::ForeignChunk)
        );
        assert_eq!(reassemble(&second).data, account_data(2 * CHUNK_CAPACITY));
    }
}
