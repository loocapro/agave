//! Reader-side types that hydrant's `account_event.rs` names. The publisher
//! never assembles accounts, so these only satisfy its `Chunked` impl.

pub mod wire {
    pub struct FrameBuf;

    impl FrameBuf {
        pub fn start(_first: &[u8], _remaining_chunks: usize, _chunk_capacity: usize) -> Self {
            Self
        }

        pub fn extend(&mut self, _chunk: &[u8]) {}
    }
}

pub mod account {
    use {super::wire::FrameBuf, crate::account_event::AccountHeader};

    pub struct Update;

    impl Update {
        pub fn from_frame(_header: AccountHeader, _frame: FrameBuf) -> Self {
            Self
        }
    }
}
