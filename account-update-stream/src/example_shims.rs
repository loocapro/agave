//! Reader-side names that hydrant's `account_event.rs` uses. The publisher
//! never frames, assembles or decodes accounts, so these only let it compile.

pub mod wire {
    use crate::account_event::AccountHeader;

    pub const MAX_PREFIX: usize = 128;
    pub const MAX_SUFFIX: usize = 128;

    pub fn encode_prefix(_: &AccountHeader, _: usize, _: &mut [u8; MAX_PREFIX]) -> usize {
        0
    }

    pub fn encode_suffix(_: &AccountHeader, _: u64, _: &mut [u8; MAX_SUFFIX]) -> usize {
        0
    }
}

pub mod account {
    use crate::account_event::AccountHeader;

    #[derive(Clone, Copy)]
    pub struct AccountMeta;

    impl AccountMeta {
        pub fn from_header(_: &AccountHeader, _: (usize, usize)) -> Self {
            Self
        }
    }
}

pub mod prost {
    pub trait Message: Sized {
        fn decode(bytes: &[u8]) -> Result<Self, ()>;
    }
}

pub mod yellowstone_grpc_proto {
    pub mod geyser {
        use super::super::prost::Message;

        pub struct SubscribeUpdate {
            pub update_oneof: Option<subscribe_update::UpdateOneof>,
        }

        impl Message for SubscribeUpdate {
            fn decode(_: &[u8]) -> Result<Self, ()> {
                Err(())
            }
        }

        pub struct SubscribeUpdateAccount {
            pub account: Option<SubscribeUpdateAccountInfo>,
            pub bank_id: Option<u64>,
        }

        pub struct SubscribeUpdateAccountInfo {
            pub pubkey: Vec<u8>,
            pub lamports: u64,
            pub owner: Vec<u8>,
            pub executable: bool,
            pub rent_epoch: u64,
            pub write_version: u64,
            pub txn_signature: Option<Vec<u8>>,
        }

        pub mod subscribe_update {
            pub enum UpdateOneof {
                Account(super::SubscribeUpdateAccount),
            }
        }
    }
}
