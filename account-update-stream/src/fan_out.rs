use {
    solana_account::AccountSharedData,
    solana_accounts_db::{
        accounts_update_notifier_interface::{
            AccountForGeyser, AccountsUpdateNotifier, AccountsUpdateNotifierInterface,
        },
        bank_id::BankId,
    },
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    solana_transaction::sanitized::SanitizedTransaction,
    std::sync::Arc,
};

#[derive(Debug)]
pub struct FanOutNotifier {
    notifiers: Vec<AccountsUpdateNotifier>,
}

impl FanOutNotifier {
    /// Returns `None` for no notifier and the notifier itself for one, so a
    /// single notifier pays nothing for the fan-out.
    pub fn combine(
        notifiers: impl IntoIterator<Item = Option<AccountsUpdateNotifier>>,
    ) -> Option<AccountsUpdateNotifier> {
        let mut notifiers: Vec<_> = notifiers.into_iter().flatten().collect();
        match notifiers.len() {
            0 | 1 => notifiers.pop(),
            _ => Some(Arc::new(Self { notifiers })),
        }
    }

    fn wanting_accounts(&self) -> impl Iterator<Item = &AccountsUpdateNotifier> {
        self.notifiers
            .iter()
            .filter(|notifier| notifier.account_notifications_enabled())
    }

    fn wanting_snapshot(&self) -> impl Iterator<Item = &AccountsUpdateNotifier> {
        self.notifiers
            .iter()
            .filter(|notifier| notifier.snapshot_notifications_enabled())
    }
}

impl AccountsUpdateNotifierInterface for FanOutNotifier {
    fn account_notifications_enabled(&self) -> bool {
        self.wanting_accounts().next().is_some()
    }

    fn notify_bank_creation(&self, slot: Slot, parent: Option<Slot>, bank_id: BankId) {
        for notifier in &self.notifiers {
            notifier.notify_bank_creation(slot, parent, bank_id);
        }
    }

    fn snapshot_notifications_enabled(&self) -> bool {
        self.wanting_snapshot().next().is_some()
    }

    fn notify_account_update(
        &self,
        slot: Slot,
        bank_id: BankId,
        account: &AccountSharedData,
        txn: &Option<&SanitizedTransaction>,
        pubkey: &Pubkey,
        write_version: u64,
    ) {
        for notifier in self.wanting_accounts() {
            notifier.notify_account_update(slot, bank_id, account, txn, pubkey, write_version);
        }
    }

    fn notify_account_restore_from_snapshot(
        &self,
        slot: Slot,
        write_version: u64,
        account: &AccountForGeyser<'_>,
    ) {
        for notifier in self.wanting_snapshot() {
            notifier.notify_account_restore_from_snapshot(slot, write_version, account);
        }
    }

    fn notify_end_of_restore_from_snapshot(&self) {
        for notifier in &self.notifiers {
            notifier.notify_end_of_restore_from_snapshot();
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::sync::Mutex};

    #[derive(Debug, Default)]
    struct Recorder {
        wants_accounts: bool,
        wants_snapshot: bool,
        calls: Mutex<Vec<&'static str>>,
    }

    impl Recorder {
        fn wanting(wants_accounts: bool, wants_snapshot: bool) -> Arc<Self> {
            Arc::new(Self {
                wants_accounts,
                wants_snapshot,
                ..Self::default()
            })
        }

        fn record(&self, call: &'static str) {
            self.calls.lock().unwrap().push(call);
        }

        fn calls(&self) -> Vec<&'static str> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl AccountsUpdateNotifierInterface for Recorder {
        fn account_notifications_enabled(&self) -> bool {
            self.wants_accounts
        }
        fn notify_bank_creation(&self, _: Slot, _: Option<Slot>, _: BankId) {
            self.record("bank");
        }
        fn snapshot_notifications_enabled(&self) -> bool {
            self.wants_snapshot
        }
        fn notify_account_update(
            &self,
            _: Slot,
            _: BankId,
            _: &AccountSharedData,
            _: &Option<&SanitizedTransaction>,
            _: &Pubkey,
            _: u64,
        ) {
            self.record("account");
        }
        fn notify_account_restore_from_snapshot(&self, _: Slot, _: u64, _: &AccountForGeyser<'_>) {
            self.record("restore");
        }
        fn notify_end_of_restore_from_snapshot(&self) {
            self.record("end_of_restore");
        }
    }

    fn notify_everything(notifier: &AccountsUpdateNotifier) {
        let pubkey = Pubkey::new_unique();
        notifier.notify_bank_creation(1, None, BankId::new(1));
        notifier.notify_account_update(
            1,
            BankId::new(1),
            &AccountSharedData::default(),
            &None,
            &pubkey,
            0,
        );
        notifier.notify_account_restore_from_snapshot(
            1,
            0,
            &AccountForGeyser {
                pubkey: &pubkey,
                lamports: 0,
                owner: &pubkey,
                executable: false,
                data: &[],
            },
        );
        notifier.notify_end_of_restore_from_snapshot();
    }

    #[test]
    fn combine_skips_the_fan_out_for_fewer_than_two_notifiers() {
        assert!(FanOutNotifier::combine([None, None]).is_none());

        let single: AccountsUpdateNotifier = Recorder::wanting(true, false);
        let combined = FanOutNotifier::combine([None, Some(single.clone())]).unwrap();
        assert!(Arc::ptr_eq(&combined, &single));
    }

    #[test]
    fn each_notifier_receives_only_what_it_asked_for() {
        let plugin = Recorder::wanting(true, true);
        let stream = Recorder::wanting(false, false);
        let fan_out = FanOutNotifier::combine([
            Some(plugin.clone() as AccountsUpdateNotifier),
            Some(stream.clone() as AccountsUpdateNotifier),
        ])
        .unwrap();

        notify_everything(&fan_out);

        assert_eq!(
            plugin.calls(),
            ["bank", "account", "restore", "end_of_restore"]
        );
        assert_eq!(stream.calls(), ["bank", "end_of_restore"]);
    }

    #[test]
    fn enabled_when_any_notifier_is_enabled() {
        let fan_out = |accounts: bool, snapshot: bool| {
            FanOutNotifier::combine([
                Some(Recorder::wanting(false, false) as AccountsUpdateNotifier),
                Some(Recorder::wanting(accounts, snapshot) as AccountsUpdateNotifier),
            ])
            .unwrap()
        };
        assert!(fan_out(true, false).account_notifications_enabled());
        assert!(!fan_out(false, false).account_notifications_enabled());
        assert!(fan_out(false, true).snapshot_notifications_enabled());
        assert!(!fan_out(false, false).snapshot_notifications_enabled());
    }
}
