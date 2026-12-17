use crate::block_printer::BlockPrinter;
use crate::config::DevelopmentConfig;
use crate::pb;
use crate::table_alloc::TableAlloc;
use crate::utils::{convert_sol_timestamp, create_account_block};
use lazy_static::lazy_static;
use pb::sf::solana::r#type::v1::Account;
use prost_types::Timestamp;
use rustc_hash::FxHashMap as HashMap;
use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use solana_clock::BankId;
use solana_rpc_client::rpc_client::RpcClient;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Mutex, RwLock};

type BlockAccountChanges = HashMap<u64, AccountChanges>;
pub type AccountChanges = HashMap<[u8; 64], AccountWithWriteVersion>;
pub type AccountOwners = HashMap<[u8; 32], [u8; 32]>; // pubkey(32) -> owner(32)
                                                      // pubkey(32) -> composite value (slot << 25 + write_version)

pub type Transactions = HashMap<u64, Vec<ConfirmTransactionWithIndex>>;
type ProcessedSlot = HashMap<u64, bool>;

type BlockInfoMap = HashMap<u64, BlockInfo>;
type ConfirmedSlotsMap = HashMap<u64, bool>;

/// Keeps a value on its own cache lines (two, as adjacent-line prefetching pairs them), so
/// threads writing it do not slow down threads using its neighbors.
#[repr(align(128))]
#[derive(Default)]
pub struct CachePadded<T>(T);

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// Number of `PendingAccountChanges` shards, picked by pubkey.
const PENDING_SHARDS: usize = 16;

/// Account changes of the slots not sent yet, split by pubkey into shards behind their own
/// locks, so account updates arriving on different validator threads rarely wait on each
/// other. Changes are only read and purged under the state write lock, when no update runs.
pub struct PendingAccountChanges {
    shards: Vec<CachePadded<Mutex<BlockAccountChanges>>>,
    /// Slots with at least one change in any shard.
    slots: Mutex<FxHashSet<u64>>,
}

impl Default for PendingAccountChanges {
    fn default() -> Self {
        PendingAccountChanges {
            shards: (0..PENDING_SHARDS)
                .map(|_| CachePadded(Mutex::new(HashMap::default())))
                .collect(),
            slots: Mutex::new(FxHashSet::default()),
        }
    }
}

impl PendingAccountChanges {
    fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().expect("pending account changes lock poisoned")
    }

    pub fn contains_slot(&self, slot: u64) -> bool {
        Self::lock(&self.slots).contains(&slot)
    }

    /// Keeps the change unless one with a higher write version is already pending for the
    /// same owner and account in that slot. The kept change gets the writers of both when the
    /// same bank made them.
    pub fn insert(
        &self,
        slot: u64,
        owner_account_key: [u8; 64],
        mut change: AccountWithWriteVersion,
        trace: bool,
    ) {
        let mut shard =
            Self::lock(&self.shards[owner_account_key[32 + 16] as usize % PENDING_SHARDS]);
        let slot_entries = match shard.get_mut(&slot) {
            Some(slot_entries) => slot_entries,
            None => {
                if Self::lock(&self.slots).insert(slot) {
                    debug!("got some account data for slot {}", slot);
                }
                shard.entry(slot).or_default()
            }
        };

        if let Some(prev) = slot_entries.get_mut(&owner_account_key) {
            // Changes of different banks are different versions of the slot, one of which is
            // dropped before the slot is sent
            let same_bank = prev.bank_id == change.bank_id;
            if prev.write_version > change.write_version {
                if same_bank {
                    prev.writers.extend_from_slice(&change.writers);
                }
                if trace {
                    debug!(
                        "skipping slot because older version: {}, pub_key: {:?}, owner: {:?}, write_version: {}, prev_write_version: {}, deleted: {}, data_hash: {}",
                        slot, bs58::encode(change.account.address).into_string(), bs58::encode(change.account.owner).into_string(), change.write_version, prev.write_version, change.account.deleted, change.data_hash
                    );
                }
                return; // skipping older write_versions
            }
            if same_bank {
                let mut writers = std::mem::take(&mut prev.writers);
                writers.extend_from_slice(&change.writers);
                change.writers = writers;
            }
        }

        if trace {
            let data = &change.account.data;
            let data_as_hex = hex::encode(&data[..10.min(data.len())]);
            debug!("handle_account_change@{}: account {:?} owner: {:?} delete: {:?} version: {:?} Data Size: {} Data Hash: {} Data Preview: {}", slot, bs58::encode(change.account.address).into_string(), bs58::encode(change.account.owner).into_string(), change.account.deleted, change.write_version, data.len(), change.data_hash, data_as_hex);
        }

        slot_entries.insert(owner_account_key, change);
    }

    /// The pending changes of `slot`, across shards.
    fn slot_changes(&mut self, slot: u64) -> impl Iterator<Item = &AccountWithWriteVersion> {
        self.shards
            .iter_mut()
            .filter_map(move |shard| {
                shard
                    .get_mut()
                    .expect("pending account changes lock poisoned")
                    .get(&slot)
            })
            .flat_map(|changes| changes.values())
    }

    /// Moves out the pending changes of `slot`. The slot stays listed, so purging it still
    /// clears its block info.
    fn take_slot_changes(&mut self, slot: u64) -> Vec<AccountWithWriteVersion> {
        let mut changes = Vec::new();
        for shard in self.shards.iter_mut() {
            if let Some(slot_changes) = shard
                .get_mut()
                .expect("pending account changes lock poisoned")
                .get_mut(&slot)
            {
                changes.extend(slot_changes.drain().map(|(_, change)| change));
            }
        }
        changes
    }

    /// Removes the changes `bank_id` made in `slot` and returns how many there were.
    fn remove_bank_changes(&mut self, slot: u64, bank_id: BankId) -> usize {
        let mut removed = 0;
        for shard in self.shards.iter_mut() {
            if let Some(slot_changes) = shard
                .get_mut()
                .expect("pending account changes lock poisoned")
                .get_mut(&slot)
            {
                let before = slot_changes.len();
                slot_changes.retain(|_, change| change.bank_id != bank_id);
                removed += before - slot_changes.len();
            }
        }
        removed
    }

    /// Removes the slots at or below `upto` and returns them.
    fn purge_up_to(&mut self, upto: u64) -> Vec<u64> {
        let slots = self
            .slots
            .get_mut()
            .expect("pending account changes lock poisoned");
        let purged: Vec<u64> = slots.iter().copied().filter(|&slot| slot <= upto).collect();
        if purged.is_empty() {
            return purged;
        }
        slots.retain(|&slot| slot > upto);
        for shard in self.shards.iter_mut() {
            shard
                .get_mut()
                .expect("pending account changes lock poisoned")
                .retain(|&slot, _| slot > upto);
        }
        purged
    }

    pub fn min_slot(&self) -> Option<u64> {
        Self::lock(&self.slots).iter().min().copied()
    }

    pub fn slot_count(&self) -> usize {
        Self::lock(&self.slots).len()
    }

    pub fn slots_between(&self, first: u64, last: u64) -> usize {
        Self::lock(&self.slots)
            .iter()
            .filter(|&&slot| slot >= first && slot <= last)
            .count()
    }

    /// Number of pending changes and bytes of account data they hold.
    pub fn totals(&self) -> (usize, usize) {
        let mut changes = 0usize;
        let mut data_bytes = 0usize;
        for shard in &self.shards {
            for slot_changes in Self::lock(shard).values() {
                changes += slot_changes.len();
                data_bytes += slot_changes
                    .values()
                    .map(|c| c.account.data.len())
                    .sum::<usize>();
            }
        }
        (changes, data_bytes)
    }
}

impl Clone for PendingAccountChanges {
    fn clone(&self) -> Self {
        PendingAccountChanges {
            shards: self
                .shards
                .iter()
                .map(|shard| CachePadded(Mutex::new(Self::lock(shard).clone())))
                .collect(),
            slots: Mutex::new(Self::lock(&self.slots).clone()),
        }
    }
}

/// One shard per value of the pubkey byte picked by `ShardedMap::shard`.
const SHARDS: usize = 256;

/// Map keyed by pubkey, split in shards behind their own locks. Shards grow one at a time:
/// growing a hash map briefly holds both its old and new tables, which for a single map of
/// every account is tens of GB. The locks let snapshot accounts, which Agave sends from one
/// thread per CPU, be recorded in parallel.
pub struct ShardedMap<V> {
    shards: Vec<CachePadded<Mutex<ShardMap<V>>>>,
}

/// A shard's table. Its memory comes from `TableAlloc`, not the allocator: see `table_alloc`.
type ShardMap<V> = hashbrown::HashMap<[u8; 32], V, rustc_hash::FxBuildHasher, TableAlloc>;

fn new_shard<V>() -> ShardMap<V> {
    ShardMap::with_hasher_in(rustc_hash::FxBuildHasher, TableAlloc::default())
}

impl<V> Default for ShardedMap<V> {
    fn default() -> Self {
        ShardedMap {
            shards: (0..SHARDS)
                .map(|_| CachePadded(Mutex::new(new_shard())))
                .collect(),
        }
    }
}

impl<V: Clone> Clone for ShardedMap<V> {
    fn clone(&self) -> Self {
        ShardedMap {
            shards: self
                .shards
                .iter()
                .map(|shard| CachePadded(Mutex::new(lock(shard).clone())))
                .collect(),
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().expect("account cache lock poisoned")
}

/// Where the integrity check of a `ShardedMap` resumes: see [`ShardedMap::check`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckCursor {
    /// The shard under check.
    shard: usize,
    /// Entries of that shard already looked at.
    skip: usize,
}

/// What one round of the integrity check found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckRound {
    /// The shard the round looked at.
    pub shard: usize,
    /// Entries found that do not belong to the shard.
    pub misplaced: usize,
}

impl<V: Copy> ShardedMap<V> {
    #[inline]
    fn shard(key: &[u8; 32]) -> usize {
        // A middle byte: vanity pubkeys share their first bytes (base58 prefix) and suffixes
        // like pump.fun's "...pump" fix the last few, but the middle bytes stay uniform.
        key[16] as usize
    }

    #[inline]
    fn lock_shard(&self, key: &[u8; 32]) -> std::sync::MutexGuard<'_, ShardMap<V>> {
        lock(&self.shards[Self::shard(key)])
    }

    #[inline]
    pub fn get(&self, key: &[u8; 32]) -> Option<V> {
        self.lock_shard(key).get(key).copied()
    }

    #[inline]
    pub fn insert(&self, key: [u8; 32], value: V) -> Option<V> {
        self.lock_shard(&key).insert(key, value)
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|shard| lock(shard).len()).sum()
    }

    /// Entries of shard `shard` whose key does not belong there, over the whole shard: see
    /// [`check`](Self::check).
    #[cfg(test)]
    pub fn misplaced(&self, shard: usize) -> usize {
        let mut cursor = CheckCursor { shard, skip: 0 };
        self.check(&mut cursor, usize::MAX).misplaced
    }

    /// One round of the integrity check: looks at up to `limit` entries of the shard `cursor`
    /// points at, from where the last round stopped, and moves `cursor` forward, to the next
    /// shard once this one is done. Rounds visit the shards in turn, so the whole map gets
    /// checked over time without ever holding a shard for long.
    ///
    /// A key is placed by one of its bytes, so a key in the wrong shard means the table's memory
    /// changed behind the plugin's back, as when the kernel dropped pages of it (see
    /// `table_alloc`): the entries that were there are gone, and the ones found are
    /// unreachable. An all-zero key is the System program's and belongs in shard 0, once: the
    /// entry a lookup reaches is legitimate, any other all-zero key is a zeroed entry.
    ///
    /// Entries inserted meanwhile may move the ones not yet looked at, so a round can skip or
    /// repeat a few; the check is a watchdog, not an audit. Each entry is judged on its own in
    /// the round that sees it, so a repeat never turns a healthy shard into a finding.
    pub fn check(&self, cursor: &mut CheckCursor, limit: usize) -> CheckRound {
        debug_assert!(limit > 0, "a round of zero entries never moves on");
        let shard = cursor.shard;
        let mut misplaced = 0usize;
        let mut scanned = 0usize;
        {
            let table = lock(&self.shards[shard]);
            let zero_key = [0u8; 32];
            // The one all-zero key a lookup reaches, by address: a second one, unreachable,
            // lives at another address.
            let reachable_zero = table
                .get_key_value(&zero_key)
                .map(|(key, _)| std::ptr::from_ref(key));
            // Skipping reads the control bytes only, not the keys.
            for key in table.keys().skip(cursor.skip).take(limit) {
                scanned += 1;
                if Self::shard(key) != shard
                    || (*key == zero_key && Some(std::ptr::from_ref(key)) != reachable_zero)
                {
                    misplaced += 1;
                }
            }
        }
        if scanned < limit {
            *cursor = CheckCursor {
                shard: (shard + 1) % SHARDS,
                skip: 0,
            };
        } else {
            cursor.skip += scanned;
        }
        CheckRound { shard, misplaced }
    }

    /// Converts the shards on a few threads, each dropping a source shard once converted, so
    /// the conversion never holds more than one extra shard per thread.
    fn convert<W: Send>(self, convert: impl Fn(V) -> Option<W> + Sync) -> ShardedMap<W>
    where
        V: Send,
    {
        const THREADS: usize = 8;
        let mut sources: Vec<Option<ShardMap<V>>> = self
            .shards
            .into_iter()
            .map(|shard| Some(shard.0.into_inner().expect("account cache lock poisoned")))
            .collect();
        let mut converted: Vec<Option<ShardMap<W>>> = (0..SHARDS).map(|_| None).collect();
        let chunk = SHARDS.div_ceil(THREADS);
        std::thread::scope(|scope| {
            for (sources, converted) in sources.chunks_mut(chunk).zip(converted.chunks_mut(chunk)) {
                let convert = &convert;
                scope.spawn(move || {
                    for (source, converted) in sources.iter_mut().zip(converted.iter_mut()) {
                        let source = source.take().expect("shard converted once");
                        let mut shard = new_shard();
                        shard.reserve(source.len());
                        shard.extend(
                            source
                                .into_iter()
                                .filter_map(|(key, value)| Some((key, convert(value)?))),
                        );
                        shard.shrink_to_fit();
                        *converted = Some(shard);
                    }
                });
            }
        });
        ShardedMap {
            shards: converted
                .into_iter()
                .map(|shard| CachePadded(Mutex::new(shard.expect("every shard converted"))))
                .collect(),
        }
    }
}

/// Packed to 12 bytes: the cache holds one per account on the chain.
#[derive(Clone, Copy)]
#[repr(C, packed)]
struct CachedAccount {
    owner_id: u32,
    data_hash: u64,
}

/// `StartupAccount::owner_id` of an account with a startup version but no cached data hash.
const NO_OWNER: u32 = u32::MAX;

/// Cache entry during startup, which also holds the newest snapshot version seen for the
/// account so the pubkey is stored once instead of in a second map.
#[derive(Clone, Copy)]
#[repr(C, packed)]
struct StartupAccount {
    owner_id: u32,
    data_hash: u64,
    version: u64,
    has_version: bool,
}

enum Accounts {
    Startup {
        accounts: ShardedMap<StartupAccount>,
        cached: AtomicUsize,
        versions: AtomicUsize,
    },
    Running(ShardedMap<CachedAccount>),
}

impl Clone for Accounts {
    fn clone(&self) -> Self {
        match self {
            Accounts::Startup {
                accounts,
                cached,
                versions,
            } => Accounts::Startup {
                accounts: accounts.clone(),
                cached: AtomicUsize::new(cached.load(AtomicOrdering::Relaxed)),
                versions: AtomicUsize::new(versions.load(AtomicOrdering::Relaxed)),
            },
            Accounts::Running(accounts) => Accounts::Running(accounts.clone()),
        }
    }
}

/// Owners, stored once and referenced by index.
#[derive(Default, Clone)]
struct Owners {
    owners: Vec<[u8; 32]>,
    ids: HashMap<[u8; 32], u32>,
}

/// Owner and data hash of the last sent version of every account, keyed by pubkey. An account
/// has one owner at a time, so a data hash is only returned when the owner asked for matches.
/// Owners are programs, few enough to be stored once and referenced by index.
///
/// Until `end_startup`, it also tracks the newest snapshot version received per account.
pub struct AccountCache {
    accounts: Accounts,
    owners: RwLock<Owners>,
}

impl Clone for AccountCache {
    fn clone(&self) -> Self {
        AccountCache {
            accounts: self.accounts.clone(),
            owners: RwLock::new(self.owners.read().expect("owners lock poisoned").clone()),
        }
    }
}

impl Default for AccountCache {
    fn default() -> Self {
        AccountCache {
            accounts: Accounts::Startup {
                accounts: ShardedMap::default(),
                cached: AtomicUsize::new(0),
                versions: AtomicUsize::new(0),
            },
            owners: RwLock::new(Owners::default()),
        }
    }
}

impl AccountCache {
    fn owner_id(&self, owner: [u8; 32]) -> u32 {
        if let Some(&id) = self
            .owners
            .read()
            .expect("owners lock poisoned")
            .ids
            .get(&owner)
        {
            return id;
        }
        let mut owners = self.owners.write().expect("owners lock poisoned");
        if let Some(&id) = owners.ids.get(&owner) {
            return id;
        }
        let id = u32::try_from(owners.owners.len())
            .ok()
            .filter(|&id| id != NO_OWNER)
            .expect("more than u32::MAX - 1 distinct owners");
        owners.owners.push(owner);
        owners.ids.insert(owner, id);
        id
    }

    /// Id of `owner` if it was ever cached, without adding it.
    fn existing_owner_id(&self, owner: &[u8; 32]) -> Option<u32> {
        self.owners
            .read()
            .expect("owners lock poisoned")
            .ids
            .get(owner)
            .copied()
    }

    /// Owner id and data hash of the account, in one lookup.
    #[inline]
    fn get_ids(&self, address: &[u8; 32]) -> Option<(u32, u64)> {
        match &self.accounts {
            Accounts::Running(accounts) => {
                let cached = accounts.get(address)?;
                Some((cached.owner_id, cached.data_hash))
            }
            Accounts::Startup { accounts, .. } => {
                let cached = accounts.get(address)?;
                if cached.owner_id == NO_OWNER {
                    None
                } else {
                    Some((cached.owner_id, cached.data_hash))
                }
            }
        }
    }

    /// Owner and data hash of the account, in one lookup.
    #[inline]
    pub fn get(&self, address: &[u8; 32]) -> Option<([u8; 32], u64)> {
        let (owner_id, data_hash) = self.get_ids(address)?;
        let owner = self.owners.read().expect("owners lock poisoned").owners[owner_id as usize];
        Some((owner, data_hash))
    }

    #[inline]
    pub fn owner(&self, address: &[u8; 32]) -> Option<[u8; 32]> {
        self.get(address).map(|(owner, _)| owner)
    }

    #[inline]
    pub fn data_hash(&self, owner: &[u8; 32], address: &[u8; 32]) -> Option<u64> {
        match self.get(address)? {
            (cached_owner, data_hash) if &cached_owner == owner => Some(data_hash),
            _ => None,
        }
    }

    pub fn insert(&self, owner: [u8; 32], address: [u8; 32], data_hash: u64) {
        let owner_id = self.owner_id(owner);
        match &self.accounts {
            Accounts::Running(accounts) => {
                accounts.insert(
                    address,
                    CachedAccount {
                        owner_id,
                        data_hash,
                    },
                );
            }
            Accounts::Startup {
                accounts, cached, ..
            } => {
                let mut shard = accounts.lock_shard(&address);
                match shard.get_mut(&address) {
                    Some(entry) => {
                        if entry.owner_id == NO_OWNER {
                            cached.fetch_add(1, AtomicOrdering::Relaxed);
                        }
                        entry.owner_id = owner_id;
                        entry.data_hash = data_hash;
                    }
                    None => {
                        cached.fetch_add(1, AtomicOrdering::Relaxed);
                        shard.insert(
                            address,
                            StartupAccount {
                                owner_id,
                                data_hash,
                                version: 0,
                                has_version: false,
                            },
                        );
                    }
                }
            }
        }
    }

    /// Removes the account only if it is cached under `owner`: a deletion reported under a
    /// previous owner must not drop the entry of the current one.
    pub fn remove(&self, owner: &[u8; 32], address: &[u8; 32]) {
        if let Some(owner_id) = self.existing_owner_id(owner) {
            self.remove_if(address, |cached_owner_id| cached_owner_id == owner_id);
        }
    }

    pub fn remove_address(&self, address: &[u8; 32]) {
        self.remove_if(address, |_| true);
    }

    fn remove_if(&self, address: &[u8; 32], matches: impl Fn(u32) -> bool) {
        match &self.accounts {
            Accounts::Running(accounts) => {
                let mut shard = accounts.lock_shard(address);
                if shard
                    .get(address)
                    .is_some_and(|entry| matches(entry.owner_id))
                {
                    shard.remove(address);
                }
            }
            Accounts::Startup {
                accounts, cached, ..
            } => {
                let mut shard = accounts.lock_shard(address);
                let Some(entry) = shard.get_mut(address) else {
                    return;
                };
                if entry.owner_id == NO_OWNER || !matches(entry.owner_id) {
                    return;
                }
                cached.fetch_sub(1, AtomicOrdering::Relaxed);
                if entry.has_version {
                    entry.owner_id = NO_OWNER;
                    entry.data_hash = 0;
                } else {
                    shard.remove(address);
                }
            }
        }
    }

    /// Records a snapshot version of the account and caches it, unless a version at least as
    /// new was already received. The check and the update happen under one shard lock, so
    /// versions of an account arriving on different threads resolve the same as in sequence.
    /// Gives up when startup already ended, which `set_on_startup_after_end` handles.
    pub fn set_on_startup(
        &self,
        owner: [u8; 32],
        address: [u8; 32],
        data_hash: u64,
        version: u64,
        deleted: bool,
    ) -> Result<(), ()> {
        let Accounts::Startup {
            accounts,
            cached,
            versions,
        } = &self.accounts
        else {
            return Err(());
        };
        let owner_id = if deleted {
            NO_OWNER
        } else {
            self.owner_id(owner)
        };

        let mut shard = accounts.lock_shard(&address);
        let entry = match shard.get_mut(&address) {
            Some(entry) if entry.has_version && entry.version >= version => return Ok(()),
            Some(entry) => {
                if !entry.has_version {
                    versions.fetch_add(1, AtomicOrdering::Relaxed);
                }
                entry.version = version;
                entry.has_version = true;
                entry
            }
            None => {
                versions.fetch_add(1, AtomicOrdering::Relaxed);
                shard.entry(address).or_insert(StartupAccount {
                    owner_id: NO_OWNER,
                    data_hash: 0,
                    version,
                    has_version: true,
                })
            }
        };

        let was_cached = entry.owner_id != NO_OWNER;
        entry.owner_id = owner_id;
        entry.data_hash = if deleted { 0 } else { data_hash };
        match (was_cached, deleted) {
            (false, false) => {
                cached.fetch_add(1, AtomicOrdering::Relaxed);
            }
            (true, true) => {
                cached.fetch_sub(1, AtomicOrdering::Relaxed);
            }
            _ => {}
        }
        Ok(())
    }

    /// Snapshot notifications after `end_startup` start tracking versions again from none.
    pub fn set_on_startup_after_end(
        &mut self,
        owner: [u8; 32],
        address: [u8; 32],
        data_hash: u64,
        version: u64,
        deleted: bool,
    ) {
        let accounts =
            std::mem::replace(&mut self.accounts, Accounts::Running(ShardedMap::default()));
        self.accounts = match accounts {
            Accounts::Running(accounts) => {
                let cached = accounts.len();
                Accounts::Startup {
                    accounts: accounts.convert(|entry| {
                        Some(StartupAccount {
                            owner_id: entry.owner_id,
                            data_hash: entry.data_hash,
                            version: 0,
                            has_version: false,
                        })
                    }),
                    cached: AtomicUsize::new(cached),
                    versions: AtomicUsize::new(0),
                }
            }
            startup => startup,
        };
        self.set_on_startup(owner, address, data_hash, version, deleted)
            .expect("switched to the startup layout above");
    }

    /// Drops the startup versions and switches to the smaller running layout.
    pub fn end_startup(&mut self) {
        let accounts =
            std::mem::replace(&mut self.accounts, Accounts::Running(ShardedMap::default()));
        self.accounts = match accounts {
            Accounts::Startup { accounts, .. } => Accounts::Running(accounts.convert(|entry| {
                if entry.owner_id == NO_OWNER {
                    None
                } else {
                    Some(CachedAccount {
                        owner_id: entry.owner_id,
                        data_hash: entry.data_hash,
                    })
                }
            })),
            running => running,
        };
    }

    /// Number of accounts with a startup version, zero after `end_startup`.
    pub fn startup_versions(&self) -> usize {
        match &self.accounts {
            Accounts::Startup { versions, .. } => versions.load(AtomicOrdering::Relaxed),
            Accounts::Running(_) => 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.accounts {
            Accounts::Startup { cached, .. } => cached.load(AtomicOrdering::Relaxed),
            Accounts::Running(accounts) => accounts.len(),
        }
    }

    /// One round of the integrity check, none during startup: see `ShardedMap::check`.
    pub fn check(&self, cursor: &mut CheckCursor, limit: usize) -> Option<CheckRound> {
        match &self.accounts {
            Accounts::Running(accounts) => Some(accounts.check(cursor, limit)),
            Accounts::Startup { .. } => None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

use crate::pb::sf::solana::r#type::v1::{Block, BlockHeight, Reward, UnixTimestamp};
use crate::plugins::{to_block_rewards, ConfirmTransactionWithIndex};
use bs58;
use log::{debug, error, info, warn};
use solana_rpc_client_api::client_error::{Error as ClientError, ErrorKind as ClientErrorKind};
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_BLOCK_STATUS_NOT_AVAILABLE_YET;
use solana_rpc_client_api::request::RpcError;
use solana_transaction_status::UiConfirmedBlock;

fn block_info_from_rpc(slot: u64, block: UiConfirmedBlock) -> BlockInfo {
    BlockInfo {
        timestamp: convert_sol_timestamp(block.block_time.unwrap_or_default()),
        parent_slot: block.parent_slot,
        slot,
        block_hash: block.blockhash,
        parent_hash: block.previous_blockhash,
        height: block.block_height,
        rewards: to_block_rewards(&block.rewards),
        transaction_count: block.transactions.unwrap_or_default().len() as u64,
        block_producer_time_nanos: None,
        from_rpc: true,
        bank_id: None,
    }
}

/// Agave answers this to `getBlock` for a slot whose transaction statuses are not all written,
/// which under Alpenglow means not rooted yet.
fn is_block_status_not_available_yet(err: &ClientError) -> bool {
    matches!(
        err.kind(),
        ClientErrorKind::RpcError(RpcError::RpcResponseError { code, .. })
            if *code == JSON_RPC_SERVER_ERROR_BLOCK_STATUS_NOT_AVAILABLE_YET
    )
}

use solana_commitment_config::CommitmentConfig;
use solana_rpc_client_api::config::RpcBlockConfig;
use solana_transaction_status::TransactionDetails;

#[derive(Debug, Clone, PartialEq)]
pub struct AccountFixed {
    pub address: [u8; 32],
    pub owner: [u8; 32],
    pub data: Vec<u8>,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountWithWriteVersion {
    pub account: AccountFixed,
    pub write_version: u64,
    pub data_hash: u64,
    /// Bank that wrote the change, so the changes of a bank an UpdateParent clears can be dropped.
    pub bank_id: BankId,
    /// Transactions of the bank that wrote the account in the slot, this change and the older
    /// ones it replaced.
    pub writers: AccountWriters,
}

pub type AccountWriters = SmallVec<[AccountWriter; 1]>;

/// A transaction that wrote an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountWriter {
    /// Position of the transaction in the block, from Agave.
    Index(u32),
    /// First 8 bytes of the transaction's signature (see `signature_prefix`), turned into its
    /// index when the slot is sent, once all its transactions are known.
    SignaturePrefix(u64),
}

/// The first 8 bytes of a signature, which identify a transaction within its slot.
/// Signatures are effectively random, so two transactions of a slot share a prefix with a
/// probability around 10^-12 for 10,000 transactions; `transaction_indexes_by_signature`
/// detects it and leaves both out rather than guess.
pub fn signature_prefix(signature: &[u8]) -> u64 {
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&signature[..8]);
    u64::from_le_bytes(prefix)
}

lazy_static! {
    pub static ref BLOCK_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());
    pub static ref ACC_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());
}

#[derive(Default, Clone)]
pub struct BlockInfo {
    pub slot: u64,
    pub parent_slot: u64,
    pub block_hash: String,
    pub parent_hash: String,
    pub timestamp: Timestamp,
    pub height: Option<u64>,
    pub rewards: Vec<Reward>,
    pub transaction_count: u64,
    /// From the Alpenglow block footer, which Agave notifies separately from the block metadata.
    pub block_producer_time_nanos: Option<u64>,
    /// Block info fetched from RPC, for a slot whose notifications were never received.
    pub from_rpc: bool,
    /// Bank whose block metadata this is. None for block info fetched from RPC.
    pub bank_id: Option<BankId>,
}

impl BlockInfo {
    /// The footer time when the block has one, else the whole-second block time.
    pub fn timestamp_nanos(&self) -> i64 {
        match self.block_producer_time_nanos {
            Some(nanos) => nanos as i64,
            None => self.timestamp.seconds * 1_000_000_000,
        }
    }

    pub fn firehose_timestamp(&self) -> Timestamp {
        let nanos = self.timestamp_nanos();
        Timestamp {
            seconds: nanos.div_euclid(1_000_000_000),
            nanos: nanos.rem_euclid(1_000_000_000) as i32,
        }
    }
}

const DEFAULT_RPC_BLOCK_CONFIG: RpcBlockConfig = RpcBlockConfig {
    encoding: None,
    transaction_details: Some(TransactionDetails::Signatures),
    rewards: Some(true),
    commitment: Some(CommitmentConfig::confirmed()),
    // Only enforced by getBlock when transaction_details asks for Full or Accounts.
    max_supported_transaction_version: Some(1),
};

// Aligned so the state lock's word, written by every callback, sits on its own cache lines
#[repr(align(128))]
pub struct State {
    pub initialized: bool, // passed the first received blockmeta

    pub first_received_blockmeta: Option<u64>,
    pub first_block_to_process: Option<u64>,

    pub last_sent_block: Option<u64>,

    pub cursor: Option<u64>,
    pub lib: Option<u64>,

    pub block_account_changes: PendingAccountChanges,

    pub account_cache: AccountCache, // only updated when we print the block

    pub block_infos: BlockInfoMap,
    pub confirmed_slots: ConfirmedSlotsMap,
    /// Banks cleared by an Alpenglow UpdateParent, with their slot. Their transactions and
    /// account updates can still arrive after the UpdateParent, on other validator threads.
    pub cleared_banks: HashMap<BankId, u64>,
    /// Banks Agave created, froze or confirmed for each slot. A slot has more than one when
    /// Agave replays it again in a new bank: a slot number the Alpenglow migration purged and
    /// an Alpenglow block reused, or another version of a duplicate block.
    pub slot_banks: HashMap<u64, Vec<BankId>>,
    /// Bank of each confirmed slot, from its Confirmed notification.
    pub confirmed_banks: HashMap<u64, BankId>,
    /// Footer times, with their bank, received before the block info of their bank.
    pub block_producer_times: HashMap<u64, (BankId, u64)>,
    /// Lowest slot a block footer was received for. Every block after it is an Alpenglow
    /// block, and Agave rejects an Alpenglow block without a footer.
    pub first_footer_slot: Option<u64>,
    /// Slots whose `getBlock` answered BlockStatusNotAvailableYet. Under Alpenglow, Agave serves
    /// a confirmed block only once it has rooted it, so they are fetched again on the Rooted
    /// that reaches them instead of on every block metadata.
    pub rpc_blocks_waiting_for_root: BTreeSet<u64>,

    pub with_block: bool,
    //with_account: bool,
    /// Filled under the shared state lock by `try_set_transaction`.
    pub transactions: CachePadded<Mutex<Transactions>>,
    pub processed_slots: ProcessedSlot,

    pub cursor_path: String,
    pub dev_config: DevelopmentConfig,

    /// Slot of the last `memory stats` log line.
    pub last_stats_slot: u64,
    /// Where the account cache integrity check, run with the memory stats, resumes.
    pub cache_check: CheckCursor,
    /// Transactions received for a slot at or below `last_sent_block`, which are never sent.
    pub late_transactions: AtomicU64,
    /// Account updates received for a slot at or below `last_sent_block`.
    pub late_account_updates: AtomicU64,
    /// See `Config::release_free_memory`.
    pub release_free_memory: bool,

    local_rpc_client: Option<RpcClient>,
    remote_rpc_client: Option<RpcClient>,
    block_printer: BlockPrinter,
}

const MEMORY_STATS_INTERVAL_SLOTS: u64 = 100;
/// Account cache entries looked at by each round of the integrity check, under the state lock:
/// 262,144 entries of 44 bytes, 11.5 MB, a few milliseconds. Mainnet held 1,240,021,099
/// accounts at slot 482,633,048, 4,843,832 per shard: 19 rounds per shard, 4,864 rounds for the
/// whole cache, 486,400 slots, about 54 hours at 400 ms per slot.
const CACHE_CHECK_ENTRIES_PER_ROUND: usize = 1 << 18;

impl State {
    pub fn new(
        local_rpc_client: RpcClient,
        remote_rpc_client: RpcClient,
        cursor: Option<u64>,
        cursor_path: String,
        block_printer: BlockPrinter,
        with_block: bool,
        dev_config: DevelopmentConfig,
    ) -> Self {
        State {
            cursor,
            first_block_to_process: if dev_config.force_send { Some(0) } else { None },
            first_received_blockmeta: if dev_config.force_send { Some(0) } else { None },
            lib: None,
            initialized: false,

            block_account_changes: PendingAccountChanges::default(),
            account_cache: AccountCache::default(),
            block_infos: HashMap::default(),
            confirmed_slots: HashMap::default(),
            cleared_banks: HashMap::default(),
            slot_banks: HashMap::default(),
            confirmed_banks: HashMap::default(),
            block_producer_times: HashMap::default(),
            first_footer_slot: None,
            rpc_blocks_waiting_for_root: BTreeSet::new(),
            last_sent_block: None,

            transactions: CachePadded(Mutex::new(HashMap::default())),
            processed_slots: HashMap::default(),

            last_stats_slot: 0,
            cache_check: CheckCursor::default(),
            late_transactions: AtomicU64::new(0),
            late_account_updates: AtomicU64::new(0),
            release_free_memory: false,

            local_rpc_client: Some(local_rpc_client),
            remote_rpc_client: Some(remote_rpc_client),
            cursor_path,
            block_printer,
            with_block,
            dev_config,
        }
    }

    /// Internal copy for testing purposes, cannot clone RpcClient nor
    /// BlockPrinter which are set respectively to None and a new instance.
    pub(crate) fn internal_copy(&self) -> State {
        State {
            initialized: self.initialized,
            first_received_blockmeta: self.first_received_blockmeta,
            first_block_to_process: self.first_block_to_process,
            last_sent_block: self.last_sent_block,
            cursor: self.cursor,
            lib: self.lib,
            block_account_changes: self.block_account_changes.clone(),
            account_cache: self.account_cache.clone(),
            block_infos: self.block_infos.clone(),
            confirmed_slots: self.confirmed_slots.clone(),
            cleared_banks: self.cleared_banks.clone(),
            slot_banks: self.slot_banks.clone(),
            confirmed_banks: self.confirmed_banks.clone(),
            block_producer_times: self.block_producer_times.clone(),
            first_footer_slot: self.first_footer_slot,
            rpc_blocks_waiting_for_root: self.rpc_blocks_waiting_for_root.clone(),
            with_block: self.with_block,
            transactions: CachePadded(Mutex::new(self.transactions.lock().unwrap().clone())),
            processed_slots: self.processed_slots.clone(),
            cursor_path: self.cursor_path.clone(),
            dev_config: self.dev_config.clone(),
            last_stats_slot: self.last_stats_slot,
            cache_check: self.cache_check,
            late_transactions: AtomicU64::new(self.late_transactions.load(AtomicOrdering::Relaxed)),
            late_account_updates: AtomicU64::new(
                self.late_account_updates.load(AtomicOrdering::Relaxed),
            ),
            release_free_memory: self.release_free_memory,

            // Cannot clone those
            local_rpc_client: None,
            remote_rpc_client: None,
            block_printer: BlockPrinter::new(None, None, true),
        }
    }

    fn set_last_finalized_block_from_rpc(&mut self) {
        let commitment_config = CommitmentConfig::finalized();
        match self
            .local_rpc_client
            .as_ref()
            .expect("local_rpc_client not set")
            .get_slot_with_commitment(commitment_config)
        {
            Ok(lib_num) => {
                info!("Block lib received from rpc client: {}", lib_num);
                self.lib = Some(lib_num);
                if let Some(cursor) = self.cursor {
                    if lib_num > cursor {
                        info!(
                            "ignoring cursor {} because LIB {} is greater",
                            cursor, lib_num
                        );
                        self.cursor = None;
                        self.first_block_to_process = None; // it would have been set by the cursor, we get rid of it too
                    }
                }
            }
            Err(e) => {
                info!("Error getting lib num from rpc client: {}", e);
            }
        }
    }

    pub fn set_lib(&mut self, slot: u64, trace: bool) {
        self.lib = Some(slot);
        self.retry_rpc_blocks_rooted_by(slot, trace);
    }

    /// Fetches again the blocks RPC did not serve before `root` was rooted.
    fn retry_rpc_blocks_rooted_by(&mut self, root: u64, trace: bool) {
        let rooted: Vec<u64> = self
            .rpc_blocks_waiting_for_root
            .range(..=root)
            .copied()
            .collect();
        for slot in rooted {
            self.rpc_blocks_waiting_for_root.remove(&slot);
            if !self.has_block_info(slot) {
                info!(
                    "slot {} is rooted, fetching its block info from rpc again",
                    slot
                );
                self.cache_block_from_rpc(slot, trace);
            }
        }
    }

    fn get_lib(&self) -> Option<u64> {
        self.lib
    }

    pub fn cache_block_from_rpc(&mut self, slot: u64, trace: bool) {
        if self.rpc_blocks_waiting_for_root.contains(&slot) {
            return;
        }
        let started = std::time::Instant::now();
        self.fetch_block_from_rpc(slot, trace);
        crate::stats::RPC_BLOCK_FETCH.record_since(started);
    }

    fn fetch_block_from_rpc(&mut self, slot: u64, trace: bool) {
        let local_err = match self
            .local_rpc_client
            .as_ref()
            .expect("local_rpc_client not set")
            .get_block_with_config(slot, DEFAULT_RPC_BLOCK_CONFIG)
        {
            Ok(block) => {
                debug!("Block Info fetched locally for slot {}", slot);
                self.set_block_info(block_info_from_rpc(slot, block), trace);
                return;
            }
            Err(err) => err,
        };
        match self
            .remote_rpc_client
            .as_ref()
            .expect("remote_rpc_client not set")
            .get_block_with_config(slot, DEFAULT_RPC_BLOCK_CONFIG)
        {
            Ok(block) => {
                debug!("Block Info fetched remotely for slot {}", slot);
                self.set_block_info(block_info_from_rpc(slot, block), trace);
            }
            Err(remote_err) => {
                if is_block_status_not_available_yet(&local_err) {
                    info!(
                        "block info of slot {} not available from rpc until the slot is rooted, waiting for its Rooted (remote: {})",
                        slot, remote_err
                    );
                    self.rpc_blocks_waiting_for_root.insert(slot);
                } else {
                    debug!(
                        "cannot fetch block info of slot {} from rpc (local: {}, remote: {})",
                        slot, local_err, remote_err
                    );
                }
            }
        }
    }

    pub fn ordered_confirmed_slots_upto(&self, slot: u64) -> Vec<u64> {
        // Collect all keys from confirmed_slots that are less than the given slot
        let mut slots: Vec<u64> = self
            .confirmed_slots
            .keys()
            .cloned()
            .filter(|&x| x <= slot)
            .collect();
        slots.sort();
        slots
    }

    fn add_missing_slots_to_confirmed_slots(
        &mut self,
        last_sent: u64,
        parent_slot: u64,
        trace: bool,
    ) -> bool {
        let mut i = parent_slot;
        while i > last_sent {
            match self.block_infos.get(&i) {
                Some(bi) => {
                    if self.confirmed_slots.insert(i, true).is_none() {
                        info!("added missing slot {} to confirmed_slots", i);
                    };
                    i = bi.parent_slot;
                }
                None => {
                    self.cache_block_from_rpc(i, trace);
                    match self.block_infos.get(&i) {
                        Some(bi) => {
                            if self.confirmed_slots.insert(i, true).is_none() {
                                info!("added missing slot {} to confirmed_slots", i);
                            };
                            i = bi.parent_slot;
                        }
                        None => {
                            warn!("Failed to get block info for slot {} while adding missing slots to confirmed_slots", i);
                            return false;
                        }
                    }
                }
            }
        }
        i == last_sent
    }

    // should_skip_slot skips when not initialized and below target block

    pub fn set_confirmed_slot(&mut self, slot: u64, trace: bool) {
        if let Some(cursor) = self.cursor {
            if self.first_block_to_process.is_none() {
                if slot >= cursor {
                    self.first_block_to_process = Some(slot);
                    info!("setting first_block_to_process: {}", slot - 1);
                }
            }
        }
        debug!("set_confirmed_slot: {}", slot);
        self.confirmed_slots.insert(slot, true);

        if self.is_ready(slot) {
            if let Err(e) = self.process_upto(trace, slot) {
                panic!(
                    "process_upto failed after set_confirmed_slot({}): {}",
                    slot, e
                )
            }
        }
    }

    // A Confirmed can arrive after the slot went out through the missing parent path: Agave
    // holds it back until the slot's bank freezes, and later slots can be confirmed meanwhile.
    // Taking it would send the slot again or leave it in `confirmed_slots` without block info,
    // which stops `process_upto` for good.
    pub fn set_confirmed_slot_unless_sent(&mut self, slot: u64, trace: bool) {
        if let Some(last_sent) = self.last_sent_block {
            if slot <= last_sent {
                info!(
                    "ignoring confirmed slot {} at or below last sent block {}",
                    slot, last_sent
                );
                return;
            }
        }
        self.set_confirmed_slot(slot, trace);
    }

    pub fn has_block_info(&self, slot: u64) -> bool {
        self.block_infos.get(&slot).is_some()
    }

    pub fn is_ready(&self, slot: u64) -> bool {
        if self.confirmed_slots.get(&slot).is_none() {
            return false;
        }
        match self.block_infos.get(&slot) {
            None => false,
            Some(blk) => {
                if let (Some(&confirmed), Some(bank_id)) =
                    (self.confirmed_banks.get(&slot), blk.bank_id)
                {
                    if confirmed != bank_id {
                        debug!(
                            "slot {} is confirmed in bank {}, waiting for its block info (have bank {})",
                            slot, confirmed, bank_id
                        );
                        return false;
                    }
                }
                if blk.block_producer_time_nanos.is_none()
                    && !blk.from_rpc
                    && self.first_footer_slot.is_some_and(|first| slot > first)
                {
                    debug!("slot {} is confirmed, waiting for its block footer", slot);
                    return false;
                }
                if !self.with_block {
                    return true; // if we only track account changes, we don't need to count the transactions
                }
                if let Some(trxs) = self.transactions.lock().unwrap().get(&slot) {
                    let replaced = self.replaced_banks(slot);
                    let received = if replaced.is_empty() {
                        trxs.len()
                    } else {
                        trxs.iter()
                            .filter(|tx| !replaced.contains(&tx.bank_id))
                            .count()
                    } as u64;
                    if blk.transaction_count == received {
                        true
                    } else {
                        debug!(
                            "slot {} has {} transactions, but {} were received, waiting for more",
                            slot, blk.transaction_count, received
                        );
                        {
                            false
                        }
                    }
                } else {
                    if blk.transaction_count == 0 {
                        return true;
                    }
                    debug!(
                        "slot {} has no transactions, but is confirmed, waiting for transactions",
                        slot
                    );
                    false
                }
            }
        }
    }

    /// Records a bank Agave created, froze or confirmed for `slot`.
    pub fn add_slot_bank(&mut self, slot: u64, bank_id: BankId) {
        let banks = self.slot_banks.entry(slot).or_default();
        if !banks.contains(&bank_id) {
            banks.push(bank_id);
        }
    }

    /// Records the bank of a Confirmed notification, unless its slot was already sent.
    pub fn set_confirmed_bank(&mut self, slot: u64, bank_id: BankId) {
        if self
            .last_sent_block
            .is_some_and(|last_sent| slot <= last_sent)
        {
            return;
        }
        self.add_slot_bank(slot, bank_id);
        self.confirmed_banks.insert(slot, bank_id);
    }

    /// The bank whose data is sent for `slot`: the confirmed one, else the one whose block
    /// metadata came last. None when neither is known, as for block info fetched from RPC.
    fn kept_bank(&self, slot: u64) -> Option<BankId> {
        self.confirmed_banks
            .get(&slot)
            .copied()
            .or_else(|| self.block_infos.get(&slot).and_then(|info| info.bank_id))
    }

    /// The banks Agave announced for `slot` other than the kept one. Data from a bank Agave
    /// never announced for the slot is kept.
    fn replaced_banks(&self, slot: u64) -> Vec<BankId> {
        let Some(kept) = self.kept_bank(slot) else {
            return Vec::new();
        };
        match self.slot_banks.get(&slot) {
            Some(banks) => banks.iter().copied().filter(|&bank| bank != kept).collect(),
            None => Vec::new(),
        }
    }

    /// Drops the transactions and account changes of the banks `slot` was replayed away from.
    /// After the Alpenglow migration purges its vote-only blocks, Agave sends no notification,
    /// and an Alpenglow block can reuse the slot number.
    fn drop_replaced_banks(&mut self, slot: u64) {
        let replaced = self.replaced_banks(slot);
        if replaced.is_empty() {
            return;
        }
        let kept = self
            .kept_bank(slot)
            .expect("replaced banks imply a kept bank");

        let mut dropped_changes = 0;
        for &bank_id in &replaced {
            dropped_changes += self
                .block_account_changes
                .remove_bank_changes(slot, bank_id);
        }
        let mut dropped_transactions = 0;
        if let Some(transactions) = self.transactions.get_mut().unwrap().get_mut(&slot) {
            let before = transactions.len();
            transactions.retain(|tx| !replaced.contains(&tx.bank_id));
            dropped_transactions = before - transactions.len();
        }
        if dropped_changes > 0 || dropped_transactions > 0 {
            warn!(
                "slot {} keeps bank {}, dropped {} transactions and {} account changes of replaced banks {:?}",
                slot, kept, dropped_transactions, dropped_changes, replaced
            );
        }
    }

    /// Drops what a bank cleared by an Alpenglow UpdateParent sent for its slot. Agave replays
    /// the slot again in a new bank, whose notifications may already be here, so only the
    /// cleared bank's are removed.
    pub fn clear_bank(&mut self, slot: u64, bank_id: BankId) {
        info!(
            "clearing bank {} of slot {} after an UpdateParent",
            bank_id, slot
        );
        self.cleared_banks.insert(bank_id, slot);
        self.block_account_changes
            .remove_bank_changes(slot, bank_id);
        if let Some(transactions) = self.transactions.get_mut().unwrap().get_mut(&slot) {
            transactions.retain(|tx| tx.bank_id != bank_id);
        }
    }

    /// Sets the footer time of `bank_id`'s block. Agave sends the footer during replay and the
    /// block info when the bank freezes, so a replacement bank's footer can arrive while the
    /// slot still holds the block info of the bank it replaces: it waits for its own.
    pub fn set_block_producer_time(&mut self, slot: u64, bank_id: BankId, nanos: u64, trace: bool) {
        if self
            .last_sent_block
            .is_some_and(|last_sent| slot <= last_sent)
        {
            debug!(
                "ignoring block footer of slot {} at or below last sent block",
                slot
            );
            return;
        }
        if self.first_footer_slot.is_none_or(|first| slot < first) {
            info!("block footer received for slot {}", slot);
            self.first_footer_slot = Some(slot);
        }
        match self.block_infos.get_mut(&slot) {
            Some(block_info) if block_info.bank_id.is_none_or(|bank| bank == bank_id) => {
                block_info.block_producer_time_nanos = Some(nanos)
            }
            _ => {
                self.block_producer_times.insert(slot, (bank_id, nanos));
                return;
            }
        }

        if self.is_ready(slot) {
            if let Err(e) = self.process_upto(trace, slot) {
                panic!(
                    "process_upto failed after set_block_producer_time({}): {}",
                    slot, e
                )
            }
        }
    }

    pub fn set_block_info(&mut self, mut block_info: BlockInfo, trace: bool) {
        let slot = block_info.slot;
        if let Some(&(bank_id, nanos)) = self.block_producer_times.get(&slot) {
            if block_info.bank_id.is_none_or(|bank| bank == bank_id) {
                self.block_producer_times.remove(&slot);
                block_info.block_producer_time_nanos = Some(nanos);
            }
        }
        if let Some(bank_id) = block_info.bank_id {
            self.add_slot_bank(slot, bank_id);
        }
        if slot >= self.last_stats_slot + MEMORY_STATS_INTERVAL_SLOTS {
            self.last_stats_slot = slot;
            self.log_memory_stats(slot);
        }
        if self.lib.is_none() {
            // this may set the cursor to none
            self.set_last_finalized_block_from_rpc();
        }
        if self.first_received_blockmeta.is_none() {
            self.first_received_blockmeta = Some(slot);
            info!(
                "first blockmeta received at slot {}, cursor={:?}, lib={:?}, account_hash_count={}",
                slot,
                self.cursor,
                self.lib,
                self.account_cache.len()
            );
            if self.cursor.is_none() {
                // usually because the lib has been set from rpc
                info!("setting first_block_to_process to: {} (no cursor)", slot);
                self.first_block_to_process = Some(slot);

                if slot != 0 {
                    // since we don't send these blocks, we apply their changes to the cache manually
                    self.apply_changes_upto(trace, slot - 1);

                    info!("purging blocks up to {} after first blockmeta", slot - 1);
                    self.purge_blocks_up_to(slot - 1);
                }
            }
        }
        debug!(
            "setting block info for slot {}, hash {}",
            slot, block_info.block_hash
        );
        self.block_infos.insert(slot, block_info);

        // if we get block_info for block 25, but we have 'confirmed blocks' 20 to 24, we'll fetch their block_info from RPC, which is a bit costly but prevents being stuck forever. This happens in rare cases, mostly upon startup
        for slot in self.ordered_confirmed_slots_upto(slot) {
            if !self.has_block_info(slot) {
                self.cache_block_from_rpc(slot, trace);
            }
        }

        if self.is_ready(slot) {
            if let Err(e) = self.process_upto(trace, slot) {
                panic!("process_upto failed after set_block_info({}): {}", slot, e)
            }
        }
    }

    // set_account_on_startup populates the account caches on startup
    pub fn set_account_on_startup(
        &mut self,
        pub_key: &[u8],
        owner: &[u8],
        data_hash: u64,
        slot: u64,
        write_version: u64,
        deleted: bool,
    ) {
        // Convert to fixed-length arrays (Solana pubkeys are always 32 bytes)
        let mut pub_key_fixed = [0u8; 32];
        let mut owner_fixed = [0u8; 32];

        // SAFETY: Both pub_key and owner are guaranteed to be 32 bytes (Solana pubkey size)
        // and pub_key_fixed/owner_fixed are also 32 bytes, so this is safe
        unsafe {
            std::ptr::copy_nonoverlapping(pub_key.as_ptr(), pub_key_fixed.as_mut_ptr(), 32);
            std::ptr::copy_nonoverlapping(owner.as_ptr(), owner_fixed.as_mut_ptr(), 32);
        }

        // Using left shift by 25 bits to pack slot and write_version into a u64:
        // 1) Assumed max write_version: 2^25 - 1 = 33,554,431 (~33.5M)
        //    This is well above the observed max of ~10K write_versions per slot
        // 2) Max slot considering u64: (2^64 - 1) >> 25 = 2^39 - 1 = 549,755,813,887 (~549B slots)
        //    At 400ms per slot, this supports ~6,900 years of blockchain history
        let composite_value = (slot << 25) | write_version;

        // The newest startup version wins whatever owner it has, including when it deletes
        if self
            .account_cache
            .set_on_startup(
                owner_fixed,
                pub_key_fixed,
                data_hash,
                composite_value,
                deleted,
            )
            .is_err()
        {
            self.account_cache.set_on_startup_after_end(
                owner_fixed,
                pub_key_fixed,
                data_hash,
                composite_value,
                deleted,
            );
        }
    }

    /// `set_account_on_startup` under the shared state lock. Returns false when startup
    /// already ended, which needs `set_account_on_startup` instead.
    pub fn try_set_account_on_startup(
        &self,
        pub_key: &[u8],
        owner: &[u8],
        data_hash: u64,
        slot: u64,
        write_version: u64,
        deleted: bool,
    ) -> bool {
        let mut pub_key_fixed = [0u8; 32];
        let mut owner_fixed = [0u8; 32];
        pub_key_fixed.copy_from_slice(&pub_key[..32]);
        owner_fixed.copy_from_slice(&owner[..32]);
        self.account_cache
            .set_on_startup(
                owner_fixed,
                pub_key_fixed,
                data_hash,
                (slot << 25) | write_version,
                deleted,
            )
            .is_ok()
    }

    pub fn delete_startup_info(&mut self) {
        self.account_cache.end_startup();

        // The startup layout was freed by the threads that converted it, which have exited, so
        // mimalloc would otherwise keep that memory for the life of the process
        let before = crate::heap::process_anonymous_memory();
        let started = std::time::Instant::now();
        crate::heap::release_free_memory();
        info!(
            "released free plugin memory after end of startup in {:?}: plugin_live_bytes={} process (rss_anon, swap) {:?} -> {:?}",
            started.elapsed(),
            crate::heap::live_bytes(),
            before,
            crate::heap::process_anonymous_memory()
        );
    }

    // set_account populates the caches for set_account
    /// Takes the data by value so callers can copy it before taking the state lock.
    pub fn set_account(
        &mut self,
        slot: u64,
        bank_id: BankId,
        pub_key: &[u8],
        data: impl Into<Vec<u8>>,
        owner: &[u8],
        write_version: u64,
        deleted: bool,
        data_hash: u64,
        writer: Option<AccountWriter>,
        trace: bool,
    ) {
        // purge tail data on initialization
        if !self.block_account_changes.contains_slot(slot) {
            let initializing = self.cursor.is_none() && self.first_block_to_process.is_none();
            if initializing {
                debug!("initializing: deleting blocks up to: {}", slot - 32);
                self.purge_blocks_up_to(slot - 32);
            }
        }
        self.record_account(
            slot,
            bank_id,
            pub_key,
            data.into(),
            owner,
            write_version,
            deleted,
            data_hash,
            writer,
            trace,
        );
    }

    /// `set_account` under the shared state lock, so account updates from several threads run
    /// in parallel. Gives the data back when the update needs `set_account` instead, which is
    /// only while initializing, for the first change of a slot.
    pub fn try_set_account(
        &self,
        slot: u64,
        bank_id: BankId,
        pub_key: &[u8],
        data: Vec<u8>,
        owner: &[u8],
        write_version: u64,
        deleted: bool,
        data_hash: u64,
        writer: Option<AccountWriter>,
        trace: bool,
    ) -> Result<(), Vec<u8>> {
        let initializing = self.cursor.is_none() && self.first_block_to_process.is_none();
        if initializing && !self.block_account_changes.contains_slot(slot) {
            return Err(data);
        }
        self.record_account(
            slot,
            bank_id,
            pub_key,
            data,
            owner,
            write_version,
            deleted,
            data_hash,
            writer,
            trace,
        );
        Ok(())
    }

    fn record_account(
        &self,
        slot: u64,
        bank_id: BankId,
        pub_key: &[u8],
        data: Vec<u8>,
        owner: &[u8],
        write_version: u64,
        deleted: bool,
        data_hash: u64,
        writer: Option<AccountWriter>,
        trace: bool,
    ) {
        if self.cleared_banks.contains_key(&bank_id) {
            debug!(
                "dropping account update of cleared bank {} at slot {}",
                bank_id, slot
            );
            return;
        }
        if let Some(last_sent) = self.last_sent_block {
            if last_sent >= slot {
                self.late_account_updates
                    .fetch_add(1, AtomicOrdering::Relaxed);
                error!("Received account data for slot {} which is older than the last sent block {} (owner: {:?}, account: {:?})", slot, last_sent,  bs58::encode(pub_key).into_string(), bs58::encode(owner).into_string());
            }
        }

        //create a unique key from owner and account addresses
        let mut owner_account_key = [0u8; 64];
        owner_account_key[..32].copy_from_slice(&owner[..32]);
        owner_account_key[32..].copy_from_slice(&pub_key[..32]);

        let mut address = [0u8; 32];
        let mut owner_array = [0u8; 32];
        address.copy_from_slice(&pub_key[..32]);
        owner_array.copy_from_slice(&owner[..32]);

        let awv = AccountWithWriteVersion {
            account: AccountFixed {
                address,
                owner: owner_array,
                data,
                deleted,
            },
            write_version,
            data_hash,
            bank_id,
            writers: writer.into_iter().collect(),
        };

        self.block_account_changes
            .insert(slot, owner_account_key, awv, trace);
    }

    pub fn set_transaction(
        &mut self,
        slot: u64,
        transaction: ConfirmTransactionWithIndex,
        trace: bool,
    ) {
        self.record_transaction(slot, transaction);

        if self.is_ready(slot) {
            if let Err(e) = self.process_upto(trace, slot) {
                panic!(
                    "process_upto failed after set_transaction(slot={}): {}",
                    slot, e
                )
            }
        }
    }

    /// `set_transaction` under the shared state lock, so transactions from several threads
    /// are recorded in parallel. Gives the transaction back when its slot is already
    /// confirmed: it may complete the block, which `set_transaction` then sends.
    pub fn try_set_transaction(
        &self,
        slot: u64,
        transaction: ConfirmTransactionWithIndex,
    ) -> Result<(), ConfirmTransactionWithIndex> {
        if self.confirmed_slots.contains_key(&slot) {
            return Err(transaction);
        }
        self.record_transaction(slot, transaction);
        Ok(())
    }

    fn record_transaction(&self, slot: u64, transaction: ConfirmTransactionWithIndex) {
        if self.cleared_banks.contains_key(&transaction.bank_id) {
            debug!(
                "dropping transaction of cleared bank {} at slot {}",
                transaction.bank_id, slot
            );
            return;
        }
        if self.processed_slots.get(&slot).is_some() {
            error!(
                "slot {} already processed should not receive transaction for it",
                slot
            );
        }
        if self
            .last_sent_block
            .is_some_and(|last_sent| slot <= last_sent)
        {
            self.late_transactions.fetch_add(1, AtomicOrdering::Relaxed);
        }

        let mut transactions = self.transactions.lock().unwrap();
        if let Some(txs) = transactions.get_mut(&slot) {
            txs.push(transaction);
        } else {
            debug!("inserting first transaction for slot {}", slot);
            transactions.insert(slot, vec![transaction]);
        }
    }

    fn purge_blocks_up_to(&mut self, upto: u64) {
        for block in self.block_account_changes.purge_up_to(upto) {
            self.block_infos.remove(&block);
        }
        self.cleared_banks.retain(|_, &mut slot| slot > upto);
        self.slot_banks.retain(|&slot, _| slot > upto);
        self.confirmed_banks.retain(|&slot, _| slot > upto);
        self.block_producer_times.retain(|&slot, _| slot > upto);
        self.rpc_blocks_waiting_for_root.retain(|&slot| slot > upto);

        let slots = self.confirmed_slots.keys().cloned().collect::<Vec<u64>>();
        for slot in slots {
            if slot <= upto {
                debug!("purging confirmed slot {}", slot);
                self.confirmed_slots.remove(&slot);
                if upto > 100 {
                    let processed_slot_remove = upto - 100;
                    self.processed_slots.remove(&processed_slot_remove);
                }
            }
        }

        // A slot at or below the LIB that is not confirmed by now never will be, and
        // `add_missing_slots_to_confirmed_slots` only walks back to the last sent block, so
        // the transactions of fork slots below both are never read.
        if let (Some(lib), Some(last_sent)) = (self.lib, self.last_sent_block) {
            let cutoff = lib.min(last_sent);
            self.transactions
                .get_mut()
                .unwrap()
                .retain(|&slot, _| slot > cutoff);
        }
    }

    fn apply_changes_upto(&mut self, trace: bool, slot: u64) {
        // Find the lowest slot value in block_account_changes keys
        let first_slot = self.block_account_changes.min_slot().unwrap_or(slot);

        if first_slot > slot {
            info!(
                "applying account cache changes: empty range (first_slot={} > upto={})",
                first_slot, slot
            );
            return;
        }

        let started = std::time::Instant::now();
        let pending_slots = self.block_account_changes.slots_between(first_slot, slot);
        info!(
            "applying account cache changes for slots from {} to: {} ({} slots with pending account changes, hash_count={})",
            first_slot,
            slot,
            pending_slots,
            self.account_cache.len()
        );

        let mut slots_applied = 0u64;
        let mut changes_applied = 0usize;
        // Loop through each slot from first_slot to slot (inclusive)
        for current_slot in first_slot..=slot {
            let slot_changes: Vec<&AccountWithWriteVersion> = self
                .block_account_changes
                .slot_changes(current_slot)
                .collect();
            let (_, changes) =
                filter_account_changes(&slot_changes, &self.account_cache, current_slot, trace);
            changes_applied += changes.len();
            self.apply_cache_changes(changes);
            slots_applied += 1;
        }

        info!(
            "finished applying account cache changes for slots {}..={} ({} slots, {} state changes) in {:?} (hash_count={})",
            first_slot,
            slot,
            slots_applied,
            changes_applied,
            started.elapsed(),
            self.account_cache.len()
        );
    }

    pub fn process_upto(
        &mut self,
        trace: bool,
        slot: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        debug!("processing upto slot {}", slot);
        let first_block_to_process = match self.first_block_to_process {
            Some(slot) => slot,
            None => {
                debug!(
                    "No 'first_block_to_process' yet, skipping processing for slot {}",
                    slot
                );
                return Ok(());
            }
        };

        if self.first_received_blockmeta.is_none() {
            debug!(
                "No 'first_received_blockmeta' yet, skipping processing for slot {}",
                slot
            );
            return Ok(());
        }

        let lib = match self.get_lib() {
            Some(lib) => lib,
            None => {
                debug!("No 'lib' yet, skipping processing for slot {}", slot);
                return Ok(());
            }
        };

        let is_first_send = self.last_sent_block.is_none();
        if is_first_send {
            info!(
                "process_upto first-send path: upto={} first_block_to_process={} lib={} first_blockmeta={:?} confirmed_slots={} account_hash_count={}",
                slot,
                first_block_to_process,
                lib,
                self.first_received_blockmeta,
                self.confirmed_slots.len(),
                self.account_cache.len()
            );
            // Only the slots that are not sent: the loop below filters each sent slot against
            // the cache before applying its changes, so they must not be in it already
            let catch_up_to = slot.min(first_block_to_process);
            if catch_up_to != 0 {
                self.apply_changes_upto(trace, catch_up_to - 1);
            }
            info!("process_upto: first-send init complete, marking initialized");
            self.initialized = true;
        }

        let confirmed_slots = self.ordered_confirmed_slots_upto(slot);
        if is_first_send {
            info!(
                "process_upto: considering {} confirmed slot(s) up to {}: {:?}",
                confirmed_slots.len(),
                slot,
                if confirmed_slots.len() <= 20 {
                    format!("{:?}", confirmed_slots)
                } else {
                    format!(
                        "[{}..{}] ({} total)",
                        confirmed_slots.first().copied().unwrap_or(0),
                        confirmed_slots.last().copied().unwrap_or(0),
                        confirmed_slots.len()
                    )
                }
            );
        }

        for slot in confirmed_slots {
            let must_send = slot >= first_block_to_process || self.dev_config.force_send;
            self.drop_replaced_banks(slot);

            let block_info = match self.block_infos.get(&slot) {
                None => {
                    if must_send {
                        info!("No block info for slot {} in process_upto", slot);
                        return Ok(());
                    };
                    &BlockInfo::default()
                }
                Some(bi) => bi,
            };

            if let Some(last_sent_block) = self.last_sent_block {
                if last_sent_block < block_info.parent_slot {
                    warn!(
                            "last sent block {} is not the parent of slot {}. Expecting {}. (This is a very rare case that would create a hole). Manually adding missing slots to 'confirmed_slots', they will be sent on next loop",
                            last_sent_block,
                            slot,
                            block_info.parent_slot,
                        );

                    let success =
                        self.add_missing_slots_to_confirmed_slots(last_sent_block, slot, trace);
                    if !success {
                        warn!("Failed to add all missing slots to 'confirmed_slots' between {} and {}", last_sent_block, slot);
                    }
                    break; //
                } else if last_sent_block != slot - 1 {
                    warn!("dropped slots from {} to {}", last_sent_block + 1, slot - 1);
                }
            }

            // Purged right after this slot is processed, so its data can move into the block
            let slot_changes = self.block_account_changes.take_slot_changes(slot);
            let (effective_account_changes, cache_changes) = filter_account_changes(
                &slot_changes.iter().collect::<Vec<_>>(),
                &self.account_cache,
                slot,
                trace,
            );

            if must_send {
                // A Rooted can pass a slot still waiting to go out, for example when its
                // Confirmed comes late, and Alpenglow roots right behind the head. Firehose
                // rejects a block whose LIB is above its own number.
                let lib = if lib > slot { slot } else { lib };

                let tx_count = self
                    .transactions
                    .get_mut()
                    .unwrap()
                    .get(&slot)
                    .map(|t| t.len())
                    .unwrap_or(0);
                info!(
                    "process_upto: preparing to send slot {} (account_changes={}, txs={}, parent={}, lib={})",
                    slot,
                    effective_account_changes.len(),
                    tx_count,
                    block_info.parent_slot,
                    lib
                );

                let transaction_indexes = self
                    .transactions
                    .get_mut()
                    .unwrap()
                    .get(&slot)
                    .map(|transactions| transaction_indexes_by_signature(transactions))
                    .unwrap_or_default();
                let acc_block = create_account_block(
                    filtered_accounts(
                        &effective_account_changes,
                        slot_changes,
                        &transaction_indexes,
                        slot,
                    ),
                    &block_info,
                );

                let mut transactions_with_index = self
                    .transactions
                    .get_mut()
                    .unwrap()
                    .remove(&slot)
                    .unwrap_or_else(|| vec![]);

                transactions_with_index.sort_by_key(|ti| ti.index);

                let block = compose_and_purge_block(slot, &block_info, transactions_with_index);

                let printer = &mut self.block_printer;
                let result = printer.print(&block_info, lib, block, acc_block, &self.cursor_path);
                if let Err(e) = result {
                    error!("Error printing block at {}: {}", slot, e);
                    return Err(format!("Error printing block at {}: {}", slot, e).into());
                }
                info!("process_upto: print scheduled for slot {}", slot);
                self.last_sent_block = Some(block_info.slot);
            } else {
                info!(
                    "in process_upto, not actually sending slot {}, below first_block_to_process {}. applying to cache only",
                    slot, first_block_to_process
                );
            }
            self.apply_cache_changes(cache_changes);
            self.processed_slots.insert(slot, true);
            self.purge_blocks_up_to(slot);

            if BLOCK_MUTEX.is_poisoned() || ACC_MUTEX.is_poisoned() {
                error!(
                    "process_upto: output mutex poisoned after slot {} (BLOCK_MUTEX poisoned={}, ACC_MUTEX poisoned={})",
                    slot,
                    BLOCK_MUTEX.is_poisoned(),
                    ACC_MUTEX.is_poisoned()
                );
                return Err(format!(
                    "mutex poisoned after processing slot {} (block={}, acc={})",
                    slot,
                    BLOCK_MUTEX.is_poisoned(),
                    ACC_MUTEX.is_poisoned()
                )
                .into());
            }
        }
        if is_first_send {
            info!(
                "process_upto first-send path done: last_sent_block={:?}",
                self.last_sent_block
            );
        }
        Ok(())
    }

    /// Logs the size of every map the plugin keeps between notifications, plus the
    /// fifo writes still in flight, so memory growth can be attributed to one of them.
    pub fn log_memory_stats(&mut self, slot: u64) {
        use crate::stats::{
            NOTIFY_BLOCK_METADATA, NOTIFY_TRANSACTION, PENDING_ACCOUNT_BLOCK_WRITES,
            PENDING_BLOCK_WRITES, PENDING_WRITE_BYTES, RPC_BLOCK_FETCH, STATE_LOCK_WAIT,
            UPDATE_ACCOUNT, UPDATE_SLOT_STATUS,
        };
        use std::sync::atomic::Ordering;

        let (account_changes, account_data_bytes) = self.block_account_changes.totals();

        // Counts only: this runs under the state lock
        let pending_transactions = self.transactions.lock().unwrap();
        let transactions: usize = pending_transactions.values().map(Vec::len).sum();
        let stale_transaction_slots = self.last_sent_block.map_or(0, |last_sent| {
            pending_transactions
                .keys()
                .filter(|&&s| s <= last_sent)
                .count()
        });

        info!(
            "memory stats at slot {}: last_sent_block={:?} lib={:?} \
             block_account_changes(slots={} min_slot={:?} accounts={} data_bytes={}) \
             transactions(slots={} min_slot={:?} stale_slots={} count={}) \
             block_infos={} confirmed_slots={} processed_slots={} \
             account_cache={} startup_received_slot={} \
             late_transactions={} late_account_updates={} \
             pending_writes(blocks={} account_blocks={} base64_bytes={})",
            slot,
            self.last_sent_block,
            self.lib,
            self.block_account_changes.slot_count(),
            self.block_account_changes.min_slot(),
            account_changes,
            account_data_bytes,
            pending_transactions.len(),
            pending_transactions.keys().min(),
            stale_transaction_slots,
            transactions,
            self.block_infos.len(),
            self.confirmed_slots.len(),
            self.processed_slots.len(),
            self.account_cache.len(),
            self.account_cache.startup_versions(),
            self.late_transactions.load(Ordering::Relaxed),
            self.late_account_updates.load(Ordering::Relaxed),
            PENDING_BLOCK_WRITES.load(Ordering::Relaxed),
            PENDING_ACCOUNT_BLOCK_WRITES.load(Ordering::Relaxed),
            PENDING_WRITE_BYTES.load(Ordering::Relaxed),
        );
        let (process_rss_anon, process_swap) = crate::heap::process_anonymous_memory()
            .map_or((None, None), |(rss, swap)| (Some(rss), Some(swap)));
        info!(
            "heap stats at slot {}: plugin_live_bytes={} process_rss_anon={:?} process_swap={:?}",
            slot,
            crate::heap::live_bytes(),
            process_rss_anon,
            process_swap,
        );
        let round = self
            .account_cache
            .check(&mut self.cache_check, CACHE_CHECK_ENTRIES_PER_ROUND);
        if let Some(CheckRound { shard, misplaced }) = round.filter(|round| round.misplaced > 0) {
            error!(
                "account cache shard {} holds {} entries whose key does not belong there at slot {}: \
                 the memory of the cache was changed outside the plugin, accounts are missing \
                 from it, and the account blocks sent since are missing deletions under the \
                 previous owner of closed accounts. Restart the validator from a snapshot.",
                shard, misplaced, slot
            );
        }
        if self.release_free_memory {
            let started = std::time::Instant::now();
            crate::heap::release_free_memory();
            info!(
                "released free plugin memory at slot {} in {:?}: process (rss_anon, swap) now {:?}",
                slot,
                started.elapsed(),
                crate::heap::process_anonymous_memory()
            );
        }
        info!(
            "callback timings since previous stats at slot {}: {} {} {} {} {} {}",
            slot,
            UPDATE_ACCOUNT.take(),
            NOTIFY_TRANSACTION.take(),
            NOTIFY_BLOCK_METADATA.take(),
            UPDATE_SLOT_STATUS.take(),
            STATE_LOCK_WAIT.take(),
            RPC_BLOCK_FETCH.take(),
        );
    }

    pub fn get_hash_count(&self) -> usize {
        self.account_cache.len()
    }

    fn apply_cache_changes(&mut self, changes: Vec<StateChange>) {
        for change in changes {
            let address_vec = change.address;
            let owner_vec = change.owner;
            let data_hash = change.data_hash;
            let deleted = change.deleted;

            // Convert to fixed-length arrays (assume exactly 32 bytes)
            let mut address_fixed = [0u8; 32];
            let mut owner_fixed = [0u8; 32];

            address_fixed.copy_from_slice(&address_vec);
            owner_fixed.copy_from_slice(&owner_vec);

            if deleted {
                self.account_cache.remove(&owner_fixed, &address_fixed);
            } else {
                self.account_cache
                    .insert(owner_fixed, address_fixed, data_hash); // last one wins
            }
        }
    }
}

struct StateChange {
    address: Vec<u8>,
    owner: Vec<u8>,
    data_hash: u64,
    deleted: bool,
}

/// An account change kept by `filter_account_changes`, borrowing the data from the slot's
/// pending changes so it is only copied when the block is sent.
/// An account change kept by `filter_account_changes`. Its data is that of `changes[source]`,
/// so the caller can move it into the block instead of copying it.
struct FilteredAccount {
    address: [u8; 32],
    owner: [u8; 32],
    source: usize,
    deleted: bool,
    /// The change whose writers are the account's transactions. Stays when `source` moves to
    /// a later change of the same address under another owner.
    writers: usize,
}

impl FilteredAccount {
    fn to_account(&self, data: Vec<u8>, transaction_indexes: Vec<u32>) -> Account {
        Account {
            address: self.address.to_vec(),
            owner: self.owner.to_vec(),
            data,
            deleted: self.deleted,
            transaction_indexes,
        }
    }
}

/// Maps the signature prefix of each of the slot's transactions to its index. A prefix shared
/// by two transactions maps to `None`, so neither is attributed.
fn transaction_indexes_by_signature(
    transactions: &[ConfirmTransactionWithIndex],
) -> HashMap<u64, Option<u32>> {
    let mut indexes = HashMap::with_capacity_and_hasher(transactions.len(), Default::default());
    for tx in transactions {
        let Some(signature) = tx
            .transaction
            .transaction
            .as_ref()
            .and_then(|trx| trx.signatures.first())
            .filter(|signature| signature.len() >= 8)
        else {
            continue;
        };
        indexes
            .entry(signature_prefix(signature))
            .and_modify(|index| *index = None)
            .or_insert(Some(tx.index as u32));
    }
    indexes
}

/// Builds the accounts of `filtered`, moving each data and list of transaction indexes out of
/// `changes` on its last use. `transaction_indexes` comes from `transaction_indexes_by_signature`.
fn filtered_accounts(
    filtered: &[FilteredAccount],
    changes: Vec<AccountWithWriteVersion>,
    transaction_indexes: &HashMap<u64, Option<u32>>,
    slot: u64,
) -> Vec<Account> {
    let mut data_uses = vec![0usize; changes.len()];
    let mut writer_uses = vec![0usize; changes.len()];
    for account in filtered {
        data_uses[account.source] += 1;
        writer_uses[account.writers] += 1;
    }

    // Only for the changes the account block uses
    let mut unresolved = 0usize;
    let mut writer_indexes: Vec<Vec<u32>> = changes
        .iter()
        .zip(&writer_uses)
        .map(|(change, &uses)| {
            if uses == 0 || change.writers.is_empty() {
                return Vec::new();
            }
            let mut indexes: Vec<u32> = change
                .writers
                .iter()
                .filter_map(|writer| match writer {
                    AccountWriter::Index(index) => Some(*index),
                    AccountWriter::SignaturePrefix(prefix) => {
                        let index = transaction_indexes.get(prefix).copied().flatten();
                        if index.is_none() {
                            unresolved += 1;
                        }
                        index
                    }
                })
                .collect();
            indexes.sort_unstable();
            indexes.dedup();
            indexes
        })
        .collect();
    if unresolved > 0 {
        warn!(
            "slot {}: {} account writes name a transaction the slot does not have, or share a signature prefix with another, left out of transaction_indexes",
            slot, unresolved
        );
    }

    let mut data: Vec<Vec<u8>> = changes.into_iter().map(|c| c.account.data).collect();
    filtered
        .iter()
        .map(|account| {
            let data = take_on_last_use(&mut data, &mut data_uses, account.source);
            let indexes = take_on_last_use(&mut writer_indexes, &mut writer_uses, account.writers);
            account.to_account(data, indexes)
        })
        .collect()
}

/// Moves `values[i]` out on its last counted use, and clones it before that.
fn take_on_last_use<T: Clone + Default>(values: &mut [T], uses: &mut [usize], i: usize) -> T {
    uses[i] -= 1;
    if uses[i] == 0 {
        std::mem::take(&mut values[i])
    } else {
        values[i].clone()
    }
}

fn filter_account_changes(
    changes: &[&AccountWithWriteVersion],
    account_cache: &AccountCache,
    slot: u64,
    trace: bool,
) -> (Vec<FilteredAccount>, Vec<StateChange>) {
    let mut filtered_changes: Vec<FilteredAccount> = Vec::new();
    let mut state_changes: Vec<StateChange> = Vec::new();

    let mut in_block_owners = AccountOwners::default();
    let mut ordered_changes: Vec<usize> = (0..changes.len()).collect();
    ordered_changes.sort_by(|&a, &b| {
        let (a, b) = (changes[a], changes[b]);
        a.account
            .address
            .cmp(&b.account.address)
            .then_with(|| a.write_version.cmp(&b.write_version))
    });

    for source in ordered_changes {
        let account_with_version = changes[source];
        let account = &account_with_version.account;
        let cached = account_cache.get(&account.address);

        let mut should_include = false;
        match cached {
            Some((cached_owner, cached_hash)) if cached_owner == account.owner => {
                if cached_hash != account_with_version.data_hash {
                    should_include = true;
                }
                if account.deleted {
                    should_include = true;
                }
            }
            _ => should_include = true,
        }

        let cached_owner = in_block_owners
            .get(&account.address)
            .copied()
            .or(cached.map(|(owner, _)| owner));

        let different_previous_owner = match cached_owner {
            None => None,
            Some(owner) => {
                if owner != account.owner {
                    Some(owner)
                } else {
                    None
                }
            }
        };

        // Check for ownership change
        if let Some(cached_owner) = different_previous_owner {
            should_include = true;

            // Changes are sorted by address, so this account's earlier entries are the last ones
            let same_address_start = filtered_changes
                .iter()
                .rposition(|change| change.address != account.address)
                .map_or(0, |i| i + 1);

            let prev_already_pushed = filtered_changes[same_address_start..]
                .iter()
                .any(|change| change.owner == cached_owner);

            if !prev_already_pushed {
                // Push the account change with the previous owner
                // it will appear before the new owner's state change
                filtered_changes.push(FilteredAccount {
                    address: account.address,
                    owner: cached_owner,
                    source,
                    deleted: account.deleted,
                    writers: source,
                });
            }

            for change in filtered_changes[same_address_start..].iter_mut() {
                change.deleted = account.deleted;
                change.source = source;
            }
        }

        in_block_owners.insert(account.address, account.owner);

        if should_include {
            if trace {
                debug!("include_change@{}: account {:?} owner: {:?} delete: {:?} version: {:?} Data hash: {}", slot, bs58::encode(&account.address).into_string(), bs58::encode(&account.owner).into_string(), &account.deleted, account_with_version.write_version, account_with_version.data_hash);
            }
            filtered_changes.push(FilteredAccount {
                address: account.address,
                owner: account.owner,
                source,
                deleted: account.deleted,
                writers: source,
            });

            if let Some(cached_owner) = different_previous_owner {
                state_changes.push(StateChange {
                    address: account.address.to_vec(),
                    owner: cached_owner.to_vec(),
                    data_hash: 0,
                    deleted: true, // we delete the version with the old owner from the cache
                });
            }

            state_changes.push(StateChange {
                address: account.address.to_vec(),
                owner: account.owner.to_vec(),
                data_hash: account_with_version.data_hash,
                deleted: account.deleted,
            });

            // save owner in case it gets changed in same slot
            in_block_owners.insert(account.address, account.owner);
        } else {
            if trace {
                debug!("exclude_change@{}: account {:?} owner: {:?} delete: {:?} version: {:?} Data hash: {}", slot, bs58::encode(&account.address).into_string(), bs58::encode(&account.owner).into_string(), &account.deleted, account_with_version.write_version, account_with_version.data_hash);
            }
        }
    }

    (filtered_changes, state_changes)
}

#[cfg(test)]
mod tests {
    use super::*;

    use gxhash::gxhash64;
    use pretty_assertions::assert_eq;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // Helper function to convert Vec<u8> to fixed arrays - expects exactly 32 bytes
    fn vec_to_fixed_32(v: &[u8]) -> [u8; 32] {
        assert_eq!(
            v.len(),
            32,
            "Expected exactly 32 bytes for Solana address/owner"
        );
        let mut arr = [0u8; 32];
        arr.copy_from_slice(v);
        arr
    }

    // Helper function to create composite keys matching the logic in apply_cache_changes
    fn create_composite_key(owner: &[u8], address: &[u8]) -> [u8; 64] {
        let mut owner_fixed = [0u8; 32];
        let mut address_fixed = [0u8; 32];

        // Assume owner and address are exactly 32 bytes
        owner_fixed.copy_from_slice(owner);
        address_fixed.copy_from_slice(address);

        let mut composite_key = [0u8; 64];
        composite_key[..32].copy_from_slice(&owner_fixed);
        composite_key[32..].copy_from_slice(&address_fixed);
        composite_key
    }

    fn create_test_account(
        address: Vec<u8>,
        owner: Vec<u8>,
        data: Vec<u8>,
        deleted: bool,
    ) -> AccountFixed {
        let mut address_fixed = [0u8; 32];
        let mut owner_fixed = [0u8; 32];

        // Assume address and owner are exactly 32 bytes
        address_fixed.copy_from_slice(&address);
        owner_fixed.copy_from_slice(&owner);

        AccountFixed {
            address: address_fixed,
            owner: owner_fixed,
            data,
            deleted,
        }
    }

    fn create_test_account_with_version(
        account: AccountFixed,
        write_version: u64,
        data_hash: u64,
    ) -> AccountWithWriteVersion {
        AccountWithWriteVersion {
            account,
            write_version,
            data_hash,
            bank_id: 0,
            writers: Default::default(),
        }
    }

    fn written_change(
        address: u8,
        owner: u8,
        write_version: u64,
        bank_id: BankId,
        writers: &[AccountWriter],
    ) -> AccountWithWriteVersion {
        AccountWithWriteVersion {
            account: create_test_account(vec![address; 32], vec![owner; 32], vec![address], false),
            write_version,
            data_hash: write_version,
            bank_id,
            writers: writers.iter().copied().collect(),
        }
    }

    fn owner_account_key(address: u8, owner: u8) -> [u8; 64] {
        let mut key = [owner; 64];
        key[32..].fill(address);
        key
    }

    fn pending_writers(pending: &mut PendingAccountChanges, slot: u64) -> Vec<AccountWriter> {
        let changes: Vec<_> = pending.slot_changes(slot).collect();
        assert_eq!(changes.len(), 1);
        changes[0].writers.to_vec()
    }

    #[test]
    fn test_pending_change_keeps_writers_of_replaced_changes() {
        let (a, b, c) = (
            AccountWriter::SignaturePrefix(1),
            AccountWriter::SignaturePrefix(2),
            AccountWriter::Index(7),
        );

        // In write version order
        let mut pending = PendingAccountChanges::default();
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 1, 0, &[a]),
            false,
        );
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 2, 0, &[b]),
            false,
        );
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 4, 0, &[]),
            false,
        );
        assert_eq!(pending_writers(&mut pending, 10), vec![a, b]);
        assert_eq!(pending.slot_changes(10).next().unwrap().write_version, 4);

        // An older write arriving last still adds its writer
        let mut pending = PendingAccountChanges::default();
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 5, 0, &[b]),
            false,
        );
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 2, 0, &[c]),
            false,
        );
        assert_eq!(pending_writers(&mut pending, 10), vec![b, c]);
        assert_eq!(pending.slot_changes(10).next().unwrap().write_version, 5);

        // Another bank's writes are another version of the slot
        let mut pending = PendingAccountChanges::default();
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 1, 3, &[a]),
            false,
        );
        pending.insert(
            10,
            owner_account_key(1, 9),
            written_change(1, 9, 2, 4, &[b]),
            false,
        );
        assert_eq!(pending_writers(&mut pending, 10), vec![b]);
    }

    fn transactions_with_signatures(
        signatures: &[(usize, [u8; 64])],
    ) -> Vec<ConfirmTransactionWithIndex> {
        signatures
            .iter()
            .map(|(index, signature)| ConfirmTransactionWithIndex {
                index: *index,
                bank_id: 0,
                transaction: pb::sf::solana::r#type::v1::ConfirmedTransaction {
                    transaction: Some(pb::sf::solana::r#type::v1::Transaction {
                        signatures: vec![signature.to_vec()],
                        message: None,
                    }),
                    meta: None,
                },
            })
            .collect()
    }

    fn by_signature(signature: [u8; 64]) -> AccountWriter {
        AccountWriter::SignaturePrefix(signature_prefix(&signature))
    }

    fn written_by(changes: &[AccountWithWriteVersion]) -> Vec<FilteredAccount> {
        (0..changes.len())
            .map(|source| FilteredAccount {
                address: changes[source].account.address,
                owner: changes[source].account.owner,
                source,
                deleted: false,
                writers: source,
            })
            .collect()
    }

    #[test]
    fn test_filtered_accounts_resolve_transaction_indexes() {
        let indexes = transaction_indexes_by_signature(&transactions_with_signatures(&[
            (3, [3; 64]),
            (0, [5; 64]),
        ]));

        let changes = vec![
            // Written by transactions 3 and 0 (by signature), 1 twice (by index), and one the
            // slot does not have
            written_change(
                1,
                9,
                1,
                0,
                &[
                    by_signature([3; 64]),
                    AccountWriter::Index(1),
                    by_signature([5; 64]),
                    AccountWriter::Index(1),
                    by_signature([6; 64]),
                ],
            ),
            // Written by the runtime only
            written_change(2, 9, 2, 0, &[]),
        ];
        let filtered = written_by(&changes);

        let accounts = filtered_accounts(&filtered, changes, &indexes, 10);
        assert_eq!(accounts[0].transaction_indexes, vec![0, 1, 3]);
        assert!(accounts[1].transaction_indexes.is_empty());
    }

    #[test]
    fn test_shared_signature_prefix_is_not_attributed() {
        // Transactions 0 and 1 share their first 8 signature bytes, transaction 2 does not
        let mut first = [7u8; 64];
        let mut second = [7u8; 64];
        first[63] = 1;
        second[63] = 2;
        let indexes = transaction_indexes_by_signature(&transactions_with_signatures(&[
            (0, first),
            (1, second),
            (2, [9; 64]),
        ]));
        assert_eq!(indexes.get(&signature_prefix(&first)), Some(&None));

        let changes = vec![written_change(
            1,
            9,
            1,
            0,
            &[by_signature(first), by_signature([9; 64])],
        )];
        let filtered = written_by(&changes);
        let accounts = filtered_accounts(&filtered, changes, &indexes, 10);
        assert_eq!(accounts[0].transaction_indexes, vec![2]);
    }

    #[test]
    fn test_owner_change_keeps_each_owner_writers() {
        // Transaction 0 writes the account under owner 8, transaction 1 assigns it to owner 9
        let changes = vec![
            written_change(1, 8, 1, 0, &[AccountWriter::Index(0)]),
            written_change(1, 9, 2, 0, &[AccountWriter::Index(1)]),
        ];
        let change_refs: Vec<&AccountWithWriteVersion> = changes.iter().collect();
        let (filtered, _) =
            filter_account_changes(&change_refs, &AccountCache::default(), 10, false);
        let accounts = filtered_accounts(&filtered, changes, &HashMap::default(), 10);

        let by_owner: Vec<(u8, Vec<u32>)> = accounts
            .iter()
            .map(|account| (account.owner[0], account.transaction_indexes.clone()))
            .collect();
        assert_eq!(by_owner, vec![(8, vec![0]), (9, vec![1])]);
    }

    #[test]
    fn test_filter_account_changes_empty_changes() {
        let account_cache = AccountCache::default();

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(None, &account_cache, 0, false);

        assert!(filtered_changes.is_empty());
        assert!(state_changes.is_empty());
    }

    #[test]
    fn test_filter_account_changes_new_account() {
        let mut changes = HashMap::default();
        let account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data = vec![7, 8, 9];
        let account = create_test_account(address.clone(), owner.clone(), data.clone(), false);
        let account_with_version = create_test_account_with_version(account, 1, 123);

        let key = create_composite_key(&owner, &address);
        changes.insert(key, account_with_version);

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        assert_eq!(filtered_changes.len(), 1);
        assert_eq!(state_changes.len(), 1);

        let filtered_account = &filtered_changes[0];
        assert_eq!(filtered_account.address, address);
        assert_eq!(filtered_account.owner, owner);
        assert_eq!(filtered_account.data, data);
        assert_eq!(filtered_account.deleted, false);

        let state_change = &state_changes[0];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, owner);
        assert_eq!(state_change.data_hash, 123);
        assert_eq!(state_change.deleted, false);
    }

    #[test]
    fn test_filter_account_changes_same_data_hash_not_deleted() {
        let mut changes = HashMap::default();
        let mut account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data = vec![7, 8, 9];
        let account = create_test_account(address.clone(), owner.clone(), data.clone(), false);
        let account_with_version = create_test_account_with_version(account, 1, 123);

        let owner_account_key = create_composite_key(&owner, &address);
        changes.insert(owner_account_key, account_with_version);
        let owner_account_key_fixed = owner_account_key;
        account_cache.insert_key(owner_account_key_fixed, 123); // Same hash

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should be filtered out because hash is the same and not deleted
        assert!(filtered_changes.is_empty());
        assert!(state_changes.is_empty());
    }

    #[test]
    fn test_filter_account_changes_different_data_hash() {
        let mut changes = HashMap::default();
        let mut account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data = vec![7, 8, 9];
        let account = create_test_account(address.clone(), owner.clone(), data.clone(), false);
        let account_with_version = create_test_account_with_version(account, 1, 123);

        let owner_account_key = create_composite_key(&owner, &address);
        changes.insert(owner_account_key, account_with_version);
        let owner_account_key_fixed = owner_account_key;
        account_cache.insert_key(owner_account_key_fixed, 456); // Different hash

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should be included because hash is different
        assert_eq!(filtered_changes.len(), 1);
        assert_eq!(filtered_changes[0].address, address);

        assert_eq!(state_changes.len(), 1);
        assert_eq!(state_changes[0].data_hash, 123);
    }

    #[test]
    fn test_filter_account_changes_deleted_account() {
        let mut changes = HashMap::default();
        let mut account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data = vec![7, 8, 9];
        let account = create_test_account(address.clone(), owner.clone(), data.clone(), true);
        let account_with_version = create_test_account_with_version(account, 1, 123);

        let owner_account_key = create_composite_key(&owner, &address);
        changes.insert(owner_account_key, account_with_version);
        let owner_account_key_fixed = owner_account_key;
        account_cache.insert_key(owner_account_key_fixed, 123); // Same hash but account is deleted

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should be included because account is deleted even with same hash
        assert_eq!(filtered_changes.len(), 1);
        assert_eq!(filtered_changes[0].address, address);
        assert!(filtered_changes[0].deleted);

        assert_eq!(state_changes.len(), 1);
        assert!(state_changes[0].deleted);
    }

    #[test]
    fn test_filter_account_changes_ownership_change() {
        let mut changes = HashMap::default();
        let mut account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let old_owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let new_owner = vec![
            7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
            29, 30, 31, 32, 33, 34, 35, 36, 37, 38,
        ];
        let data = vec![10, 11, 12];
        let account = create_test_account(address.clone(), new_owner.clone(), data.clone(), false);
        let account_with_version = create_test_account_with_version(account, 1, 123);

        changes.insert(
            create_composite_key(&new_owner, &address),
            account_with_version,
        );
        account_cache.insert(vec_to_fixed_32(&old_owner), vec_to_fixed_32(&address), 0); // Different owner

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should have 2 accounts: one with old owner, one with new owner
        assert_eq!(filtered_changes.len(), 2);
        assert_eq!(state_changes.len(), 2);

        // First account should have the old owner
        let first_account = &filtered_changes[0];
        assert_eq!(first_account.address, address);
        assert_eq!(first_account.owner, old_owner);
        assert_eq!(first_account.data, data);

        // Second account should have the new owner
        let second_account = &filtered_changes[1];
        assert_eq!(second_account.address, address);
        assert_eq!(second_account.owner, new_owner);
        assert_eq!(second_account.data, data);

        // State change should delete the old owner
        let state_change = &state_changes[0];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, old_owner);
        assert_eq!(state_change.deleted, true);

        // State change should reflect the new owner
        let state_change = &state_changes[1];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, new_owner);
    }

    #[test]
    fn test_filter_account_changes_create_changeowner_delete() {
        let mut changes = HashMap::default();
        let account_cache = AccountCache::default();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let old_owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let new_owner = vec![
            7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
            29, 30, 31, 32, 33, 34, 35, 36, 37, 38,
        ];
        let data = vec![10, 11, 12];

        let account = create_test_account(address.clone(), old_owner.clone(), data.clone(), false);
        let account_with_version = create_test_account_with_version(account, 1, 123);
        let key1 = create_composite_key(&old_owner, &address);
        changes.insert(key1, account_with_version);

        let account2 = create_test_account(address.clone(), new_owner.clone(), vec![], true);
        let account2_with_version = create_test_account_with_version(account2, 2, 0);
        let key2 = create_composite_key(&new_owner, &address);
        changes.insert(key2, account2_with_version);

        let (mut filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should have 2 accounts: one with old owner, one with new owner
        assert_eq!(filtered_changes.len(), 2);
        // state_changes are not deduped when we add a deletion after owner change, so we get 3
        assert_eq!(state_changes.len(), 3);

        // we sort because them hashes are unordered and we want deterministic tests
        filtered_changes.sort_by(|a, b| a.owner.cmp(&b.owner));

        // First account should have the new owner
        let first_account = &filtered_changes[0];
        assert_eq!(first_account.address, address);
        assert_eq!(first_account.owner, old_owner);
        assert_eq!(first_account.data.len(), 0);
        assert_eq!(first_account.deleted, true);

        // Second account should have the old owner
        let second_account = &filtered_changes[1];
        assert_eq!(second_account.address, address);
        assert_eq!(second_account.owner, new_owner);
        assert_eq!(second_account.deleted, true);
        assert_eq!(second_account.data.len(), 0);

        // State change should reflect the creation+deletion, then new owner
        let state_change = &state_changes[0];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, old_owner);

        let state_change = &state_changes[1];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, old_owner);
        assert_eq!(state_change.deleted, true);

        let state_change = &state_changes[2];
        assert_eq!(state_change.address, address);
        assert_eq!(state_change.owner, new_owner);
    }

    #[test]
    fn test_filter_account_changes_multiple_accounts_sorted() {
        let mut changes = HashMap::default();
        let account_cache = AccountCache::default();

        // Create accounts with addresses that will test sorting
        let address1 = vec![
            3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ]; // Higher value
        let address2 = vec![
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ]; // Lower value
        let address3 = vec![
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ]; // Middle value

        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data = vec![7, 8, 9];

        let account1 = create_test_account(address1.clone(), owner.clone(), data.clone(), false);
        let account2 = create_test_account(address2.clone(), owner.clone(), data.clone(), false);
        let account3 = create_test_account(address3.clone(), owner.clone(), data.clone(), false);

        let account_with_version1 = create_test_account_with_version(account1, 1, 123);
        let account_with_version2 = create_test_account_with_version(account2, 2, 456);
        let account_with_version3 = create_test_account_with_version(account3, 3, 789);

        changes.insert(
            create_composite_key(&owner, &address1),
            account_with_version1,
        );
        changes.insert(
            create_composite_key(&owner, &address2),
            account_with_version2,
        );
        changes.insert(
            create_composite_key(&owner, &address3),
            account_with_version3,
        );

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        assert_eq!(filtered_changes.len(), 3);
        assert_eq!(state_changes.len(), 3);

        // Results should be sorted by address
        assert_eq!(filtered_changes[0].address, address2); // [1, 0, 0]
        assert_eq!(filtered_changes[1].address, address3); // [2, 0, 0]
        assert_eq!(filtered_changes[2].address, address1); // [3, 0, 0]
    }

    #[test]
    fn test_filter_account_changes_complex_scenario() {
        let mut changes = HashMap::default();
        let mut account_cache = AccountCache::default();

        // Account 1: New account (should be included)
        let address1 = vec![
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner1 = vec![
            10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data1 = vec![100, 0, 0];
        let account1 = create_test_account(address1.clone(), owner1.clone(), data1.clone(), false);
        let account_with_version1 = create_test_account_with_version(account1, 1, 111);
        let owner_account_key1 = create_composite_key(&owner1, &address1);
        changes.insert(owner_account_key1, account_with_version1);

        // Account 2: Same data hash, not deleted (should be filtered out)
        let address2 = vec![
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner2 = vec![
            20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data2 = vec![200, 0, 0];
        let account2 = create_test_account(address2.clone(), owner2.clone(), data2.clone(), false);
        let account_with_version2 = create_test_account_with_version(account2, 2, 222);
        let owner_account_key2 = create_composite_key(&owner2, &address2);
        changes.insert(owner_account_key2, account_with_version2);
        account_cache.insert_key(owner_account_key2, 222); // Same hash

        // Account 3: Ownership change (should include both old and new owner versions)
        let address3 = vec![
            3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let old_owner3 = vec![
            30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let new_owner3 = vec![
            31, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data3 = vec![255, 0, 0];
        let account3 =
            create_test_account(address3.clone(), new_owner3.clone(), data3.clone(), false);
        let account_with_version3 = create_test_account_with_version(account3, 3, 333);
        let owner_account_key3 = create_composite_key(&new_owner3, &address3);
        changes.insert(owner_account_key3, account_with_version3);
        account_cache.insert(vec_to_fixed_32(&old_owner3), vec_to_fixed_32(&address3), 0);

        // Account 4: Deleted account with same hash (should be included)
        let address4 = vec![
            4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner4 = vec![
            40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data4 = vec![200, 0, 0];
        let account4 = create_test_account(address4.clone(), owner4.clone(), data4.clone(), true);
        let account_with_version4 = create_test_account_with_version(account4, 4, 444);
        let owner_account_key4 = create_composite_key(&owner4, &address4);
        changes.insert(owner_account_key4, account_with_version4);
        account_cache.insert_key(owner_account_key4, 444); // Same hash but deleted

        let (filtered_changes, state_changes) =
            filter_account_changes_owned(Some(&changes), &account_cache, 0, false);

        // Should have: Account1, Account3 (old owner), Account3 (new owner), Account4
        assert_eq!(filtered_changes.len(), 4);
        // Should have state changes for: Account1, Account3, (account3: delete), Account4
        assert_eq!(state_changes.len(), 4);

        // Verify the accounts are sorted by address
        assert_eq!(filtered_changes[0].address, address1); // Account 1
        assert_eq!(filtered_changes[1].address, address3); // Account 3 (old owner)
        assert_eq!(filtered_changes[1].owner, old_owner3);
        assert_eq!(filtered_changes[2].address, address3); // Account 3 (new owner)
        assert_eq!(filtered_changes[2].owner, new_owner3);
        assert_eq!(filtered_changes[3].address, address4); // Account 4 (deleted)
        assert_eq!(filtered_changes[3].deleted, true);
    }

    #[test]
    fn test_apply_cache_changes_empty_changes() {
        let mut state = create_test_state();
        let changes = Vec::new();

        state.apply_cache_changes(changes);

        assert!(state.account_cache.is_empty());
    }

    #[test]
    fn test_apply_cache_changes_single_non_deleted_account() {
        let mut state = create_test_state();
        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data_hash = 123u64;

        let change = StateChange {
            address: address.clone(),
            owner: owner.clone(),
            data_hash,
            deleted: false,
        };

        state.apply_cache_changes(vec![change]);

        // Check that the cached owner is updated
        let address_fixed = vec_to_fixed_32(&address);
        let owner_fixed = vec_to_fixed_32(&owner);
        assert_eq!(state.account_cache.owner(&address_fixed), Some(owner_fixed));

        // Check that the data hash is cached under the owner
        let expected_key_fixed = create_composite_key(&owner, &address);
        assert_eq!(
            state.account_cache.get_by_key(&expected_key_fixed),
            Some(data_hash)
        );
    }

    #[test]
    fn test_apply_cache_changes_single_deleted_account() {
        let mut state = create_test_state();
        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let data_hash = 123u64;

        // First add an account
        let address_fixed = vec_to_fixed_32(&address);
        let owner_account_key_fixed = create_composite_key(&owner, &address);
        state
            .account_cache
            .insert_key(owner_account_key_fixed, data_hash);

        // Verify it's there
        assert!(state.account_cache.owner(&address_fixed).is_some());
        assert!(state.account_cache.contains_key(&owner_account_key_fixed));

        // Now delete it
        let change = StateChange {
            address: address.clone(),
            owner: owner.clone(),
            data_hash,
            deleted: true,
        };

        state.apply_cache_changes(vec![change]);

        // Check that both are removed
        assert!(!state.account_cache.owner(&address_fixed).is_some());
        assert!(!state.account_cache.contains_key(&owner_account_key_fixed));
    }

    #[test]
    fn test_apply_cache_changes_multiple_accounts() {
        let mut state = create_test_state();

        let address1 = vec![
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner1 = vec![
            10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash1 = 111u64;

        let address2 = vec![
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner2 = vec![
            20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash2 = 222u64;

        let address3 = vec![
            3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner3 = vec![
            30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash3 = 333u64;

        let changes = vec![
            StateChange {
                address: address1.clone(),
                owner: owner1.clone(),
                data_hash: data_hash1,
                deleted: false,
            },
            StateChange {
                address: address2.clone(),
                owner: owner2.clone(),
                data_hash: data_hash2,
                deleted: false,
            },
            StateChange {
                address: address3.clone(),
                owner: owner3.clone(),
                data_hash: data_hash3,
                deleted: false,
            },
        ];

        state.apply_cache_changes(changes);

        // Check all accounts are added
        let address1_fixed = vec_to_fixed_32(&address1);
        let owner1_fixed = vec_to_fixed_32(&owner1);
        let address2_fixed = vec_to_fixed_32(&address2);
        let owner2_fixed = vec_to_fixed_32(&owner2);
        let address3_fixed = vec_to_fixed_32(&address3);
        let owner3_fixed = vec_to_fixed_32(&owner3);

        assert_eq!(
            state.account_cache.owner(&address1_fixed),
            Some(owner1_fixed)
        );
        assert_eq!(
            state.account_cache.owner(&address2_fixed),
            Some(owner2_fixed)
        );
        assert_eq!(
            state.account_cache.owner(&address3_fixed),
            Some(owner3_fixed)
        );

        // Check all data hashes are added
        let key1_fixed = create_composite_key(&owner1, &address1);
        let key2_fixed = create_composite_key(&owner2, &address2);
        let key3_fixed = create_composite_key(&owner3, &address3);

        assert_eq!(
            state.account_cache.get_by_key(&key1_fixed),
            Some(data_hash1)
        );
        assert_eq!(
            state.account_cache.get_by_key(&key2_fixed),
            Some(data_hash2)
        );
        assert_eq!(
            state.account_cache.get_by_key(&key3_fixed),
            Some(data_hash3)
        );
    }

    #[test]
    fn test_apply_cache_changes_mixed_operations() {
        let mut state = create_test_state();

        // Pre-populate with some data
        let address1 = vec![
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner1 = vec![
            10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash1 = 111u64;

        let address2 = vec![
            2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner2 = vec![
            20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash2 = 222u64;

        let address1_fixed = vec_to_fixed_32(&address1);
        let address2_fixed = vec_to_fixed_32(&address2);
        let owner2_fixed = vec_to_fixed_32(&owner2);
        let key1_fixed = create_composite_key(&owner1, &address1);
        let key2_fixed = create_composite_key(&owner2, &address2);
        state.account_cache.insert_key(key1_fixed, data_hash1);
        state.account_cache.insert_key(key2_fixed, data_hash2);

        // Now apply mixed changes: delete one, add one, update one
        let address3 = vec![
            3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let owner3 = vec![
            30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        let data_hash3 = 333u64;

        let changes = vec![
            // Delete address1
            StateChange {
                address: address1.clone(),
                owner: owner1.clone(),
                data_hash: data_hash1,
                deleted: true,
            },
            // Add new address3
            StateChange {
                address: address3.clone(),
                owner: owner3.clone(),
                data_hash: data_hash3,
                deleted: false,
            },
            // Update address2 with new data hash
            StateChange {
                address: address2.clone(),
                owner: owner2.clone(),
                data_hash: 999u64,
                deleted: false,
            },
        ];

        state.apply_cache_changes(changes);

        // Check address1 is deleted
        assert!(!state.account_cache.owner(&address1_fixed).is_some());
        assert!(!state.account_cache.contains_key(&key1_fixed));

        // Check address2 is updated
        assert_eq!(
            state.account_cache.owner(&address2_fixed),
            Some(owner2_fixed)
        );
        assert_eq!(state.account_cache.get_by_key(&key2_fixed), Some(999u64));

        // Check address3 is added
        let address3_fixed = vec_to_fixed_32(&address3);
        let owner3_fixed = vec_to_fixed_32(&owner3);
        assert_eq!(
            state.account_cache.owner(&address3_fixed),
            Some(owner3_fixed)
        );
        let key3_fixed = create_composite_key(&owner3, &address3);
        assert_eq!(
            state.account_cache.get_by_key(&key3_fixed),
            Some(data_hash3)
        );
    }

    #[test]
    fn test_apply_cache_changes_ownership_change() {
        let mut state = create_test_state();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let old_owner = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let new_owner = vec![
            7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
            29, 30, 31, 32, 33, 34, 35, 36, 37, 38,
        ];
        let data_hash = 123u64;

        // Set up initial state with old owner
        let address_fixed = vec_to_fixed_32(&address);
        let old_key_fixed = create_composite_key(&old_owner, &address);
        state.account_cache.insert_key(old_key_fixed, data_hash);

        // Apply ownership change
        let change = StateChange {
            address: address.clone(),
            owner: new_owner.clone(),
            data_hash,
            deleted: false,
        };

        state.apply_cache_changes(vec![change]);

        // Check that the cached owner is updated to the new owner
        let new_owner_fixed = vec_to_fixed_32(&new_owner);
        assert_eq!(
            state.account_cache.owner(&address_fixed),
            Some(new_owner_fixed)
        );

        // Check that new key is added
        let new_key_fixed = create_composite_key(&new_owner, &address);
        assert_eq!(
            state.account_cache.get_by_key(&new_key_fixed),
            Some(data_hash)
        );

        // Note: the apply_cache should be called with a 'deleted: true' on the old state. we're testing an incomplete scenario
    }

    #[test]
    fn test_apply_cache_changes_same_address_different_owners() {
        let mut state = create_test_state();

        let address = vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32,
        ];
        let owner1 = vec![
            4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
            27, 28, 29, 30, 31, 32, 33, 34, 35,
        ];
        let owner2 = vec![
            7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
            29, 30, 31, 32, 33, 34, 35, 36, 37, 38,
        ];
        let data_hash1 = 111u64;
        let data_hash2 = 222u64;

        // Apply changes for the same address but different owners
        let changes = vec![
            StateChange {
                address: address.clone(),
                owner: owner1.clone(),
                data_hash: data_hash1,
                deleted: true, // data for old owner should always be deleted there
            },
            StateChange {
                address: address.clone(),
                owner: owner2.clone(),
                data_hash: data_hash2,
                deleted: false,
            },
        ];

        state.apply_cache_changes(changes);

        // Verify new account is added and old account with old owner is deleted
        let address_fixed = vec_to_fixed_32(&address);
        let owner2_fixed = vec_to_fixed_32(&owner2);
        assert_eq!(
            state.account_cache.owner(&address_fixed),
            Some(owner2_fixed)
        );

        let new_key_fixed = create_composite_key(&owner2, &address);
        let old_key_fixed = create_composite_key(&owner1, &address);

        assert_eq!(
            state.account_cache.get_by_key(&new_key_fixed),
            Some(data_hash2)
        );
        assert_eq!(state.account_cache.get_by_key(&old_key_fixed), None);
    }

    // Helper function to create a test State instance
    fn create_test_state() -> State {
        use crate::block_printer::BlockPrinter;

        // Create temporary RPC clients (these won't be used in cache tests)
        let local_client = RpcClient::new("http://localhost:8899".to_string());
        let remote_client = RpcClient::new("http://localhost:8899".to_string());

        // Create a noop BlockPrinter
        let block_printer = BlockPrinter::new(None, None, true);

        State::new(
            local_client,
            remote_client,
            None,
            "/tmp/test_cursor".to_string(),
            block_printer,
            false,
            DevelopmentConfig::default(),
        )
    }

    /// Create test state with customizable parameters
    fn new_test_state(
        cursor: Option<u64>,
        block_printer: crate::block_printer::BlockPrinter,
    ) -> State {
        // Create temporary RPC clients (these won't be used in cache tests)
        let local_client = RpcClient::new("http://localhost:8899".to_string());
        let remote_client = RpcClient::new("http://localhost:8899".to_string());

        State::new(
            local_client,
            remote_client,
            cursor,
            "/tmp/test_cursor".to_string(),
            block_printer,
            false,
            DevelopmentConfig::default(),
        )
    }

    /// Assert that logs contain expected messages in order
    fn assert_logs_contain_ordered(expected_logs: Vec<String>) {
        testing_logger::validate(|captured_logs| {
            let log_bodies: Vec<String> =
                captured_logs.iter().map(|log| log.body.clone()).collect();

            for expected_log in &expected_logs {
                let found = log_bodies.iter().any(|log| log.contains(expected_log));
                assert!(
                    found,
                    "Expected log message '{}' not found in captured logs.\nCaptured logs: {:?}",
                    expected_log, log_bodies
                );
            }
        });
    }

    /// Setup noop block printer with logging for tests
    fn setup_noop_block_printer_with_logging(
        with_block: bool,
        with_account: bool,
    ) -> crate::block_printer::BlockPrinter {
        use crate::block_printer::BlockPrinter;
        use std::fs::File;
        use tempfile::NamedTempFile;
        use testing_logger;

        // Setup log capture
        testing_logger::setup();

        let block_file = if with_block {
            let temp_file = NamedTempFile::new().unwrap();
            Some(File::open(temp_file.path()).unwrap())
        } else {
            None
        };

        let account_file = if with_account {
            let temp_file = NamedTempFile::new().unwrap();
            Some(File::open(temp_file.path()).unwrap())
        } else {
            None
        };

        BlockPrinter::new(block_file, account_file, true)
    }

    /// Create simple BlockInfo with just slot number, parent_slot defaults to slot-1
    fn simple_block_info(slot: u64) -> BlockInfo {
        BlockInfo {
            slot,
            parent_slot: slot.saturating_sub(1),
            block_hash: format!("block_hash_{}", slot),
            parent_hash: format!("parent_hash_{}", slot.saturating_sub(1)),
            timestamp: Timestamp {
                seconds: 1000 + slot as i64,
                nanos: 0,
            },
            height: Some(slot),
            rewards: vec![],
            transaction_count: 0,
            ..Default::default()
        }
    }

    fn test_block_info(slot: u64, parent_slot: u64) -> BlockInfo {
        BlockInfo {
            timestamp: Timestamp {
                seconds: 1234,
                nanos: 0,
            },
            parent_slot,
            slot,
            block_hash: "hash1".to_string(),
            parent_hash: "parent1".to_string(),
            height: Some(100),
            rewards: vec![],
            transaction_count: 0,
            ..Default::default()
        }
    }

    fn get_block_requests(requests: &[wiremock::Request]) -> usize {
        requests
            .iter()
            .filter(|r| String::from_utf8_lossy(&r.body).contains("getBlock"))
            .count()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_rpc_block_not_available_until_rooted_is_fetched_on_root() {
        use wiremock::matchers::body_partial_json;

        let mock_server = MockServer::start().await;
        let not_available = Mock::given(method("POST"))
            .and(body_partial_json(serde_json::json!({"method": "getBlock"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": JSON_RPC_SERVER_ERROR_BLOCK_STATUS_NOT_AVAILABLE_YET,
                    "message": "Block status not yet available for slot 100"
                },
                "id": 1
            })))
            .mount_as_scoped(&mock_server)
            .await;

        let cursor_dir = tempfile::tempdir().unwrap();
        let mut state = State::new(
            RpcClient::new(mock_server.uri()),
            RpcClient::new(mock_server.uri()),
            None,
            cursor_dir
                .path()
                .join("cursor")
                .to_string_lossy()
                .into_owned(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        );
        state.set_lib(98, false);
        state.set_block_info(simple_block_info(99), false);
        state.set_confirmed_slot(99, false);
        assert_eq!(state.last_sent_block, Some(99));

        // Slot 100 is confirmed but its block metadata never comes, so 101 makes the plugin
        // fetch it from RPC, which serves it only once rooted.
        state.set_confirmed_slot(100, false);
        state.set_block_info(simple_block_info(101), false);
        assert!(!state.has_block_info(100));
        assert!(state.rpc_blocks_waiting_for_root.contains(&100));
        let requests = get_block_requests(&mock_server.received_requests().await.unwrap());
        assert_eq!(requests, 2, "one local and one remote getBlock");

        // Later block metadata does not ask again before the slot is rooted.
        state.set_confirmed_slot(101, false);
        state.set_block_info(simple_block_info(102), false);
        let requests = get_block_requests(&mock_server.received_requests().await.unwrap());
        assert_eq!(requests, 2);
        drop(not_available);

        Mock::given(method("POST"))
            .and(body_partial_json(serde_json::json!({"method": "getBlock"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "result": {
                    "blockhash": "hash100",
                    "previousBlockhash": "hash99",
                    "parentSlot": 99,
                    "signatures": [],
                    "rewards": [],
                    "blockTime": 1100,
                    "blockHeight": 100
                },
                "id": 1
            })))
            .mount(&mock_server)
            .await;

        state.set_lib(100, false);
        assert!(state.rpc_blocks_waiting_for_root.is_empty());
        let block_info = state.block_infos.get(&100).expect("block info of slot 100");
        assert!(block_info.from_rpc);
        assert_eq!(block_info.block_hash, "hash100");
        assert_eq!(block_info.parent_slot, 99);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_set_block_info() {
        let mock_server = MockServer::start().await;
        let test_url = mock_server.uri();

        Mock::given(method("POST"))
            .and(path("/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "jsonrpc": "2.0",
                "result": 100,
                "id": 1
            })))
            .mount(&mock_server)
            .await;

        // Initialize state with no lib and no first_received_blockmeta

        let mut state = State::new(
            RpcClient::new(test_url.clone()),
            RpcClient::new(test_url.clone()),
            None,
            "test_cursor_file".to_string(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        );

        // Test case 1: No lib set yet
        let block_info = test_block_info(100, 99);

        state.set_block_info(block_info.clone(), false);
        assert_eq!(state.lib, Some(100)); // From mock response
        assert_eq!(state.first_received_blockmeta, Some(100));
        assert_eq!(state.first_block_to_process, Some(100));

        // Test case 2: With cursor set, lib is before cursor
        let mut state_with_cursor = State::new(
            RpcClient::new(test_url.clone()),
            RpcClient::new(test_url.clone()),
            Some(110),
            "test_cursor_file".to_string(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        );

        state_with_cursor.set_block_info(block_info.clone(), false);
        assert_eq!(state_with_cursor.first_received_blockmeta, Some(100));
        assert_eq!(state_with_cursor.first_block_to_process, None); // Should not be set since cursor exists
        assert_eq!(state_with_cursor.cursor, Some(110));

        // Test case 3: With cursor set, lib is greater than cursor which will get cancelled
        let mut state_with_cursor = State::new(
            RpcClient::new(test_url.clone()),
            RpcClient::new(test_url.clone()),
            Some(90),
            "test_cursor_file".to_string(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        );

        state_with_cursor.set_block_info(block_info.clone(), false);
        assert_eq!(state_with_cursor.first_received_blockmeta, Some(100));
        assert_eq!(state_with_cursor.first_block_to_process, Some(100)); // gets set since cursor must be ignored
        assert_eq!(state_with_cursor.cursor, None);

        // Test case 4: Already initialized state

        state.first_received_blockmeta = Some(50);
        state.set_block_info(test_block_info(100, 99), false);

        // Check block was added without modifying first_received_blockmeta
        assert_eq!(state.first_received_blockmeta, Some(50));
        assert!(state.block_infos.contains_key(&100));
    }

    #[test]
    fn test_add_missing_slots_to_confirmed_slots() {
        let mut state = State::new(
            RpcClient::new("http://test.local"),
            RpcClient::new("http://test.remote"),
            None,
            "test_cursor.txt".to_string(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        );

        // Setup initial state
        state.initialized = true;
        state.last_sent_block = Some(1);

        state.block_infos.insert(1, test_block_info(1, 0));
        state.block_infos.insert(2, test_block_info(2, 1));
        state.block_infos.insert(4, test_block_info(4, 2));
        state.block_infos.insert(6, test_block_info(6, 4));

        // assume we receive confirmed_slot 7 with parent_slot 6
        let result =
            state.add_missing_slots_to_confirmed_slots(state.last_sent_block.unwrap(), 6, false);
        assert!(result);

        assert!(state.confirmed_slots.get(&1).is_none()); // was already sent

        assert!(state.confirmed_slots.get(&2).is_some());
        assert!(state.confirmed_slots.get(&4).is_some());
        assert!(state.confirmed_slots.get(&6).is_some());
    }

    const PUB_KEY_1: &[u8] = &[
        1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
        1, 1,
    ];
    const PUB_KEY_2: &[u8] = &[
        2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2,
        2, 2,
    ];
    const PUB_KEY_3: &[u8] = &[
        3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3,
        3, 3,
    ];
    const OWNER_KEY_1: &[u8] = &[
        10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 10,
        10, 10, 10, 10, 10, 10, 10, 10, 10,
    ];
    const DATA_1: &[u8] = b"data.1";
    const DATA_2: &[u8] = b"data.2";
    const DATA_3: &[u8] = b"data.2";
    const OWNER_KEY_11111111111111111111111111111111: &[u8] = [
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0,
    ]
    .as_slice();

    #[test]
    fn test_startup_value_repeated_is_still_saved() {
        let mut state = test_state_no_rpc(None);
        let slot: u64 = 1;
        let data_hash = gxhash64(b"data.1", 76);

        state.first_block_to_process = Some(slot);
        // First call with is_startup=true
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash, slot, 0, false);

        // Second call with incremented slot
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            0,
            false,
            data_hash,
            None,
            false,
        );

        // Even if it is the same data, we still save it here, because it could be changed by another slot
        assert_eq!(state.block_account_changes.get(&slot).unwrap().len(), 1);
    }

    #[test]
    fn test_set_account_on_startup_keeps_highest_slot() {
        let mut state = test_state_no_rpc(None);

        let data_hash_1 = gxhash64(b"data.1", 76);
        let data_hash_2 = gxhash64(b"data.1", 76);
        let data_hash_3 = gxhash64(b"data.1", 76);
        let data_hash_4 = gxhash64(b"data.4", 76);

        let owner_account_key_fixed = create_composite_key(OWNER_KEY_1, PUB_KEY_1);
        let pub_key_1_fixed = vec_to_fixed_32(PUB_KEY_1);

        state.first_block_to_process = Some(10);

        // set startup value with slot=8 -> must be set
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_1, 8, 1, false);

        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_1
        );

        // set startup value with slot=7 -> unchanged
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_2, 7, 1, false);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_1
        );

        // set startup value with slot=8, higher write_version -> changed
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_2, 8, 4, false);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_2
        );

        // set startup value with slot=9, lower write_version -> changed
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_3, 9, 0, false);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_3
        );

        // set startup value with slot=10, higher write_version, deleted=true -> all traces removed
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_4, 10, 1, true);

        // verify all traces to the account are removed from hashes
        assert!(state
            .account_cache
            .get_by_key(&owner_account_key_fixed)
            .is_none());
        assert!(state.account_cache.owner(&pub_key_1_fixed).is_none());

        // test with different owner: set up account with OWNER_KEY_1 again
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_1, 11, 0, false);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_1
        );
        assert_eq!(
            state.account_cache.owner(&pub_key_1_fixed).unwrap(),
            vec_to_fixed_32(OWNER_KEY_1)
        );

        // set with different owner (OWNER_KEY_11111111111111111111111111111111) and deleted=true
        let different_owner = OWNER_KEY_11111111111111111111111111111111;
        state.set_account_on_startup(PUB_KEY_1, different_owner, data_hash_4, 12, 0, true);

        // Verify previous values with the other owner are also gone
        assert!(state
            .account_cache
            .get_by_key(&owner_account_key_fixed)
            .is_none());
        assert!(state.account_cache.owner(&pub_key_1_fixed).is_none());

        // set a value 'before' the block where it got deleted. it should remain deleted
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_1, 11, 0, false);
        assert!(state
            .account_cache
            .get_by_key(&owner_account_key_fixed)
            .is_none());

        // set a value 'after' the block where it got deleted. it should remain deleted
        state.set_account_on_startup(PUB_KEY_1, OWNER_KEY_1, data_hash_1, 12, 1, false);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner_account_key_fixed)
                .unwrap(),
            data_hash_1
        );
    }

    #[test]
    fn test_set_account_on_startup_owner_change_cleanup() {
        let mut state = test_state_no_rpc(None);
        let slot1: u64 = 10;
        let slot2: u64 = 20;

        let owner1 = &[
            11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11,
            11, 11, 11, 11, 11, 11, 11, 11, 11, 11,
        ];
        let owner2 = &[
            22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22, 22,
            22, 22, 22, 22, 22, 22, 22, 22, 22, 22,
        ];
        let data_hash1 = gxhash64(b"data.1", 76);
        let data_hash2 = gxhash64(b"data.2", 76);

        state.first_block_to_process = Some(slot1);

        // First call with owner1
        state.set_account_on_startup(PUB_KEY_1, owner1, data_hash1, slot1, 0, false);

        // Verify owner1+pubkey entry exists in the account cache
        let owner1_account_key_fixed = create_composite_key(owner1, PUB_KEY_1);
        let pub_key_1_fixed = vec_to_fixed_32(PUB_KEY_1);
        let owner1_fixed = vec_to_fixed_32(owner1);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner1_account_key_fixed)
                .unwrap(),
            data_hash1
        );
        assert_eq!(
            state.account_cache.owner(&pub_key_1_fixed).unwrap(),
            owner1_fixed
        );

        // Second call with owner2 and higher slot number
        state.set_account_on_startup(PUB_KEY_1, owner2, data_hash2, slot2, 0, false);

        // Verify that owner1+pubkey entry is deleted from the account cache
        assert!(state
            .account_cache
            .get_by_key(&owner1_account_key_fixed)
            .is_none());

        // Verify that owner2+pubkey entry exists in the account cache
        let owner2_account_key_fixed = create_composite_key(owner2, PUB_KEY_1);
        let owner2_fixed = vec_to_fixed_32(owner2);
        assert_eq!(
            state
                .account_cache
                .get_by_key(&owner2_account_key_fixed)
                .unwrap(),
            data_hash2
        );
        assert_eq!(
            state.account_cache.owner(&pub_key_1_fixed).unwrap(),
            owner2_fixed
        );
    }

    #[test]
    fn test_set_account_delete_two_owners_repeat() {
        let mut state = test_state_no_rpc(None);
        let slot: u64 = 1;
        let data_hash = 0;

        state.first_block_to_process = Some(slot);
        // create account there
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            0,
            false, // deleted
            data_hash,
            None,
            false,
        );

        // delete account here
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_11111111111111111111111111111111,
            0,
            true, // deleted
            data_hash,
            None,
            false,
        );

        // Assert that self.block_account_entries(slot_number) is empty for the slot+1
        let slot_changes = state.block_account_changes.get(&slot).unwrap();
        assert!(!slot_changes.is_empty());
        assert!(slot_changes.len() == 2);

        let acc_owner_1 = create_composite_key(OWNER_KEY_1, PUB_KEY_1);
        let acc_owner_11111 =
            create_composite_key(OWNER_KEY_11111111111111111111111111111111, PUB_KEY_1);

        assert!(slot_changes.contains_key(&acc_owner_1));
        assert!(slot_changes.contains_key(&acc_owner_11111));
    }

    #[test]
    fn test_set_account_delete_before_ownerchange_repeat() {
        let mut state = test_state_no_rpc(None);
        let slot: u64 = 1;
        let data_hash = 0;

        state.first_block_to_process = Some(slot);
        // create account there
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            0,
            false, // deleted
            data_hash,
            None,
            false,
        );

        // delete account here
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            0,
            true, // deleted
            data_hash,
            None,
            false,
        );

        // delete account here
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_11111111111111111111111111111111,
            0,
            true, // deleted
            data_hash,
            None,
            false,
        );

        // Assert that self.block_account_entries(slot_number) is empty for the slot+1
        let slot_changes = state.block_account_changes.get(&slot).unwrap();
        assert!(!slot_changes.is_empty());
        assert!(slot_changes.len() == 2);

        let acc_owner_1 = create_composite_key(OWNER_KEY_1, PUB_KEY_1);
        let acc_owner_11111 =
            create_composite_key(OWNER_KEY_11111111111111111111111111111111, PUB_KEY_1);

        assert!(slot_changes.contains_key(&acc_owner_1));
        assert!(slot_changes.contains_key(&acc_owner_11111));
    }

    #[test]
    fn test_set_account_delete_after_ownerchange_repeat() {
        let mut state = test_state_no_rpc(None);
        let slot: u64 = 1;
        let data_hash = 0;

        state.first_block_to_process = Some(slot);
        // create account there
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            0,
            false,
            data_hash,
            None,
            false,
        );

        // delete account here
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_11111111111111111111111111111111,
            0,
            false,
            data_hash,
            None,
            false,
        );

        // delete account here
        state.set_account(
            slot,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_11111111111111111111111111111111,
            0,
            true, // deleted
            data_hash,
            None,
            false,
        );

        // Assert that self.block_account_entries(slot_number) is empty for the slot+1
        let slot_changes = state.block_account_changes.get(&slot).unwrap();
        assert!(!slot_changes.is_empty());
        assert!(slot_changes.len() == 2);

        let acc_owner_1 = create_composite_key(OWNER_KEY_1, PUB_KEY_1);
        let acc_owner_11111 =
            create_composite_key(OWNER_KEY_11111111111111111111111111111111, PUB_KEY_1);

        assert!(slot_changes.contains_key(&acc_owner_1));
        assert!(slot_changes.contains_key(&acc_owner_11111));
    }

    fn test_state_no_rpc(cursor: Option<u64>) -> State {
        test_state(
            "http://localhost:8899".to_string(),
            "http://localhost:8899".to_string(),
            cursor,
        )
    }

    fn test_state(local_rpc: String, remote_rpc: String, cursor: Option<u64>) -> State {
        State::new(
            RpcClient::new(local_rpc),
            RpcClient::new(remote_rpc),
            cursor,
            "test_cursor.txt".to_string(),
            BlockPrinter::new(None, None, false),
            true,
            DevelopmentConfig::default(),
        )
    }

    #[test]
    fn test_integration_simple() {
        let mut state = new_test_state(Some(99), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );

        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot(100, true);
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);
        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        for slot in [100, 101, 102] {
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    fn concat_keys(owner: &[u8], account: &[u8]) -> [u8; 64] {
        let mut result = [0u8; 64];
        result[..32].copy_from_slice(owner);
        result[32..].copy_from_slice(account);
        result
    }

    #[test]
    fn test_integration_cursor_after_start() {
        // Create state with noop BlockPrinter
        let mut state =
            new_test_state(Some(101), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );

        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot(100, true);
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);
        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        for slot in [101, 102] {
            // slot 100 will not be printed
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_1))
                .unwrap(),
            12345
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
                .unwrap(),
            23456
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_integration_lib_after_cursor() {
        // Create state with noop BlockPrinter
        let mut state = new_test_state(Some(50), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(100, false);

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );

        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot(100, true);
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);
        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        for slot in [100, 101, 102] {
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_1))
                .unwrap(),
            12345
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
                .unwrap(),
            23456
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_integration_no_cursor_set_lib_delayed() {
        // Create state with noop BlockPrinter
        let mut state = new_test_state(None, setup_noop_block_printer_with_logging(true, true));

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot(100, true);
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);

        state.set_lib(50, false);

        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        for slot in [100, 101, 102] {
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_1))
                .unwrap(),
            12345
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
                .unwrap(),
            23456
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_integration_no_cursor_missing_first_blockinfo() {
        // Create state with noop BlockPrinter
        let mut state = new_test_state(None, setup_noop_block_printer_with_logging(true, true));

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );

        state.set_lib(100, false);

        // here we DON'T send block_info for slot 100
        state.set_confirmed_slot(100, true);
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);
        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        for slot in [101, 102] {
            // block 100 is not sent because we didn't get blockinfo for it and had no cursor
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        // this should be inserted even if we don't actually SEND the block
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_1))
                .unwrap(),
            12345
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
                .unwrap(),
            23456
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_integration_cursor_and_lib_after_missing_first_blockinfo_and_confirmed() {
        // Create state with noop BlockPrinter
        let mut state =
            new_test_state(Some(102), setup_noop_block_printer_with_logging(true, true));

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            true,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            true,
        );

        // here we DON'T send block_info for slot 100
        // we DON'T send confirmed_slot either
        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot(101, true);

        state.set_lib(101, false);
        state.set_block_info(simple_block_info(102), true);
        state.set_confirmed_slot(102, true);

        // Build expected log messages
        let mut expected_logs = Vec::new();
        // 100 and 101 not sent because cursor is at slot 102
        for slot in [102] {
            // block 100 is not sent because we didn't get blockinfo for it and had no cursor
            expected_logs.push(format!("printing block {} (noop mode)", slot));
            expected_logs.push(format!("printing account_block {} (noop mode)", slot));
        }

        // this should be inserted even if we don't actually SEND the block
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_1))
                .unwrap(),
            12345
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
                .unwrap(),
            23456
        );
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );

        // Validate captured logs
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_late_confirmed_for_sent_slot_does_not_stall() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);
        for slot in 100..=104 {
            state.set_block_info(simple_block_info(slot), true);
        }
        state.set_confirmed_slot_unless_sent(100, true);

        // Agave holds back the Confirmed of 101 until its bank freezes, and confirms 102 and 103
        // first: 101 goes out with them, through the missing parent path
        state.set_confirmed_slot_unless_sent(102, true);
        state.set_confirmed_slot_unless_sent(103, true);
        assert_eq!(state.last_sent_block, Some(103));

        state.set_confirmed_slot_unless_sent(101, true);

        state.set_confirmed_slot_unless_sent(104, true);
        assert_eq!(state.last_sent_block, Some(104));

        let mut expected_logs = Vec::new();
        for slot in 100..=104 {
            expected_logs.push(format!("printing block {} (noop mode)", slot));
        }
        assert_logs_contain_ordered(expected_logs);
    }

    #[test]
    fn test_block_waits_for_its_footer() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);
        state.set_block_producer_time(100, 0, 1_760_000_000_123_456_789, true);
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot_unless_sent(100, true);
        assert_eq!(state.last_sent_block, Some(100));

        state.set_block_info(simple_block_info(101), true);
        state.set_confirmed_slot_unless_sent(101, true);
        assert_eq!(state.last_sent_block, Some(100));

        state.set_block_producer_time(101, 0, 1_760_000_000_523_456_789, true);
        assert_eq!(state.last_sent_block, Some(101));
        assert!(state.block_producer_times.is_empty());
    }

    #[test]
    fn test_block_info_from_rpc_does_not_wait_for_footer() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);
        state.set_block_producer_time(100, 0, 1_760_000_000_123_456_789, true);
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot_unless_sent(100, true);

        state.set_block_info(
            BlockInfo {
                from_rpc: true,
                ..simple_block_info(101)
            },
            true,
        );
        state.set_confirmed_slot_unless_sent(101, true);
        assert_eq!(state.last_sent_block, Some(101));
    }

    #[test]
    fn test_block_time_from_footer() {
        let without_footer = simple_block_info(100);
        assert_eq!(without_footer.timestamp_nanos(), 1_100_000_000_000);
        assert_eq!(
            compose_and_purge_block(100, &without_footer, vec![]).block_producer_time_nanos,
            None
        );

        let with_footer = BlockInfo {
            block_producer_time_nanos: Some(1_100_123_456_789),
            ..simple_block_info(100)
        };
        assert_eq!(with_footer.timestamp_nanos(), 1_100_123_456_789);
        assert_eq!(
            with_footer.firehose_timestamp(),
            Timestamp {
                seconds: 1100,
                nanos: 123_456_789
            }
        );

        let block = compose_and_purge_block(100, &with_footer, vec![]);
        assert_eq!(block.block_producer_time_nanos, Some(1_100_123_456_789));
        assert_eq!(block.block_time.unwrap().timestamp, 1100);
    }

    #[test]
    fn test_lib_never_above_sent_slot() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));

        state.set_lib(99, false);
        for slot in 100..=103 {
            state.set_block_info(simple_block_info(slot), true);
        }
        state.set_confirmed_slot_unless_sent(100, true);
        assert_eq!(state.last_sent_block, Some(100));

        // 101's Confirmed comes late, after 102 is confirmed and rooted
        state.set_confirmed_slot_unless_sent(102, true);
        state.set_lib(102, false);
        state.set_confirmed_slot_unless_sent(101, true);
        state.set_confirmed_slot_unless_sent(103, true);
        assert_eq!(state.last_sent_block, Some(103));

        assert_logs_contain_ordered(vec![
            "preparing to send slot 100 (account_changes=0, txs=0, parent=99, lib=99)".to_string(),
            "preparing to send slot 101 (account_changes=0, txs=0, parent=100, lib=101)"
                .to_string(),
            "preparing to send slot 102 (account_changes=0, txs=0, parent=101, lib=102)"
                .to_string(),
            "preparing to send slot 103 (account_changes=0, txs=0, parent=102, lib=102)"
                .to_string(),
        ]);
    }

    #[test]
    fn test_alpenglow_migration_discards_vote_only_slots() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));
        let vote = || ConfirmTransactionWithIndex {
            index: 0,
            bank_id: 0,
            transaction: crate::pb::sf::solana::r#type::v1::ConfirmedTransaction::default(),
        };
        // Every slot writes the Clock sysvar
        let clock: &[u8] = &[7; 32];
        let sysvar: &[u8] = &[8; 32];
        let mut write_version = 100;
        let mut write_clock = |state: &mut State, slot: u64| {
            write_version += 1;
            state.set_account(
                slot,
                0,
                clock,
                slot.to_le_bytes(),
                sysvar,
                write_version,
                false,
                slot,
                None,
                true,
            );
        };

        // TowerBFT up to 105, the block the cluster picks as Alpenglow genesis
        state.set_lib(99, false);
        for slot in 100..=105 {
            write_clock(&mut state, slot);
            state.set_block_info(simple_block_info(slot), true);
            state.set_confirmed_slot_unless_sent(slot, true);
        }
        state.set_account(
            105,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        assert_eq!(state.last_sent_block, Some(105));

        // Migration: vote only slots, processed but never confirmed nor rooted, then discarded
        for slot in 106..=109 {
            write_clock(&mut state, slot);
            let mut block_info = simple_block_info(slot);
            block_info.transaction_count = 1;
            state.set_block_info(block_info, true);
            state.set_transaction(slot, vote(), true);
        }
        state.set_account(
            107,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            2,
            false,
            23456,
            None,
            true,
        );
        assert_eq!(state.last_sent_block, Some(105));

        // First Alpenglow block, built on the genesis block
        write_clock(&mut state, 110);
        state.set_block_info(test_block_info(110, 105), true);
        state.set_account(
            110,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            3,
            false,
            34567,
            None,
            true,
        );
        state.set_confirmed_slot_unless_sent(110, true);
        assert_eq!(state.last_sent_block, Some(110));

        state.set_lib(110, false);
        write_clock(&mut state, 111);
        state.set_block_info(test_block_info(111, 110), true);
        state.set_confirmed_slot_unless_sent(111, true);
        assert_eq!(state.last_sent_block, Some(111));

        let mut expected_logs: Vec<String> = (100..=105)
            .map(|slot| format!("printing block {} (noop mode)", slot))
            .collect();
        expected_logs.push("printing block 110 (noop mode)".to_string());
        expected_logs.push("printing block 111 (noop mode)".to_string());
        assert_logs_contain_ordered(expected_logs);
        testing_logger::validate(|captured_logs| {
            for slot in 106..=109 {
                let printed = format!("printing block {} ", slot);
                assert!(
                    !captured_logs.iter().any(|log| log.body.contains(&printed)),
                    "vote only slot {} was sent",
                    slot
                );
            }
        });

        assert!(state
            .account_cache
            .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
            .is_none());
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );
        for slot in 106..=109 {
            assert!(!state.block_account_changes.contains_slot(slot));
            assert!(!state.block_infos.contains_key(&slot));
        }
        assert!(state.transactions.get_mut().unwrap().is_empty());
    }

    #[test]
    fn test_first_send_keeps_changes_of_every_sent_slot() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));

        state.set_account(
            100,
            0,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            false,
        );
        state.set_account(
            101,
            0,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            1,
            false,
            23456,
            None,
            false,
        );
        state.set_account(
            102,
            0,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            1,
            false,
            34567,
            None,
            false,
        );

        // Slots confirmed before the LIB is known pile up and go out in the first send
        state.set_block_info(simple_block_info(100), false);
        state.set_confirmed_slot(100, false);
        state.set_block_info(simple_block_info(101), false);
        state.set_confirmed_slot(101, false);
        assert_eq!(state.last_sent_block, None);

        state.set_lib(90, false);
        state.set_block_info(simple_block_info(102), false);
        state.set_confirmed_slot(102, false);
        assert_eq!(state.last_sent_block, Some(102));

        assert_logs_contain_ordered(
            [100, 101, 102]
                .iter()
                .map(|slot| format!("preparing to send slot {} (account_changes=1,", slot))
                .collect(),
        );
    }

    fn filter_account_changes_owned(
        changes: Option<&HashMap<[u8; 64], AccountWithWriteVersion>>,
        account_cache: &AccountCache,
        slot: u64,
        trace: bool,
    ) -> (Vec<Account>, Vec<StateChange>) {
        let changes: Vec<&AccountWithWriteVersion> = changes
            .into_iter()
            .flat_map(|changes| changes.values())
            .collect();
        let (accounts, state_changes) =
            filter_account_changes(&changes, account_cache, slot, trace);
        let accounts = accounts
            .iter()
            .map(|account| account.to_account(changes[account.source].account.data.clone(), vec![]))
            .collect();
        (accounts, state_changes)
    }

    #[test]
    fn test_purge_drops_transactions_below_lib_and_last_sent() {
        let mut state = create_test_state();
        let transaction = || ConfirmTransactionWithIndex {
            index: 0,
            bank_id: 0,
            transaction: crate::pb::sf::solana::r#type::v1::ConfirmedTransaction::default(),
        };
        for slot in [50, 90, 95, 101, 150] {
            state
                .transactions
                .get_mut()
                .unwrap()
                .insert(slot, vec![transaction()]);
        }

        // Without a sent block, missing parents may still be confirmed from any slot
        state.lib = Some(90);
        state.purge_blocks_up_to(100);
        assert_eq!(state.transactions.get_mut().unwrap().len(), 5);

        state.last_sent_block = Some(100);
        state.purge_blocks_up_to(100);
        let mut kept: Vec<u64> = state
            .transactions
            .get_mut()
            .unwrap()
            .keys()
            .copied()
            .collect();
        kept.sort();
        assert_eq!(kept, vec![95, 101, 150]);
    }

    #[test]
    fn test_update_parent_drops_only_the_cleared_bank() {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));
        state.set_lib(99, false);
        let transaction = |index: usize, bank_id: BankId| ConfirmTransactionWithIndex {
            index,
            bank_id,
            transaction: crate::pb::sf::solana::r#type::v1::ConfirmedTransaction::default(),
        };
        let (cleared, replacement) = (7, 8);

        // The cleared bank starts slot 100
        state.set_account(
            100,
            cleared,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            100,
            cleared,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            2,
            false,
            23456,
            None,
            true,
        );
        state.set_transaction(100, transaction(0, cleared), true);
        // The replacement bank's notifications arrive before the UpdateParent
        state.set_account(
            100,
            replacement,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            3,
            false,
            34567,
            None,
            true,
        );
        state.set_transaction(100, transaction(0, replacement), true);

        state.clear_bank(100, cleared);

        // A transaction of the cleared bank still in flight on another thread
        state.set_transaction(100, transaction(1, cleared), true);
        state.set_account(
            100,
            cleared,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            4,
            false,
            12345,
            None,
            true,
        );
        state.set_transaction(100, transaction(1, replacement), true);

        let transactions = state.transactions.get_mut().unwrap().get(&100).unwrap();
        assert_eq!(
            transactions
                .iter()
                .map(|tx| (tx.index, tx.bank_id))
                .collect::<Vec<_>>(),
            vec![(0, replacement), (1, replacement)]
        );
        let changes = state.block_account_changes.get(&100).unwrap();
        assert_eq!(changes.len(), 1);
        assert!(changes.values().all(|change| change.bank_id == replacement));

        state.set_block_info(
            BlockInfo {
                transaction_count: 2,
                ..simple_block_info(100)
            },
            true,
        );
        state.set_confirmed_slot_unless_sent(100, true);
        assert_eq!(state.last_sent_block, Some(100));
        assert!(state.cleared_banks.is_empty());
    }

    fn new_test_state_with_block() -> State {
        let mut state =
            new_test_state(Some(100), setup_noop_block_printer_with_logging(true, true));
        state.with_block = true;
        state.set_lib(99, false);
        state
    }

    fn bank_transaction(index: usize, bank_id: BankId) -> ConfirmTransactionWithIndex {
        ConfirmTransactionWithIndex {
            index,
            bank_id,
            transaction: crate::pb::sf::solana::r#type::v1::ConfirmedTransaction::default(),
        }
    }

    fn bank_block_info(
        slot: u64,
        parent_slot: u64,
        transaction_count: u64,
        bank_id: BankId,
    ) -> BlockInfo {
        BlockInfo {
            transaction_count,
            bank_id: Some(bank_id),
            ..test_block_info(slot, parent_slot)
        }
    }

    /// Sends 100 to 105, then replays 106 as a vote-only block in bank 1, which the Alpenglow
    /// migration purges without notifying, and as an Alpenglow block in bank 2.
    fn replay_reused_slot(state: &mut State) {
        for slot in 100..=105 {
            state.set_block_info(simple_block_info(slot), true);
            state.set_confirmed_slot_unless_sent(slot, true);
        }
        assert_eq!(state.last_sent_block, Some(105));

        let (vote_only, alpenglow) = (1, 2);
        state.add_slot_bank(106, vote_only);
        state.set_account(
            106,
            vote_only,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            2,
            false,
            23456,
            None,
            true,
        );
        state.set_transaction(106, bank_transaction(0, vote_only), true);
        state.set_block_info(bank_block_info(106, 105, 1, vote_only), true);

        state.add_slot_bank(106, alpenglow);
        state.set_account(
            106,
            alpenglow,
            PUB_KEY_3,
            DATA_3,
            OWNER_KEY_1,
            3,
            false,
            34567,
            None,
            true,
        );
        state.set_transaction(106, bank_transaction(0, alpenglow), true);
        state.set_block_info(bank_block_info(106, 105, 1, alpenglow), true);
    }

    #[test]
    fn test_reused_slot_keeps_only_the_confirmed_bank() {
        let mut state = new_test_state_with_block();
        replay_reused_slot(&mut state);

        state.set_confirmed_bank(106, 2);
        state.set_confirmed_slot_unless_sent(106, true);
        assert_eq!(state.last_sent_block, Some(106));

        assert_logs_contain_ordered(vec![
            "slot 106 keeps bank 2, dropped 1 transactions and 1 account changes of replaced banks [1]".to_string(),
            "preparing to send slot 106 (account_changes=1, txs=1, parent=105, lib=99)".to_string(),
        ]);
        assert!(state
            .account_cache
            .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_2))
            .is_none());
        assert_eq!(
            state
                .account_cache
                .get_by_key(&concat_keys(OWNER_KEY_1, PUB_KEY_3))
                .unwrap(),
            34567
        );
        assert!(state.slot_banks.is_empty());
        assert!(state.confirmed_banks.is_empty());
    }

    #[test]
    fn test_reused_slot_without_its_own_confirmed_keeps_the_last_frozen_bank() {
        let mut state = new_test_state_with_block();
        replay_reused_slot(&mut state);

        // Confirmed through an ancestor walk that did not carry the slot's bank
        state.set_confirmed_slot_unless_sent(106, true);
        assert_eq!(state.last_sent_block, Some(106));

        assert_logs_contain_ordered(vec![
            "slot 106 keeps bank 2, dropped 1 transactions and 1 account changes of replaced banks [1]".to_string(),
            "preparing to send slot 106 (account_changes=1, txs=1, parent=105, lib=99)".to_string(),
        ]);
    }

    #[test]
    fn test_single_bank_slot_keeps_everything() {
        let mut state = new_test_state_with_block();
        let bank = 5;

        state.add_slot_bank(100, bank);
        // Confirmed can reach the plugin before the block metadata
        state.set_confirmed_bank(100, bank);
        state.set_confirmed_slot_unless_sent(100, true);
        state.set_account(
            100,
            bank,
            PUB_KEY_1,
            DATA_1,
            OWNER_KEY_1,
            1,
            false,
            12345,
            None,
            true,
        );
        state.set_account(
            100,
            bank,
            PUB_KEY_2,
            DATA_2,
            OWNER_KEY_1,
            2,
            false,
            23456,
            None,
            true,
        );
        state.set_transaction(100, bank_transaction(0, bank), true);
        state.set_transaction(100, bank_transaction(1, bank), true);
        assert_eq!(state.last_sent_block, None);

        state.set_block_info(bank_block_info(100, 99, 2, bank), true);
        assert_eq!(state.last_sent_block, Some(100));

        assert_logs_contain_ordered(vec![
            "preparing to send slot 100 (account_changes=2, txs=2, parent=99, lib=99)".to_string(),
        ]);
        testing_logger::validate(|captured_logs| {
            assert!(!captured_logs
                .iter()
                .any(|log| log.body.contains("replaced banks")));
        });
    }

    #[test]
    fn test_banks_never_announced_for_the_slot_are_kept() {
        let mut state = new_test_state_with_block();

        // Block info from RPC: no bank is known for the slot
        state.set_transaction(100, bank_transaction(0, 1), true);
        state.set_transaction(100, bank_transaction(1, 2), true);
        state.set_block_info(
            BlockInfo {
                transaction_count: 2,
                from_rpc: true,
                ..test_block_info(100, 99)
            },
            true,
        );
        state.set_confirmed_slot_unless_sent(100, true);
        assert_eq!(state.last_sent_block, Some(100));

        // The kept bank is known, but Agave never announced bank 9 for the slot
        state.add_slot_bank(101, 2);
        state.set_transaction(101, bank_transaction(0, 2), true);
        state.set_transaction(101, bank_transaction(1, 9), true);
        state.set_block_info(bank_block_info(101, 100, 2, 2), true);
        state.set_confirmed_bank(101, 2);
        state.set_confirmed_slot_unless_sent(101, true);
        assert_eq!(state.last_sent_block, Some(101));

        assert_logs_contain_ordered(vec![
            "preparing to send slot 100 (account_changes=0, txs=2, parent=99, lib=99)".to_string(),
            "preparing to send slot 101 (account_changes=0, txs=2, parent=100, lib=99)".to_string(),
        ]);
    }

    #[test]
    fn test_replaced_bank_transactions_do_not_complete_the_block() {
        let mut state = new_test_state_with_block();
        let (replaced, kept) = (1, 2);
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot_unless_sent(100, true);

        state.add_slot_bank(101, replaced);
        state.set_transaction(101, bank_transaction(0, replaced), true);
        state.set_block_info(bank_block_info(101, 100, 1, replaced), true);

        state.add_slot_bank(101, kept);
        state.set_transaction(101, bank_transaction(0, kept), true);
        state.set_block_info(bank_block_info(101, 100, 2, kept), true);
        state.set_confirmed_bank(101, kept);
        // Two transactions are in, but one is from the replaced bank
        state.set_confirmed_slot_unless_sent(101, true);
        assert_eq!(state.last_sent_block, Some(100));

        // A transaction of the replaced bank still in flight
        state.set_transaction(101, bank_transaction(1, replaced), true);
        assert_eq!(state.last_sent_block, Some(100));

        state.set_transaction(101, bank_transaction(1, kept), true);
        assert_eq!(state.last_sent_block, Some(101));
        assert_logs_contain_ordered(vec![
            "slot 101 keeps bank 2, dropped 2 transactions and 0 account changes of replaced banks [1]".to_string(),
            "preparing to send slot 101 (account_changes=0, txs=2, parent=100, lib=99)".to_string(),
        ]);
    }

    #[test]
    fn test_replaced_bank_block_info_does_not_complete_the_block() {
        let mut state = new_test_state_with_block();
        let (replaced, kept) = (1, 2);
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot_unless_sent(100, true);

        state.add_slot_bank(101, replaced);
        state.set_transaction(101, bank_transaction(0, replaced), true);
        state.set_block_info(bank_block_info(101, 100, 1, replaced), true);

        state.add_slot_bank(101, kept);
        state.set_confirmed_bank(101, kept);
        state.set_confirmed_slot_unless_sent(101, true);
        // The transaction count matches, but the block info is the replaced bank's
        state.set_transaction(101, bank_transaction(0, kept), true);
        assert_eq!(state.last_sent_block, Some(100));

        state.set_block_info(bank_block_info(101, 100, 1, kept), true);
        assert_eq!(state.last_sent_block, Some(101));
        assert_logs_contain_ordered(vec![
            "slot 101 keeps bank 2, dropped 1 transactions and 0 account changes of replaced banks [1]".to_string(),
            "preparing to send slot 101 (account_changes=0, txs=1, parent=100, lib=99)".to_string(),
        ]);
    }

    #[test]
    fn test_replacement_bank_footer_waits_for_its_block_info() {
        let mut state = new_test_state_with_block();
        let (replaced, kept) = (1, 2);
        let (replaced_time, kept_time) = (1_760_000_000_123_456_789, 1_760_000_000_523_456_789);
        state.set_block_producer_time(100, 0, 1_760_000_000_000_000_000, true);
        state.set_block_info(simple_block_info(100), true);
        state.set_confirmed_slot_unless_sent(100, true);
        assert_eq!(state.last_sent_block, Some(100));

        state.add_slot_bank(101, replaced);
        state.set_transaction(101, bank_transaction(0, replaced), true);
        state.set_block_producer_time(101, replaced, replaced_time, true);
        state.set_block_info(bank_block_info(101, 100, 1, replaced), true);

        // Agave sends the footer during replay, before the bank freezes
        state.add_slot_bank(101, kept);
        state.set_transaction(101, bank_transaction(0, kept), true);
        state.set_block_producer_time(101, kept, kept_time, true);
        assert_eq!(
            state.block_infos[&101].block_producer_time_nanos,
            Some(replaced_time)
        );

        state.set_block_info(bank_block_info(101, 100, 1, kept), true);
        assert_eq!(
            state.block_infos[&101].block_producer_time_nanos,
            Some(kept_time)
        );
        assert!(state.block_producer_times.is_empty());

        state.set_confirmed_bank(101, kept);
        state.set_confirmed_slot_unless_sent(101, true);
        assert_eq!(state.last_sent_block, Some(101));
    }

    #[test]
    fn test_sharded_map_counts_keys_that_do_not_belong_to_their_shard() {
        let map = ShardedMap::<u8>::default();
        let mut key = [7u8; 32];
        key[16] = 3;
        map.insert(key, 1);
        // The System program: the one legitimate all-zero key, in shard 0.
        map.insert([0u8; 32], 2);
        assert_eq!(
            (0..SHARDS).map(|shard| map.misplaced(shard)).sum::<usize>(),
            0
        );

        // The memory behind entries turned to zeros, as when the kernel dropped the pages
        // backing them.
        lock(&map.shards[3]).insert([0u8; 32], 9);
        let mut key = [1u8; 32];
        key[16] = 0;
        lock(&map.shards[5]).insert(key, 9);
        assert_eq!(map.misplaced(3), 1);
        assert_eq!(map.misplaced(5), 1);
        assert_eq!(map.misplaced(0), 0);
        assert_eq!(map.get(&[0u8; 32]), Some(2));
    }

    #[test]
    fn test_sharded_map_check_walks_the_shards_in_bounded_rounds() {
        let map = ShardedMap::<u8>::default();
        for i in 0..5u8 {
            let mut key = [i + 1; 32];
            key[16] = 0;
            map.insert(key, i);
        }
        map.insert([0u8; 32], 9);
        // Two all-zero keys in shard 0: one too many, found in whichever round sees the one a
        // lookup does not reach.
        // SAFETY: a duplicate key leaves the table in an unspecified but memory-safe state,
        // which is the point: lookups keep working on the entries the check walks.
        unsafe { lock(&map.shards[0]).insert_unique_unchecked([0u8; 32], 9) };
        let mut key = [4u8; 32];
        key[16] = 1;
        lock(&map.shards[2]).insert(key, 9);

        let mut cursor = CheckCursor::default();
        let mut rounds = Vec::new();
        // 7 entries in shard 0 take 4 rounds of 2 (the last one, short, closes the shard).
        for _ in 0..4 {
            rounds.push(map.check(&mut cursor, 2));
        }
        assert!(rounds.iter().all(|round| round.shard == 0));
        assert_eq!(rounds.iter().map(|round| round.misplaced).sum::<usize>(), 1);
        assert_eq!(cursor, CheckCursor { shard: 1, skip: 0 });
        // The legitimate all-zero key alone is never a finding, however the rounds fall.
        assert_eq!(map.misplaced(0), 1);
        assert_eq!(ShardedMap::<u8>::default().misplaced(0), 0);

        // Empty shard: one round, nothing found, cursor moves on.
        assert_eq!(
            map.check(&mut cursor, 2),
            CheckRound {
                shard: 1,
                misplaced: 0
            }
        );
        assert_eq!(
            map.check(&mut cursor, 2),
            CheckRound {
                shard: 2,
                misplaced: 1
            }
        );
        assert_eq!(cursor.shard, 3);

        // The cursor wraps around after the last shard.
        cursor = CheckCursor {
            shard: SHARDS - 1,
            skip: 0,
        };
        map.check(&mut cursor, 2);
        assert_eq!(cursor.shard, 0);
    }

    /// Enough entries in one shard for its table to exceed `table_alloc::MAP_THRESHOLD`, so
    /// on Linux the table is resized from the global allocator into a mapping and freed from
    /// it: 70,000 entries need 131,072 buckets of 32 + 8 bytes, over 5 MB.
    #[test]
    fn test_sharded_map_shard_survives_growing_into_a_mapped_table() {
        let map = ShardedMap::<u64>::default();
        let keys: Vec<[u8; 32]> = (0..70_000u32)
            .map(|i| {
                let mut key = [0u8; 32];
                key[..4].copy_from_slice(&i.to_le_bytes());
                key[16] = 9;
                key[31] = 1;
                key
            })
            .collect();
        for (i, key) in keys.iter().enumerate() {
            map.insert(*key, i as u64);
        }
        assert!(lock(&map.shards[9]).capacity() >= 70_000);
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(map.get(key), Some(i as u64));
        }
        assert_eq!(map.len(), 70_000);
        assert_eq!(map.misplaced(9), 0);
        assert_eq!(
            (0..SHARDS).map(|shard| map.misplaced(shard)).sum::<usize>(),
            0
        );
        drop(map);
    }

    #[test]
    fn test_account_cache_reports_no_misplaced_entries_during_startup_or_after() {
        let mut cache = AccountCache::default();
        cache
            .set_on_startup([1u8; 32], [2u8; 32], 10, 1, false)
            .unwrap();
        let mut cursor = CheckCursor::default();
        assert_eq!(cache.check(&mut cursor, usize::MAX), None);
        assert_eq!(cursor, CheckCursor::default());
        cache.end_startup();
        cache.insert([1u8; 32], [3u8; 32], 11);
        let rounds: Vec<CheckRound> = (0..SHARDS)
            .map(|_| cache.check(&mut cursor, usize::MAX).unwrap())
            .collect();
        assert!(rounds.iter().all(|round| round.misplaced == 0));
        assert_eq!(
            rounds.iter().map(|round| round.shard).collect::<Vec<_>>(),
            (0..SHARDS).collect::<Vec<_>>()
        );
        assert_eq!(cursor, CheckCursor::default());
    }

    /// The pending changes of a slot, merged across shards.
    impl PendingAccountChanges {
        fn get(&self, slot: &u64) -> Option<AccountChanges> {
            if !self.contains_slot(*slot) {
                return None;
            }
            let mut merged = AccountChanges::default();
            for shard in &self.shards {
                if let Some(changes) = Self::lock(shard).get(slot) {
                    merged.extend(changes.iter().map(|(key, change)| (*key, change.clone())));
                }
            }
            Some(merged)
        }
    }

    fn split_key(key: &[u8; 64]) -> ([u8; 32], [u8; 32]) {
        let mut owner = [0u8; 32];
        let mut address = [0u8; 32];
        owner.copy_from_slice(&key[..32]);
        address.copy_from_slice(&key[32..]);
        (owner, address)
    }

    /// Lookups and inserts by owner(32) + pubkey(32) key, the layout the tests are written in.
    impl AccountCache {
        fn get_by_key(&self, key: &[u8; 64]) -> Option<u64> {
            let (owner, address) = split_key(key);
            self.data_hash(&owner, &address)
        }

        fn contains_key(&self, key: &[u8; 64]) -> bool {
            self.get_by_key(key).is_some()
        }

        fn insert_key(&mut self, key: [u8; 64], data_hash: u64) {
            let (owner, address) = split_key(&key);
            self.insert(owner, address, data_hash);
        }
    }

    /// The account cache kept as two maps, owner + pubkey -> data hash and pubkey -> owner,
    /// plus a third for the newest snapshot version of each pubkey, with the same update
    /// rules as `AccountCache`.
    #[derive(Default)]
    struct TwoMapCache {
        data_hash: HashMap<[u8; 64], u64>,
        owners: HashMap<[u8; 32], [u8; 32]>,
        startup_versions: HashMap<[u8; 32], u64>,
    }

    impl TwoMapCache {
        fn set_on_startup(
            &mut self,
            owner: [u8; 32],
            address: [u8; 32],
            data_hash: u64,
            version: u64,
            deleted: bool,
        ) {
            if let Some(&existing) = self.startup_versions.get(&address) {
                if existing >= version {
                    return;
                }
            }
            self.startup_versions.insert(address, version);

            if let Some(previous_owner) = self.owners.get(&address) {
                if previous_owner != &owner {
                    self.data_hash
                        .remove(&concat_keys(previous_owner, &address));
                }
            }
            let key = concat_keys(&owner, &address);
            if deleted {
                self.data_hash.remove(&key);
                self.owners.remove(&address);
            } else {
                self.data_hash.insert(key, data_hash);
                self.owners.insert(address, owner);
            }
        }

        fn apply(&mut self, changes: &[StateChange]) {
            for change in changes {
                let owner = vec_to_fixed_32(&change.owner);
                let address = vec_to_fixed_32(&change.address);
                let key = concat_keys(&owner, &address);
                if change.deleted {
                    self.data_hash.remove(&key);
                    if self.owners.get(&address) == Some(&owner) {
                        self.owners.remove(&address);
                    }
                } else {
                    self.data_hash.insert(key, change.data_hash);
                    self.owners.insert(address, owner);
                }
            }
        }
    }

    #[test]
    fn test_account_cache_matches_two_map_cache() {
        const ADDRESSES: u8 = 4;
        const OWNERS: u8 = 3;

        // xorshift64, so failures replay identically
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };

        let mut state = create_test_state();
        let mut expected = TwoMapCache::default();
        let mut write_version = 0u64;

        for slot in 1..20_000u64 {
            if next(500) == 0 {
                expected.startup_versions.clear();
                state.delete_startup_info();
            } else if next(4) == 0 {
                let owner = [1 + next(OWNERS as u64) as u8; 32];
                let address = [10 + next(ADDRESSES as u64) as u8; 32];
                let data_hash = next(3);
                let deleted = next(5) == 0;
                // Versions out of order, so some are older than one already received
                let startup_slot = next(8);
                let startup_write_version = next(4);
                expected.set_on_startup(
                    owner,
                    address,
                    data_hash,
                    (startup_slot << 25) | startup_write_version,
                    deleted,
                );
                state.set_account_on_startup(
                    &address,
                    &owner,
                    data_hash,
                    startup_slot,
                    startup_write_version,
                    deleted,
                );
            } else {
                let mut changes: AccountChanges = HashMap::default();
                for _ in 0..1 + next(6) {
                    write_version += 1;
                    let owner = [1 + next(OWNERS as u64) as u8; 32];
                    let address = [10 + next(ADDRESSES as u64) as u8; 32];
                    let data_hash = next(3);
                    let deleted = next(5) == 0;
                    let account =
                        create_test_account(address.to_vec(), owner.to_vec(), vec![], deleted);
                    changes.insert(
                        concat_keys(&owner, &address),
                        create_test_account_with_version(account, write_version, data_hash),
                    );
                }
                let (_, state_changes) = filter_account_changes(
                    &changes.values().collect::<Vec<_>>(),
                    &state.account_cache,
                    slot,
                    false,
                );
                expected.apply(&state_changes);
                state.apply_cache_changes(state_changes);
            }

            assert_eq!(state.account_cache.len(), expected.owners.len());
            assert_eq!(
                state.account_cache.startup_versions(),
                expected.startup_versions.len()
            );
            for a in 0..ADDRESSES {
                let address = [10 + a; 32];
                assert_eq!(
                    state.account_cache.owner(&address),
                    expected.owners.get(&address).copied(),
                    "owner of address {} after slot {}",
                    a,
                    slot
                );
                for o in 0..OWNERS {
                    let owner = [1 + o; 32];
                    assert_eq!(
                        state.account_cache.data_hash(&owner, &address),
                        expected
                            .data_hash
                            .get(&concat_keys(&owner, &address))
                            .copied(),
                        "data hash of address {} under owner {} after slot {}",
                        a,
                        o,
                        slot
                    );
                }
            }
        }
    }
}

fn compose_and_purge_block(
    slot: u64,
    block_info: &BlockInfo,
    transactions_with_index: Vec<ConfirmTransactionWithIndex>,
) -> Block {
    Block {
        previous_blockhash: block_info.parent_hash.clone(),
        blockhash: block_info.block_hash.clone(),
        slot,
        transactions: transactions_with_index
            .into_iter()
            .map(|ti| ti.transaction)
            .collect(),
        rewards: block_info.rewards.clone(),
        block_time: Some(UnixTimestamp {
            timestamp: block_info.timestamp.seconds,
        }),
        parent_slot: block_info.parent_slot,
        block_height: match block_info.height {
            Some(height) => Some(BlockHeight {
                block_height: height,
            }),
            None => None,
        },
        block_producer_time_nanos: block_info.block_producer_time_nanos,
    }
}
