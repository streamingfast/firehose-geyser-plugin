# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## v5.0.0-beta.0-fh3.0

* Bumped to [Agave 5.0.0-beta.0](https://github.com/anza-xyz/agave/releases/tag/v5.0.0-beta.0), a beta of the 5.0 line. The Docker image's Solana validator is now `v5.0.0-beta.0-fh3.0`. Agave 5.0.0-beta.0 is not on crates.io yet, so `solana-rpc-client`, `solana-rpc-client-api` and `solana-transaction-status` come from the upstream `v5.0.0-beta.0` tag, pinned by commit. `rust-toolchain.toml` moves to Rust 1.100.1, the version Agave 5.0.0-beta.0 builds with. Agave 5 runs Alpenglow only and cannot follow a cluster that has not activated it.
* The Geyser plugin interface stays at `agave-geyser-plugin-interface` `8.0.0`, and Agave 5.0.0-beta.0 changes nothing in the Geyser plugin manager or the plugin host. The `solana-*` SDK crates the plugin converts are at the same versions.
* Agave now cancels the replay of a slot that finality excludes. The transactions it replayed before that are sent to the plugin, but the bank is never frozen or confirmed. The plugin drops the slot when the LIB passes it, like any abandoned fork.
* `ACTIVATIONS.md`: Agave 5.0.0-beta.0 uses the feature IDs of the 4.5.0 rekeying, the same as Agave 4.5.x, instead of those of 5.0.0-alpha.2. Added `reject_unregistered_static_syscalls` (SIMD-0706), not activated, which changes which program deployments succeed. Agave no longer checks `account_data_direct_mapping`, `virtual_address_space_adjustments` and `deplete_cu_meter_on_vm_failure`, active on every cluster we serve, and removes `remaining_compute_units_syscall_enabled`, `libsecp256k1_fail_on_bad_count`, `chained_merkle_conflict_duplicate_proofs`, `verify_retransmitter_signature`, `vote_only_retransmitter_signed_fec_sets`, `deprecate_legacy_vote_ixs` and `full_inflation::devnet_and_testnet`, never activated. Since the last check, `set_lamports_per_byte_to_2575`, `disable_sbpf_v0_v1_v2_deployment` and `loader_v3_set_program_data_to_elf_length` are activated on mainnet; they change values only. Statuses checked on 2026-12-23.

## v5.0.0-alpha.2-fh3.0

* Bumped to [Agave 5.0.0-alpha.2](https://github.com/anza-xyz/agave/releases/tag/v5.0.0-alpha.2), an alpha of the new 5.0 line. The Docker image's Solana validator is now `v5.0.0-alpha.2-fh3.0`. Agave 5.0.0-alpha.2 is not on crates.io yet, so `solana-rpc-client`, `solana-rpc-client-api` and `solana-transaction-status` come from the upstream `v5.0.0-alpha.2` tag, pinned by commit. Agave 5 runs Alpenglow only and cannot follow a cluster that has not activated it.
* The Geyser plugin interface is now `agave-geyser-plugin-interface` `8.0.0`. Agave 5 sends account updates as `ReplicaAccountInfoV5` and transactions as `ReplicaTransactionInfoV5`, which drops `is_vote`. The plugin handles both, with the same output as the older versions. A plugin built for Agave 4.5 would receive no transaction from Agave 5. Agave still sends no transaction index with account updates, so the plugin still matches signatures to fill `transaction_indexes`.
* Agave 5 adds `loaded_accounts_data_size` to the transaction status meta it stores and returns from RPC. The Geyser notification does not carry it, so blocks do not have it.
* Agave 5 adds a `notify_bank_creation` callback and sends `Dead` through `update_bank_status`. The plugin uses neither: a dead bank's data is dropped when the slot's confirmed bank is sent, as before.
* `ACTIVATIONS.md`: added the 6 features new in Agave 5.0.0-alpha.2 (`raise_block_limit_200ms_60m` to `_100m` from SIMD-0698, and `increase_tx_v1_account_lock_limit_128`), none activated and none changing the block's shape. `increase_tx_v1_account_lock_limit` is renamed `increase_tx_v1_account_lock_limit_96`. Agave no longer checks `raise_block_limits_to_100m`, `custom_commission_collector`, `relax_post_exec_min_balance_check` and `loaderv3_programdata_size_floor`, which are active on every cluster we serve, or `deprecate_legacy_vote_ixs`: the vote program now rejects every TowerBFT vote instruction. Since the last check, `direct_account_pointers_in_program_input`, `enable_sha512_syscall`, `enforce_correct_proof_size` and `remove_inactive_stakes` are activated on mainnet. They change values only. Statuses checked on 2026-12-08. Agave 5.0.0-alpha.2 keeps the feature IDs from before the 4.5.0 rekeying, so a 5.0.0-alpha.2 validator on devnet activates features that a 4.5.0 node ignores; mainnet is not affected.

## v4.5.0-fh3.0

* Bumped to [Agave 4.5.0](https://github.com/anza-xyz/agave/releases/tag/v4.5.0) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.5.0-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `6.0.0`, and Agave 4.5.0 changes nothing in the Geyser plugin manager, the plugin host or `transaction-status`.
* `ACTIVATIONS.md`: Agave 4.5.0 gives 30 features new IDs held by a multisig, among them `block_revenue_sharing`, `relax_fee_payer_constraint` and `alpenglow_fast_leader_handover`. None of the old IDs was activated or pending on any cluster, and the new ones are not activated. Since the last check, `direct_account_pointers_in_program_input`, `enable_sha512_syscall`, `enforce_correct_proof_size` and `remove_inactive_stakes` are activated on mainnet, and `disable_sbpf_v0_v1_v2_deployment`, `loader_v3_set_program_data_to_elf_length` and `set_lamports_per_byte_to_2575` on devnet. All of them change values or nothing the plugin receives, not the block's shape. Statuses checked on 2026-12-08.

## v4.5.0-rc.1-fh3.0

* Bumped to [Agave 4.5.0-rc.1](https://github.com/anza-xyz/agave/releases/tag/v4.5.0-rc.1) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.5.0-rc.1-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `6.0.0`, and Agave 4.5.0-rc.1 changes nothing in the Geyser plugin manager, the plugin host or `transaction-status`.
* `ACTIVATIONS.md`: Agave 4.5.0-rc.1 adds, removes and rekeys no feature. Since the last check, `account_data_direct_mapping` is activated on mainnet at slot 473904000; it changes values only, not the block's shape. Statuses checked on 2026-11-27.

## v4.5.0-rc.0-fh3.0

* Bumped to [Agave 4.5.0-rc.0](https://github.com/anza-xyz/agave/releases/tag/v4.5.0-rc.0) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.5.0-rc.0-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `6.0.0`, and Agave 4.5.0-rc.0 changes nothing in the Geyser plugin manager, the plugin host or `transaction-status`.
* Agave 4.5.0-rc.0 reverts the early account checks of loader-v3 `DeployWithMaxDataLen` and `Upgrade` from 4.5.0-beta.0. Such an instruction with a read-only Program, ProgramData or Spill account fails again as in Agave 4.4, with a different error, logs and compute units. The block shape does not change.
* `ACTIVATIONS.md`: Agave 4.5.0-rc.0 adds, removes and rekeys no feature. Added a Devnet column. Since the last check, `virtual_address_space_adjustments` is activated on mainnet at slot 473472000, and `account_data_direct_mapping` is pending on mainnet (it activates at the next epoch). On testnet, `disable_sbpf_v0_v1_v2_deployment`, `loader_v3_set_program_data_to_elf_length`, `loaderv3_programdata_size_floor`, `set_lamports_per_byte_to_2575` and `enforce_correct_proof_size` are activated. All of them change values or nothing the plugin receives, not the block's shape. Statuses checked on 2026-11-25.

## v4.5.0-beta.0-fh3.0

* Bumped to [Agave 4.5.0-beta.0](https://github.com/anza-xyz/agave/releases/tag/v4.5.0-beta.0) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.5.0-beta.0-fh3.0`. `rust-toolchain.toml` moves to Rust 1.99.1, the version Agave 4.5.0-beta.0 builds with, and `solana-hash`, `solana-pubkey`, `solana-signature`, `solana-message` and `solana-transaction` move to the versions Agave locks.
* The Geyser plugin interface is now `agave-geyser-plugin-interface` `6.0.0`. It adds `ReplicaAccountInfoV4`, which carries the index of the transaction that wrote the account. Agave 4.5.0-beta.0 still sends `ReplicaAccountInfoV3`.
* Account blocks now fill the new `transaction_indexes` field of each account, from [firehose-solana#104](https://github.com/streamingfast/firehose-solana/pull/104): the indexes, in ascending order, of the transactions that wrote the account in the slot. The account block keeps only the account's last state in the slot, so the field lists every transaction of the kept bank that wrote it, not only the last one. It is empty when only the runtime wrote the account (rewards, sysvars, feature activations). The plugin takes the index from `ReplicaAccountInfoV4` when Agave sends it, and otherwise, as with Agave 4.5.0-beta.0, which sends `ReplicaAccountInfoV3`, matches the first 8 bytes of the writing transaction's signature against the slot's transactions when the slot is sent. Two transactions of a slot sharing those 8 bytes are left out of the field rather than guessed, which is around a 10^-12 chance for 10,000 transactions. Each pending account change grows by 24 bytes, from 120 to 144, to hold its first writer inline; further writers of the same account in the slot go to the heap. On `tests/throughput_test.rs` with `THROUGHPUT_WRITERS=1`, where one account is written by all 1,000 transactions of each slot, account updates cost the same as without writers, and sending a slot takes about 22 µs (2.5%) longer.
* Added the `BlockRevenueSharing = 7` reward type, from Agave's `solana-reward-info` 9.0.0 (same number as Agave's storage proto). Once `block_revenue_sharing` (SIMD-0123) is active, a stake account's share of the block revenue comes as a separate `BlockRevenueSharing` reward next to its `Staking` reward, under the same pubkey, in the epoch reward distribution blocks. Agave 4.4 put both amounts in the `Staking` reward. The feature is not activated on mainnet or testnet.
* `RewardType` is now `non_exhaustive` in Agave, so the reward type check is now a build-time assertion on `RewardType::VARIANTS`, plus a test that every variant maps to its own block model value.
* Agave now always sends `commission: None` and the value in `commission_bps` for block rewards, without checking `commission_rate_in_basis_points`. That feature is active on mainnet and testnet, so block rewards do not change.
* Agave now sends `Dead` through `update_bank_status` with the bank of the dead slot. The plugin still ignores `Dead`.
* Fixed the RPC fallback for block info under Alpenglow. Agave 4.5 answers `getBlock` with `BlockStatusNotAvailableYet` (-32014) for a confirmed slot until it has rooted it. The plugin re-requested such a slot, local then remote, on every block metadata notification while holding the state lock, and sent nothing past it in the meantime. It now waits for the Rooted notification that reaches the slot before fetching it again.
* Agave moved plugin loading into the new `agave-geyser-plugin-host` crate. The config file format, `libpath` resolution and the `_create_plugin` entry point are unchanged.
* `ACTIVATIONS.md`: added the 13 features new in Agave 4.5.0-beta.0, none activated and none changing the block's shape. `replace_ata_with_p_ata` swaps the Associated Token Account program to a loader-v3 program at activation, which shows up as account writes outside any transaction. `alpenglow_fast_leader_handover` now has a feature ID that can be activated, `FLh2kvwNhDNN6kkQrwdDQ4p5FrgdqxnwykgMUryABRwT`; the plugin already handles its UpdateParent notifications. `loaderv3_programdata_size_floor` is activated on mainnet at slot 466128000, and `remove_inactive_stakes` on testnet at slot 461468256. `virtual_address_space_adjustments` on mainnet and `enable_zk_proof_from_account` on testnet are not activated: their accounts are not feature accounts. Statuses checked on 2026-11-10.

## v4.4.1-fh3.0

* Bumped to [Agave 4.4.1](https://github.com/anza-xyz/agave/releases/tag/v4.4.1) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.4.1-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `5.0.0`. Agave 4.4.1 changes nothing in the Geyser plugin manager or `transaction-status`.
* `ACTIVATIONS.md`: added `loaderv3_programdata_size_floor` (`8whkDenELnfwYLirBc4Wb4H2Z1z5K7tiykpdxJS7cWg1`), not activated on mainnet or testnet. Once active, it changes which transactions fail on loaded account data size; it adds no field. `increase_tx_account_lock_limit` and `virtual_address_space_adjustments` are pending on mainnet, and `enable_zk_proof_from_account` is pending on testnet.

## v4.4.0-fh3.0

* Bumped to [Agave 4.4.0](https://github.com/anza-xyz/agave/releases/tag/v4.4.0) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.4.0-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `5.0.0`. Agave 4.4.0 changes nothing in the Geyser plugin manager or `transaction-status`.
* `ACTIVATIONS.md`: `double_disinflation_rate` has a new feature ID, `ddibiks7RHZR69QXYMCmk4EZNt6WckspTqEEWv6cS38`. It is not activated on mainnet or testnet.

## v4.4.0-rc.1-fh3.0-1

* Fixed blocks and account blocks mixing the data of two banks of the same slot. During the Alpenglow migration, Agave purges the vote-only blocks above the Alpenglow genesis block without notifying plugins, and an Alpenglow block can then reuse one of those slot numbers. The plugin sent the vote-only block's vote transactions, and the account changes only that block made (mostly the balances of the validators that paid for the votes), inside the Alpenglow block. It also held the slot until a later slot went out, because its transaction count never matched.
* The plugin now records the banks Agave creates, freezes and confirms for each slot. When a slot has more than one, it sends only the data of the confirmed bank, or, if the slot got no Confirmed of its own, of the bank whose block metadata came last, and logs a warning with what it dropped. Slots with a single bank, and data from a bank Agave never announced for the slot, are sent as before.
* The same applies when Alpenglow switches a slot to another version of its block: Agave clears the slot's bank without notifying plugins and replays the slot in a new bank.
* A slot whose Confirmed names a bank now waits for that bank's block metadata, and a block footer now goes only to the block of the bank that sent it. Agave sends the footer during replay, before the bank's block metadata, so a replacement bank's footer used to land on the replaced bank's block, and the slot was held for a footer that had already come and then went out without its footer time.
* The plugin now implements `update_bank_status` and `notify_block_metadata_for_bank`, which carry the bank, in place of `update_slot_status` for bank statuses and the deprecated `notify_block_metadata`.

## v4.4.0-rc.1-fh3.0

* Bumped to [Agave 4.4.0-rc.1](https://github.com/anza-xyz/agave/releases/tag/v4.4.0-rc.1) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.4.0-rc.1-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `5.0.0`. Agave 4.4.0-rc.1 changes no feature, and nothing in the Geyser plugin manager or `transaction-status`.
* `ACTIVATIONS.md`: `alpenglow` is activated on mainnet at slot 459648000. `increase_tx_account_lock_limit` and `virtual_address_space_adjustments` on mainnet, and `enable_zk_proof_from_account` on testnet, were listed as `pending` but are not activated: their accounts are empty system accounts, not feature accounts. Statuses checked on 2026-10-27.

## v4.4.0-beta.1-fh3.0-1

* Handle the Alpenglow UpdateParent marker of `alpenglow_fast_leader_handover`. When a leader switches the parent of a slot partway through the block, Agave clears the slot's bank and replays the slot in a new bank. The plugin now drops the transactions and account updates of the cleared bank, including those that arrive after the UpdateParent notification. It keeps those of the new bank. It used to send both banks' data in one block. Pending transactions and account changes now record the bank that produced them, which adds 8 bytes to each.
* Turned on Agave's entry notifications, which Agave requires to send UpdateParent notifications to a plugin. The plugin still ignores the entries themselves.
* The plugin now implements `update_account_for_bank`, `update_account_from_snapshot` and `notify_transaction_for_bank` in place of the deprecated `update_account` and `notify_transaction`.
* Blocks now carry `block_producer_time_nanos`, the time in nanoseconds that the leader wrote in the Alpenglow block footer. The plugin turns on Agave's block footer notifications to read it. The timestamp in the `FIRE BLOCK` line, which becomes the Firehose block time, and the `AccountBlock` timestamp now use it when the block has a footer, instead of the whole-second `block_time`. `block_time` itself is unchanged. Blocks without a footer, which means every block before Alpenglow, are unchanged.
* Agave sends the footer on its entry notification thread, separately from the block metadata, so a block can be confirmed before its footer arrives. Once the plugin has received a footer, it holds each later block until that block's footer arrives, because every block after an Alpenglow block is also an Alpenglow block and Agave rejects one without a footer. Block info the plugin fetches from RPC, for a slot whose notifications it never received, is sent without waiting.
* Adds the optional `block_producer_time_nanos` field to `sf.solana.type.v1.Block`, from [firehose-solana#101](https://github.com/streamingfast/firehose-solana/pull/101).

## v4.4.0-beta.1-fh3.0

* Bumped to [Agave 4.4.0-beta.1](https://github.com/anza-xyz/agave/releases/tag/v4.4.0-beta.1) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The Docker image's Solana validator is now `v4.4.0-beta.1-fh3.0`. The Geyser plugin interface stays at `agave-geyser-plugin-interface` `5.0.0`.
* Agave 4.4.0-beta.1 gives `block_revenue_sharing` (SIMD-0123) a new feature ID, `Crbnc267wkJvFhYakqwWWX57sx5bkrftJLekzy6yWKLT`, and disables the vote program's `DepositDelegatorRewards` instruction. The feature is not activated on mainnet or testnet. `ACTIVATIONS.md` has the new ID and statuses checked on 2026-10-14; no other feature changed status.

## v4.4.0-beta.0-fh3.0-2

* Fixed blocks sent with a LIB above their own slot, which firehose-core rejects (`libnum cannot be greater than block number`). The LIB comes from the latest Rooted notification, and a Rooted can pass a slot still waiting to go out, for example when its Confirmed comes late. With Alpenglow rooting right behind the head, as on devnet, this happens: slot 508940774 went out with `lib=508940775`. The LIB sent with a block is now capped at the block's slot.

## v4.4.0-beta.0-fh3.0-1

* Fixed block and account block FIFO writes landing out of order: each slot was encoded on its own thread, and a smaller/faster slot could reach the FIFO before an earlier, larger one. This hit about 7.5% of account blocks on a devnet node, almost all at the last slot of a 4-slot leader window, and made firehose-core's relayer restart with `cannot link block after reconnection`. Each output (block, account block) now has a single writer thread that drains jobs in the order `print` was called, so writes stay in slot order while encoding stays parallel.
* The cursor file now holds the last slot both outputs have written, so it never moves past a slot one of them has not written yet.
* A panic while encoding a block now stops the plugin at the next slot notification, like a failed FIFO write does. That block used to be skipped silently.
* Validated against the `solana-battlefield` test suite (run locally against an Agave 4.4.0-beta.0 `solana-test-validator` built from upstream with the fork's patch), on top of the workspace unit tests.

## v4.4.0-beta.0-fh3.0

* Bumped to [Agave 4.4.0-beta.0](https://github.com/anza-xyz/agave/releases/tag/v4.4.0-beta.0) (`solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`). The plugin must run in an Agave 4.4 validator: the Docker image's Solana validator is now `v4.4.0-beta.0-fh3.0` (was `v4.3.0-fh3.0`).
* The Geyser plugin interface left the Agave repository ([#15388](https://github.com/anza-xyz/agave/pull/15388)) and is now `agave-geyser-plugin-interface` `5.0.0`, published from [anza-xyz/agave-sdk](https://github.com/anza-xyz/agave-sdk).
  * Transactions only come as `ReplicaTransactionInfoV4` and block metadata only as `ReplicaBlockInfoV5`.
  * The transaction status, rewards and token balances now come as the interface's own borrowed types (`transaction_status_meta`) instead of `solana-transaction-status` types. They carry the same fields, and the plugin's output is unchanged: the output regression test digest is identical.
* Fixed a block sent twice, or the plugin no longer sending blocks, when a slot's Confirmed notification arrives after the slot was sent. Agave 4.4 ([#14936](https://github.com/anza-xyz/agave/pull/14936)) delivers a Confirmed it held back while the slot's bank was not frozen, even when later slots were confirmed meanwhile. The plugin had already sent that slot through its missing parent path, so it sent it again, or, once its block info was purged, kept it in `confirmed_slots` and stopped at it on every later slot. The plugin now ignores a Confirmed for a slot at or below the last sent block. The `send_processed` mode is unchanged.
* Fields the plugin receives and the block model (`sf.solana.type.v1`) has no field for, now listed in `src/type_checks.rs` with the reason:
  * `Reward.commission_bps`. Since mainnet activated SIMD-0291 (commission in basis points) at slot 433296000, Agave sends `commission: None` with the value in `commission_bps`, so `Reward.commission` is empty for every Voting and Staking reward. Since mainnet activated `custom_commission_collector` at slot 445392000, Voting and Staking rewards carry neither field, so a `commission_bps` field in the block model would stay empty for them too. See `ACTIVATIONS.md`.
  * `RewardsAndNumPartitions.num_partitions` and `ReplicaBlockInfoV5.entry_count`.
  * `ReplicaTransactionInfoV4.message_hash`, which is derived from the message the block carries.
* Added `ACTIVATIONS.md`: every feature Agave 4.4.0-beta.0 defines, with its status on mainnet and testnet and its effect on the Firehose block.
* `solana-message` and `solana-transaction` are now `5.0.0`, and `solana-clock` `4.0.0`, the versions the Agave 4.4.0-beta.0 validator compiles. The `solana-*` and `spl-*` crates in `Cargo.lock` match the validator's lock, including `solana-transaction-error` `4.0.0`, whose type crosses the plugin boundary.
* `solana-transaction-status` is declared with its `agave-unstable-api` feature, which the 4.3 interface used to enable. The `solana-transaction-context` dependency is removed; the plugin no longer uses it.
* The Rust toolchain is 1.98.1, matching the Agave 4.4 validator (was 1.97.1).

## v4.3.0-fh3.0-4

* The plugin returns to the OS the memory freed at end of startup. The threads that freed the startup layout of the account cache exit right after, so mimalloc kept that memory for the life of the process: about 1 GB per 20 million accounts in the throughput benchmark, roughly 60 GB on mainnet.
* New `release_free_memory` config flag, off by default. When set, every 100 slots, after the `heap stats` line, the plugin makes mimalloc return the memory it holds but no longer uses and logs the process's heap afterwards. Comparing that with the `heap stats` line just before shows whether the plugin's heap was holding memory it did not use.
* A `heap stats` line follows each `memory stats` line, with the bytes the plugin has allocated and not freed (`plugin_live_bytes`) and the anonymous memory of the whole validator process, resident and swapped (`process_rss_anon`, `process_swap`, from `/proc/self/status`). The plugin shares the process with Agave's heap, so this tells how much of it is the plugin. The count costs nothing measurable in the throughput benchmark.

## v4.3.0-fh3.0-3

* Fixed the first account blocks after startup missing entries. When several confirmed slots went out together in the first send, for example because they were confirmed before the LIB was known, their changes were applied to the account cache before they were sent, so all but the last one dropped every change that was not a deletion.
* Cut the memory used by the account cache from about 300 GB to about 97 GB on mainnet (1.18 billion accounts), and at startup from about 385 GB to about 116 GB. Output is unchanged.
  * The cache keeps one packed 44-byte entry per account, keyed by pubkey, instead of two maps (owner + pubkey to data hash, and pubkey to owner). Owners are stored once and referenced by index.
  * The cache is split in 256 shards that grow one at a time. A single map briefly holds both its old and new tables while growing, which at this size meant tens of GB more.
  * During startup, the newest snapshot version of each account is kept in its cache entry instead of in a second map keyed by pubkey.
  * In the `memory stats` log line, `account_data_hash=` and `account_owners=` are replaced by `account_cache=`.
* Transactions of fork slots are dropped once the slot is at or below both the LIB and the last sent block. They were kept until restart (188 slots and about 200k transactions on a mainnet node).
* Account updates and transactions from different validator threads no longer wait on each other. They take the state lock in shared mode: account updates write to pending changes split in 16 shards, each behind its own lock, and transactions to a map behind its own lock. Only block processing, and a transaction arriving after its slot is confirmed, take the state lock exclusively. In the throughput benchmark on Linux, with 8 threads sending interleaved account updates and transactions, a callback takes about 300 ns instead of 430 ns, for the same CPU time.
* Snapshot accounts at startup, which Agave sends from one thread per CPU while generating its index, are recorded in parallel under the shared state lock: the cache shards have their own locks, and an account's version check and update happen under its shard's lock. The end-of-startup conversion runs on 8 threads. In the throughput benchmark on Linux with 8 threads, startup takes about 290 ns per account instead of 380 ns, and the conversion about 27 ms instead of 175 ms for 20 million accounts.
* The locks written by every callback (the state lock, the pending changes shards, the transactions map) sit on their own cache lines, so threads writing them do not slow down threads reading the fields next to them.
* Account updates hold the state lock for less time: the data is hashed and copied before taking it, and pending account data is moved into the block when it is sent instead of copied three times. Block processing, which holds the lock exclusively, takes about 1.0 ms per slot in the throughput benchmark on Linux instead of 1.5 ms.
* Blocks are encoded to base64 on their printer thread instead of on rayon's global thread pool, which took about 24% more CPU.

## v4.3.0-fh3.0-1

* The Docker image now takes its `firecore` binary from the `latest` firehose-core image instead of pinning a version (was `v1.14.5`), so each build picks up the newest firehose-core release, currently [v1.20.1](https://github.com/streamingfast/firehose-core/releases/tag/v1.20.1).

## v4.3.0-fh3.0

* Bumped to [Agave 4.3.0](https://github.com/anza-xyz/agave/releases/tag/v4.3.0) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`), 5 upstream commits past `v4.3.0-rc.1`. The Geyser plugin interface, `transaction-status`, `transaction-context` and the `rpc-client` crates are untouched in this range, so no plugin code change was required.
* Aligned the Docker image's Solana validator to `v4.3.0-fh3.0` (was `v4.3.0-rc.1-fh3.0`).
* The `logger` test plugin now pins `agave-geyser-plugin-interface` to `=4.3.0` like the main crate, and the crate version is `4.3.0` (it had stayed at `4.3.0-rc.0` through the rc.1 bump).
* `rust-toolchain.toml` and the standalone `solana-*` pins are unchanged. The `Cargo.lock` change is limited to the 34 Agave-versioned crates; no transitive dependency moved.
* Validated against the `solana-battlefield` test suite (run locally against an Agave 4.3.0 `solana-test-validator` built from the fork), on top of the workspace unit tests.

## v4.3.0-rc.1-fh3.0

* Every 100 slots the plugin now logs two diagnostic lines. `memory stats` gives the size of each map it holds between notifications (pending account changes and data bytes, pending and stale transaction slots, block infos, confirmed and processed slots, account caches), the number of transactions and account updates received for a slot at or below the last sent block, and the number and bytes of block writes still waiting on the fifos. `callback timings` gives, since the previous line, the call count, total and max time of `update_account`, `notify_transaction`, `notify_block_metadata` and `update_slot_status`, of waiting for the state lock, and of blocking `getBlock` RPC fallback calls. Together they show whether a lagging validator is waiting on the plugin and which part of it.
* Raised `max_supported_transaction_version` to 1 on the RPC block-info fallback. The setting is inert today because that call asks for `TransactionDetails::Signatures`, which `getBlock` encodes without checking the version, but at 0 the call would start failing on blocks holding a v1 transaction if the request ever asked for full transactions.
* Bumped to [Agave 4.3.0-rc.1](https://github.com/anza-xyz/agave/releases/tag/v4.3.0-rc.1) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`), 5 upstream commits past `v4.3.0-rc.0`. The Geyser plugin interface, `transaction-status`, `transaction-context` and the `rpc-client` crates are untouched in this range.
* Agave 4.3.0-rc.1 moves `solana-reward-info` from 6.3.0 to 7.0.0, which adds `RewardType::VATDebit` for the validator admission ticket burn (the reward carries a negative `lamports` value). The plugin maps it to the new `VATDebit = 6` value of `sf.solana.type.v1.RewardType`, and the reward type check covers it. Repinned the `buf.build/streamingfast/firehose-solana` dependency to the commit carrying that value.
* Aligned the Docker image's Solana validator to `v4.3.0-rc.1-fh3.0` (was `v4.3.0-rc.0-fh3.0`). `rust-toolchain.toml` and the standalone `solana-*` pins are unchanged: Agave 4.3.0-rc.1 resolves the same versions as rc.0.

## v4.3.0-rc.0-fh3.0

* Bumped to [Agave 4.3.0-rc.0](https://github.com/anza-xyz/agave/releases/tag/v4.3.0-rc.0) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`), which is 16 upstream commits past `v4.3.0-beta.2` and covers the `v4.3.0-beta.3` and `v4.3.0-rc.0` releases. All five crates are published and unyanked.
* Aligned the Docker image's Solana validator to `v4.3.0-rc.0-fh3.0` (was `v4.3.0-beta.2-fh3.0`).
* No plugin code change was required. The Geyser plugin interface is untouched in this range, as are `transaction-status`, `transaction-context` and the `rpc-client` crates — no trait signature changes, no field changes on `ReplicaAccountInfo*`, `ReplicaTransactionInfo*`, `ReplicaBlockInfo*` or `TransactionStatusMeta`.
* `rust-toolchain.toml` stays at `1.97.1` and the standalone `solana-*` pins are unchanged: Agave 4.3.0-rc.0 resolves the same `solana-hash` 4.6.0, `solana-pubkey` 4.3.0, `solana-signature` 3.5.2, `solana-clock` 3.2.0, `solana-commitment-config` 3.1.1, `solana-message` 4.5.0 and `solana-transaction` 4.2.0. The `Cargo.lock` change is limited to the 35 Agave-versioned crates; no transitive dependency moved.
* Upstream fixed the same class of bug the transaction v1 work addressed, on a path the plugin does not use: `storage-proto` was reading every stored V1 message back as a V0, dropping its inline compute budget, because it branched on `versioned`, which is true for V0 and V1 alike ([#14874](https://github.com/anza-xyz/agave/pull/14874)). That is the Bigtable decode path. The plugin builds its protobuf straight from `VersionedMessage` and reads the V1 config directly, so it was never affected.
* Validated against the `solana-battlefield` test suite (run locally against an Agave 4.3.0-rc.0 `solana-test-validator` built from the fork), on top of the workspace unit tests.

## v4.3.0-beta.2-fh3.0-1

* Emit the `version` and `transaction_config` fields added to `sf.solana.type.v1.Message` in [firehose-solana v1.4.0](https://github.com/streamingfast/firehose-solana/releases/tag/v1.4.0), for Solana transaction v1 (SIMD-0296, SIMD-0385). Transaction v1 activated on devnet at slot 492480000 and reaches mainnet around September 9.
* `version` carries the wire version, so 0 for a v0 message and 1 for a v1 message, and stays unset for a legacy message. The plugin already decoded a v1 message but reported it through the `versioned` boolean, which cannot distinguish v0 from v1. `versioned` is unchanged.
* `transaction_config` carries the compute budget a v1 message holds inline, which the plugin previously dropped. Legacy and v0 messages request the same settings through ComputeBudget program instructions and leave the field unset, as does a v1 message that requests nothing. Both the `ReplicaTransactionInfoV3` and `ReplicaTransactionInfoV2` paths fill in the two fields.
* Added a type check over `solana_message::v1::TransactionConfig` so that a field added upstream fails the build rather than being silently dropped.
* Repinned the `buf.build/streamingfast/firehose-solana` dependency to the commit carrying the new fields.

## v4.3.0-beta.2-fh3.0

* Bumped to [Agave 4.3.0-beta.2](https://github.com/anza-xyz/agave/releases/tag/v4.3.0-beta.2) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`). This moves the plugin from the `4.2` release line to `4.3`. `v4.3.0-beta.2` is the most recent upstream tag with published, unyanked crates and it is live on devnet and testnet (`v4.3.0-beta.1` crates were yanked after a `cargo audit` failure on RUSTSEC-2026-0258).
* Aligned the Docker image's Solana validator to `v4.3.0-beta.2-fh3.0` (was `v4.2.1-fh3.0`).
* Bumped `rust-toolchain.toml` to `1.97.1` to match Agave 4.3 (was `1.96.1`).
* No plugin code change was required. Agave 4.3 is an Alpenglow release and reworks the Geyser plugin interface, but backwards-compatibly: `update_account`, `notify_transaction`, `notify_entry` and `notify_block_metadata` are deprecated in favour of `update_account_from_snapshot`, `update_account_for_bank`, `notify_transaction_for_bank`, `notify_entry_for_bank` and `notify_block_metadata_for_bank`, which carry a `BankId`. Every new callback has a default implementation delegating to the old one, so the plugin's existing implementations keep receiving all events.
* `update_slot_status` is now only called directly for statuses with no bank (`FirstShredReceived`, `Completed`, `Dead`); bank-scoped statuses (`Confirmed`, `Processed`, `Rooted`, `CreatedBank`) go to the new `update_bank_status`, whose default delegates to `update_slot_status`. The plugin does not override it, so slot handling is unchanged. The `SlotStatus` enum itself is unchanged and the plugin's match remains exhaustive.
* New Alpenglow callbacks left unimplemented (defaults are no-ops): `notify_block_footer` (gated on `block_footer_notifications_enabled`, which stays `false`), `notify_entry_update_parent` and `notify_deshred_update_parent`.
* The `transaction-status` changes in this range are confined to the human-readable token extension parsers (`confidential_transfer`, `confidential_mint_burn`, `permissioned_burn`), which the plugin does not use — it consumes the raw `TransactionStatusMeta`, `InnerInstructions` and `Rewards` types.
* Standalone `solana-*` crates realigned to what Agave 4.3 resolves: `solana-hash` 4.4.0 → 4.6.0, `solana-pubkey` 4.2.1 → 4.3.0, `solana-signature` 3.4.1 → 3.5.2, `solana-clock` 3.1.1 → 3.2.0, `solana-message` 4.2.3 → 4.5.0, `solana-transaction` 4.1.4 → 4.2.0. `solana-commitment-config` stays at 3.1.1.
* Validated against the `solana-battlefield` test suite (run locally against an Agave 4.3.0-beta.2 `solana-test-validator` built from the fork), on top of the workspace unit tests.

## v4.2.1-fh3.0

* Bumped to [Agave 4.2.1](https://github.com/anza-xyz/agave/releases/tag/v4.2.1)


## v4.2.0-fh3.0

* Bumped to [Agave 4.2.0](https://github.com/anza-xyz/agave/releases/tag/v4.2.0) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`).
* Aligned the Docker image's Solana validator to [`v4.2.0-fh3.0`](https://github.com/streamingfast/solana/pkgs/container/solana) (was `v4.2.0-rc.1-fh3.0`).
* No plugin code change was required: the upstream range between `4.2.0-rc.1` and `4.2.0` is 10 commits touching `account-decoder`/`transaction-status` (SPL Token-2022 instruction parsing), `poh`, `gossip`, `runtime`, `rpc` and `snapshots`. The Geyser plugin interface is untouched — no trait signature changes, no field changes on `ReplicaAccountInfo*`, `ReplicaTransactionInfo*`, `ReplicaBlockInfo*` or `TransactionStatusMeta`. The `transaction-status` changes are confined to the human-readable instruction parsers (`parse_token`, new `permissioned_burn` extension), which the plugin does not use — it consumes the raw `TransactionStatusMeta`, `InnerInstructions` and `Rewards` types.
* Transitive dependency moves pulled in by Agave 4.2.0: `spl-token-2022-interface` 2.1.0 → 3.1.1, `spl-token-metadata-interface` 0.8.0 → 1.0.1, `spl-token-confidential-transfer-proof-extraction` 0.5.1 → 0.6.1, `solana-curve25519` 3.1.2 → 4.0.1, and `solana-zk-sdk` replaced by `solana-zk-sdk-pod`.
* The standalone `solana-*` crates (`solana-hash` 4.4.0, `solana-pubkey` 4.2.0, `solana-signature` 3.4.1, `solana-clock` 3.1.1, `solana-commitment-config` 3.1.1, `solana-message` 4.2.3, `solana-transaction` 4.1.4) are unchanged: Agave 4.2.0 resolves the same versions the plugin already pins.
* Validated against the `solana-battlefield` test suite (run locally against an Agave 4.2.0 `solana-test-validator`), on top of the workspace unit tests.

## v4.2.0-rc.1-fh3.0

* Bumped to [Agave 4.2.0-rc.1](https://github.com/anza-xyz/agave/releases/tag/v4.2.0-rc.1) (`agave-geyser-plugin-interface`, `solana-rpc-client`, `solana-rpc-client-api`, `solana-transaction-status`, `solana-transaction-context`).
* Aligned the Docker image's Solana validator to [`v4.2.0-rc.1-fh3.0`](https://github.com/streamingfast/solana/pkgs/container/solana) (was `v4.2.0-rc.0-fh3.0`).
* No plugin code change was required: the upstream range between `4.2.0-rc.0` and `4.2.0-rc.1` is 5 commits touching only `core` (vote listener, slot supporters, replay stage) and `ledger` (blockstore processor). The Geyser plugin interface is untouched — no trait signature changes, no field changes on `ReplicaAccountInfo*`, `ReplicaTransactionInfo*`, `ReplicaBlockInfo*` or `TransactionStatusMeta`.
* The standalone `solana-*` crates (`solana-hash` 4.4.0, `solana-pubkey` 4.2.0, `solana-signature` 3.4.1, `solana-clock` 3.1.1, `solana-commitment-config` 3.1.1, `solana-message` 4.2.3, `solana-transaction` 4.1.4) are unchanged: Agave 4.2.0-rc.1 resolves the same versions the plugin already pins.
* Validated against the `solana-battlefield` test suite (run locally), on top of the workspace unit tests.
* CI: build and push Docker images on pushes to `release/**` (not only on tags).
* CI: extract release notes for the exact tag section in CHANGELOG (avoids substring matches like `v4.2.0-rc.0` → `v4.2.0-rc.0-fh3.0-1`).
* CI: clarify GitHub release Docker blurb — image is for solana-devnet only; production should use a native build for host-optimal instructions.
* CHANGELOG: backfilled missing sections for `v4.2.0-rc.0-fh3.0-1`, `v4.2.0-rc.0-fh3.0`, `v4.2.0-beta.1-3`, and `v4.2.0-beta.1-1`.

## v4.2.0-rc.0-fh3.0-1

* Fixed silent validator death on solana-devnet (`trap invalid opcode` / SIGILL in `libfirehose_geyser_plugin.so` on the `solBankNotif` thread). Docker/CI built the plugin with `RUSTFLAGS=-C target-cpu=native`, so the `.so` could contain instructions from the builder CPU (e.g. AVX-512) that production hosts do not implement. Release builds now use portable `RUSTFLAGS=-C target-feature=+aes,+sse2` (the minimum gxhash requires) instead of `native`.

## v4.2.0-rc.0-fh3.0

* Added post-startup diagnostic breadcrumbs for silent exits on solana-devnet. Surfaces stage, duration, and real error context around account-cache apply, first-send `process_upto`, and block FIFO writes so the next unexpected stop leaves a clear trail instead of a silent EOF.

## v4.2.0-rc.0

* Bumped to [Agave 4.2.0-rc.0](https://github.com/anza-xyz/agave/releases/tag/v4.2.0-rc.0).
* Aligned the Docker image's Solana validator to [`v4.2.0-rc.0-fh3.0`](https://github.com/streamingfast/solana/pkgs/container/solana) (was `v4.2.0-beta.1-novote`). Note the tag suffix changed from `-novote` to `-fh3.0`: our Solana fork now uses the Firehose protocol suffix, matching the convention of the other StreamingFast chain forks. The novote behaviour itself is unchanged.
* No plugin code change was required: the Geyser plugin interface is identical between Agave `4.2.0-beta.1` and `4.2.0-rc.0` (no trait signature changes, no field changes on `ReplicaAccountInfo*`, `ReplicaTransactionInfo*`, `ReplicaBlockInfo*` or `TransactionStatusMeta`, no notification-semantics changes). The upstream range is 9 commits, all `accounts-db`, `runtime`, `status_cache` and XDP performance backports.
* The Rust toolchain stays at 1.96.1, matching the Agave 4.2 validator (a Geyser plugin must be built with the same toolchain as the validator it loads into).
* Pinned `solana-hash` (4.4.0), `solana-message` (4.2.3) and `solana-transaction` (4.1.4) to the exact versions the Agave 4.2.0-rc.0 validator itself compiles. They previously floated one minor/patch ahead. Since the plugin is a `cdylib` loaded into the validator process, these crates supply types that cross the plugin boundary, and two independently resolved copies of a struct is the one place where semver compatibility is not a layout guarantee.
* Removed the `solana-program` dependency. It was pinned at `=4.0.0` with a stale `not upgraded to 4.1.x yet` note (no 4.1.x was ever published; 4.0.0 is the latest), and was used for a single import, `clock::UnixTimestamp`. That now comes from `solana-clock`, which the Geyser plugin interface already pulls in.
* Refreshed the declared minimum versions of `solana-hash`, `solana-pubkey`, `solana-signature`, `solana-message` and `solana-transaction` so they state what actually resolves instead of trailing it.

## v4.2.0-beta.1-3

* Documentation-only: explained fewer `deleted: true` account events versus 4.1 (upstream Agave [#13079](https://github.com/anza-xyz/agave/pull/13079)); see `v4.2.0-beta.1`. No plugin code change.

## v4.2.0-beta.1-2

* Stamped the `cap_net_admin,cap_net_raw+ep` file capabilities onto `/app/agave-validator` in the Docker image. Starting with agave-validator v4.2.0 (alpenglow client), the validator requires `CAP_NET_ADMIN` and `CAP_NET_RAW` to manage its UDP sockets, otherwise it aborts at startup. The image runs non-root, so `cap_add` alone only fills the bounding set; file capabilities grant them effective at exec. Requires the deployer (sf-operator) to add `NET_ADMIN` and `NET_RAW` to `cap_add`.
* Added `libcap2-bin` to the final image stage to provide `setcap`.

## v4.2.0-beta.1-1

* First release through the GitHub Actions Release workflow: on a `v*` tag, builds and pushes the Docker image to ghcr.io and publishes a GitHub release with CHANGELOG notes and a `docker pull` link (no `.so` asset attached).
* Fixed the CHANGELOG section header for the 4.2.0-beta.1 line (was incorrectly labeled `v4.2.0-rc.1`).

## v4.2.0-beta.1

* Bumped to [Agave 4.2.0-beta.1](https://github.com/anza-xyz/agave/releases/tag/v4.2.0-beta.1).
* Aligned the Rust toolchain to 1.96.1 to match the Agave 4.2 validator (a Geyser plugin must be built with the same toolchain as the validator it loads into).
* Aligned the Docker image's Solana validator to [`v4.2.0-beta.1-novote`](https://github.com/streamingfast/solana/pkgs/container/solana) (was `v4.1.0-novote`), matching the Agave 4.2 plugin.
* Behavior change (upstream, no plugin code change): account exhibits emit fewer `deleted: true` entries than 4.1. Agave [#13079](https://github.com/anza-xyz/agave/pull/13079) ("perf: skip writing untouched accounts") makes `collect_accounts_to_store` skip write-locked accounts a transaction left unmodified (`touched_flags`), so they no longer trigger a Geyser `notify_account_update`. Previously every writable account of a transaction was notified even when unchanged, producing spurious `deleted: true` events for already-dead (0-lamport) accounts. The plugin's notification path is unchanged; it simply receives fewer updates. Expected/benign diff versus 4.1 golden exhibits — same class as the 4.1.0 bump diff.

## v3.1.8-1

* Added missing `cost_units` field to transactionStatusMeta
* Added type checks for other missing fields (will break at compile-time if agave libraries add more)

## v3.1.8

* Bumped to [Agave 3.1.8](https://github.com/anza-xyz/agave/releases/tag/v3.0.8).

## v3.0.11

* Bumped to [Agave 3.0.11](https://github.com/anza-xyz/agave/releases/tag/v3.0.11).

## v3.0.9

* Bumped to [Agave 3.0.9](https://github.com/anza-xyz/agave/releases/tag/v3.0.9) (plugin dependencies were kept to [Agave 3.0.8](https://github.com/anza-xyz/agave/releases/tag/v3.0.8) as no version `3.0.9` has been published).

## v3.0.7

* Bumped to [Agave 3.0.7](https://github.com/anza-xyz/agave/releases/tag/v3.0.7).

## v3.0.6-1

* Fixed parsing of Firehose geyser plugin config when no `"dev"` section is present.

## v3.0.6

* Bumped to [Agave 3.0.6](https://github.com/anza-xyz/agave/releases/tag/v3.0.6).

## v3.0.5

* Bumped to [Agave 3.0.5](https://github.com/anza-xyz/agave/releases/tag/v3.0.5).

* First release through `sfreleaser`.
