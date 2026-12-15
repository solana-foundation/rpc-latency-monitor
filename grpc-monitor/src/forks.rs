//! A processed account update, transaction or slot status on a fork that never
//! confirms is delivered only by providers that replayed that fork. Counting every other
//! provider as missing its deadline would measure fork exposure, not reliability. A
//! processed miss waits for its slot's fate: in a confirmed slot it is a missed
//! deadline (`missed`); in a dead or never-confirmed slot it is recorded as `forked`.
//! A missed dead status is the inverse: it is `missed` only on a dead slot whose
//! full block the provider's node had (it sent created bank, completed or
//! processed for it); otherwise, including on a confirmed slot, it is `forked`.
//! A slot can hold more than one block, so a missed account update or transaction is
//! judged by the banks its on-time deliveries came from, each on its own connection:
//! `missed` if one was confirmed there, `forked` if all lost to another bank of the slot.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};

use tokio::time::Instant;
use yellowstone_grpc_proto::geyser::SlotStatus;

use crate::model::{Block, EventKey, LagRecord, Outcome, StorageRecord};

/// Slots remembered below the RPC's finalized reference (about an hour at 400 ms).
/// A pending miss resolves long before its slot falls out of this range.
const RETAINED_SLOTS: u64 = 10_000;

/// Slot statuses reported by any provider on the slot streams.
#[derive(Default)]
pub struct SlotFates {
    inner: Mutex<Fates>,
}

#[derive(Default)]
struct Fates {
    confirmed: BTreeSet<u64>,
    dead: BTreeSet<u64>,
    /// (slot, provider) pairs whose node had the slot's full block.
    full_blocks: BTreeSet<(u64, usize)>,
    /// (slot, connection) to the bank that connection reported confirmed or finalized for the
    /// slot; `None` when the server named no bank.
    confirmed_banks: BTreeMap<(u64, u64), Option<u64>>,
    /// Connections still subscribed: a block delivered on one can still get its status.
    open_connections: BTreeSet<u64>,
    finalized: Option<u64>,
}

impl Fates {
    fn slot_fate(&self, slot: u64) -> Fate {
        if self.confirmed.contains(&slot) {
            Fate::Confirmed
        } else if self.dead.contains(&slot) {
            Fate::Forked
        } else {
            Fate::Unknown
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    Confirmed,
    Forked,
    Unknown,
}

impl SlotFates {
    pub fn record_delivery(&self, slot: u64, provider: usize, status: i32) {
        self.record(slot, status);
        if matches!(
            SlotStatus::try_from(status),
            Ok(SlotStatus::SlotCreatedBank | SlotStatus::SlotCompleted | SlotStatus::SlotProcessed)
        ) {
            let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            fates.full_blocks.insert((slot, provider));
        }
    }

    pub fn record(&self, slot: u64, status: i32) {
        let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match SlotStatus::try_from(status) {
            Ok(SlotStatus::SlotConfirmed) => {
                fates.confirmed.insert(slot);
            }
            Ok(SlotStatus::SlotFinalized) => {
                fates.confirmed.insert(slot);
            }
            Ok(SlotStatus::SlotDead) => {
                fates.dead.insert(slot);
            }
            _ => {}
        }
    }

    /// Only the independent RPC reference can advance the pruning watermark.
    pub fn prune(&self, finalized: u64) {
        let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if fates.finalized.is_none_or(|old| finalized > old) {
            fates.finalized = Some(finalized);
            let floor = finalized.saturating_sub(RETAINED_SLOTS);
            fates.confirmed = fates.confirmed.split_off(&floor);
            fates.dead = fates.dead.split_off(&floor);
            fates.full_blocks = fates.full_blocks.split_off(&(floor, 0));
            fates.confirmed_banks = fates.confirmed_banks.split_off(&(floor, 0));
        }
    }

    /// A slot status received on a processed account or transaction connection. A bank id is
    /// local to the node's process, so it is compared only with that connection's updates.
    pub fn record_bank(&self, slot: u64, connection: u64, bank_id: Option<u64>, status: i32) {
        if matches!(
            SlotStatus::try_from(status),
            Ok(SlotStatus::SlotConfirmed | SlotStatus::SlotFinalized)
        ) {
            let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            fates.confirmed_banks.insert((slot, connection), bank_id);
            // `prune` follows only the RPC reference, which can stop while streams go on.
            // Each open connection adds about one entry a slot, so keep `RETAINED_SLOTS` of
            // them per connection, oldest slots first out. A count, not a slot a provider
            // reports, so one far-future slot cannot evict the others.
            let limit = RETAINED_SLOTS as usize * fates.open_connections.len().max(1);
            while fates.confirmed_banks.len() > limit {
                fates.confirmed_banks.pop_first();
            }
        }
    }

    pub fn open_connection(&self, connection: u64) {
        let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        fates.open_connections.insert(connection);
    }

    pub fn close_connection(&self, connection: u64) {
        let mut fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        fates.open_connections.remove(&connection);
    }

    /// The fate of a missed event from the blocks its on-time deliveries came from, each
    /// judged on its own connection. A slot can hold more than one block: an event whose
    /// every block lost to another bank of the slot is forked, even though the slot confirmed.
    /// Without blocks, or once a block's connection closed before its status came, the
    /// slot's fate decides.
    pub fn fate_of_blocks(&self, slot: u64, blocks: &[Block]) -> Fate {
        let fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if blocks.is_empty() {
            return fates.slot_fate(slot);
        }
        let mut undecided = false;
        let mut unknown_bank = false;
        for block in blocks {
            match fates.confirmed_banks.get(&(slot, block.connection)) {
                Some(Some(bank_id)) if *bank_id == block.bank_id => return Fate::Confirmed,
                Some(Some(_)) => {}
                Some(None) => unknown_bank = true,
                None if fates.open_connections.contains(&block.connection) => undecided = true,
                None => unknown_bank = true,
            }
        }
        if undecided {
            // A dead slot that no connection confirmed will never confirm these blocks.
            match fates.slot_fate(slot) {
                Fate::Forked => Fate::Forked,
                _ => Fate::Unknown,
            }
        } else if unknown_bank {
            fates.slot_fate(slot)
        } else {
            Fate::Forked
        }
    }

    /// A later finalization cannot decide an earlier slot: independent slot
    /// workers can process it before that slot's queued confirmation. Undecided
    /// slots remain pending until confirmation, an explicit dead status, or the
    /// filter's bounded timeout. The finalized watermark only bounds retention.
    pub fn fate(&self, slot: u64) -> Fate {
        let fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        fates.slot_fate(slot)
    }

    fn had_full_block(&self, slot: u64, provider: usize) -> bool {
        let fates = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        fates.full_blocks.contains(&(slot, provider))
    }
}

struct Pending {
    since: Instant,
    rows: Vec<LagRecord>,
}

/// Holds misses of one processed stream, slots included, until their slot's fate is known.
pub struct ForkFilter {
    pending: BTreeMap<u64, Pending>,
    rows: usize,
    timeout: Duration,
    capacity: usize,
}

impl ForkFilter {
    pub fn new(timeout: Duration, capacity: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            rows: 0,
            timeout,
            capacity,
        }
    }

    /// Pass rows through, holding misses whose slot is undecided, and release held
    /// misses that are now decided. A slot undecided after `timeout` (for example
    /// while every slot stream is down) counts as forked, not a missed deadline; so do the
    /// oldest held misses beyond `capacity`.
    pub fn filter(
        &mut self,
        rows: Vec<StorageRecord>,
        now: Instant,
        fates: &SlotFates,
    ) -> Vec<StorageRecord> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            match row {
                StorageRecord::Lag(lag) if lag.outcome == Outcome::Missed => {
                    let slot = lag.key.slot();
                    match fates.fate_of_blocks(slot, &lag.blocks) {
                        Fate::Unknown => {
                            self.pending
                                .entry(slot)
                                .or_insert_with(|| Pending {
                                    since: now,
                                    rows: Vec::new(),
                                })
                                .rows
                                .push(lag);
                            self.rows += 1;
                        }
                        Fate::Confirmed => out.push(settle(lag, Fate::Confirmed, fates)),
                        Fate::Forked => out.push(settle(lag, Fate::Forked, fates)),
                    }
                }
                row => out.push(row),
            }
        }
        let timeout = self.timeout;
        self.pending.retain(|slot, pending| {
            let expired = now.duration_since(pending.since) >= timeout;
            let held = pending.rows.len();
            for lag in std::mem::take(&mut pending.rows) {
                match fates.fate_of_blocks(*slot, &lag.blocks) {
                    Fate::Unknown if !expired => pending.rows.push(lag),
                    Fate::Unknown => out.push(forked(lag)),
                    fate => out.push(settle(lag, fate, fates)),
                }
            }
            self.rows -= held - pending.rows.len();
            !pending.rows.is_empty()
        });
        while self.rows > self.capacity {
            let Some((_, pending)) = self.pending.pop_first() else {
                break;
            };
            self.rows -= pending.rows.len();
            out.extend(pending.rows.into_iter().map(forked));
        }
        out
    }

    /// Release every held miss as forked: its slot's fate is no longer awaited.
    pub fn drain(&mut self) -> Vec<StorageRecord> {
        self.rows = 0;
        std::mem::take(&mut self.pending)
            .into_values()
            .flat_map(|pending| pending.rows)
            .map(forked)
            .collect()
    }
}

/// Outcome of a miss on a slot whose fate is decided.
fn settle(lag: LagRecord, fate: Fate, fates: &SlotFates) -> StorageRecord {
    let dead_status = matches!(
        lag.key,
        EventKey::Slot { status, .. } if status == SlotStatus::SlotDead as i32
    );
    match (fate, dead_status) {
        (Fate::Confirmed, false) => StorageRecord::Lag(lag),
        (Fate::Forked, true) if fates.had_full_block(lag.key.slot(), lag.provider) => {
            StorageRecord::Lag(lag)
        }
        (Fate::Forked, true)
        | (Fate::Confirmed, true)
        | (Fate::Forked, false)
        | (Fate::Unknown, _) => forked(lag),
    }
}

fn forked(lag: LagRecord) -> StorageRecord {
    StorageRecord::Lag(LagRecord {
        outcome: Outcome::Forked,
        ..lag
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Commitment, DataType, StreamKind};
    use std::time::SystemTime;

    fn lag(slot: u64, provider: usize, outcome: Outcome) -> StorageRecord {
        StorageRecord::Lag(LagRecord {
            message_bytes: None,
            stream: StreamKind {
                data_type: DataType::Transaction,
                commitment: Commitment::Processed,
            },
            key: EventKey::Transaction {
                slot,
                signature: vec![slot as u8],
            },
            first_utc: SystemTime::UNIX_EPOCH,
            provider,
            outcome,
            lag_ns: (outcome == Outcome::OnTime).then_some(0),
            blocks: Vec::new(),
        })
    }

    fn status_miss(slot: u64, status: i32) -> StorageRecord {
        StorageRecord::Lag(LagRecord {
            message_bytes: None,
            stream: StreamKind {
                data_type: DataType::Slot,
                commitment: Commitment::Processed,
            },
            key: EventKey::Slot { slot, status },
            first_utc: SystemTime::UNIX_EPOCH,
            provider: 1,
            outcome: Outcome::Missed,
            lag_ns: None,
            blocks: Vec::new(),
        })
    }

    fn outcomes(rows: &[StorageRecord]) -> Vec<(u64, usize, Outcome)> {
        rows.iter()
            .map(|row| match row {
                StorageRecord::Lag(lag) => (lag.key.slot(), lag.provider, lag.outcome),
                _ => panic!("unexpected row"),
            })
            .collect()
    }

    const CONFIRMED: i32 = SlotStatus::SlotConfirmed as i32;
    const FINALIZED: i32 = SlotStatus::SlotFinalized as i32;
    const DEAD: i32 = SlotStatus::SlotDead as i32;

    /// Provider 1 missed a transaction of `slot` that others delivered from `blocks`.
    fn miss_from(slot: u64, blocks: &[(u64, u64)]) -> StorageRecord {
        let StorageRecord::Lag(mut lag) = lag(slot, 1, Outcome::Missed) else {
            unreachable!()
        };
        lag.blocks = blocks
            .iter()
            .map(|&(connection, bank_id)| Block {
                connection,
                bank_id,
            })
            .collect();
        StorageRecord::Lag(lag)
    }

    /// Slot 10 is confirmed: provider 0's connection 7 delivered from bank 3; connection 8,
    /// another provider's, reported bank 3 or bank 4 as the winner.
    #[test]
    fn a_miss_in_a_confirmed_slot_is_forked_when_its_block_lost_on_its_own_connection() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.record(10, CONFIRMED);
        fates.record_bank(10, 8, Some(3), CONFIRMED);
        // Connection 8's bank 3 is another node's numbering: it says nothing of connection 7's.
        assert!(filter
            .filter(vec![miss_from(10, &[(7, 3)])], t, &fates)
            .is_empty());
        fates.record_bank(10, 7, Some(4), CONFIRMED);
        let rows = filter.filter(vec![], t + Duration::from_secs(1), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Forked)]);
    }

    #[test]
    fn a_miss_whose_block_won_on_its_connection_is_missed() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.record_bank(10, 7, Some(3), FINALIZED);
        let rows = filter.filter(vec![miss_from(10, &[(7, 3)])], t, &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
    }

    #[test]
    fn a_miss_is_missed_when_any_of_its_blocks_won() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.open_connection(9);
        fates.record_bank(10, 7, Some(4), CONFIRMED);
        fates.record_bank(10, 9, Some(5), CONFIRMED);
        let rows = filter.filter(vec![miss_from(10, &[(7, 3), (9, 5)])], t, &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
    }

    #[test]
    fn a_miss_waits_for_its_open_connections_and_falls_back_to_the_slot_once_they_close() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.record(10, CONFIRMED);
        assert!(filter
            .filter(vec![miss_from(10, &[(7, 3)])], t, &fates)
            .is_empty());
        // The connection ended before its status: the slot's fate decides, as without blocks.
        fates.close_connection(7);
        let rows = filter.filter(vec![], t + Duration::from_secs(1), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
    }

    #[test]
    fn a_miss_waiting_on_its_connection_is_forked_at_once_when_the_slot_dies() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        assert!(filter
            .filter(vec![miss_from(10, &[(7, 3)])], t, &fates)
            .is_empty());
        fates.record(10, DEAD);
        let rows = filter.filter(vec![], t + Duration::from_secs(1), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Forked)]);
    }

    #[test]
    fn a_confirmation_that_names_no_bank_leaves_the_slot_to_decide() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.record_bank(10, 7, None, CONFIRMED);
        assert!(filter
            .filter(vec![miss_from(10, &[(7, 3)])], t, &fates)
            .is_empty());
        fates.record(10, DEAD);
        let rows = filter.filter(vec![], t, &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Forked)]);
    }

    #[test]
    fn a_held_miss_without_its_block_status_is_forked_after_the_timeout() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        fates.open_connection(7);
        fates.record(10, CONFIRMED);
        let held = vec![miss_from(10, &[(7, 3)]), lag(10, 2, Outcome::Missed)];
        // The row without blocks follows the slot at once; the other waits for connection 7.
        let rows = filter.filter(held, t, &fates);
        assert_eq!(outcomes(&rows), [(10, 2, Outcome::Missed)]);
        let rows = filter.filter(vec![], t + Duration::from_secs(30), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Forked)]);
    }

    #[test]
    fn bank_statuses_stay_bounded_while_the_reference_is_down() {
        let fates = SlotFates::default();
        fates.open_connection(7);
        let block = |slot| {
            (
                slot,
                [Block {
                    connection: 7,
                    bank_id: slot,
                }],
            )
        };
        // No `prune`: the reference RPC gives no finalized slot during the outage.
        for slot in 0..RETAINED_SLOTS + 5 {
            fates.record_bank(slot, 7, Some(slot), CONFIRMED);
        }
        let len = fates.inner.lock().unwrap().confirmed_banks.len();
        assert_eq!(len, RETAINED_SLOTS as usize);
        let (oldest, blocks) = block(4);
        assert_eq!(fates.fate_of_blocks(oldest, &blocks), Fate::Unknown);
        let (kept, blocks) = block(5);
        assert_eq!(fates.fate_of_blocks(kept, &blocks), Fate::Confirmed);
        // The trusted pruning point did not move.
        assert_eq!(fates.inner.lock().unwrap().finalized, None);
    }

    #[test]
    fn bank_statuses_below_the_retained_range_are_forgotten() {
        let fates = SlotFates::default();
        let block = [Block {
            connection: 7,
            bank_id: 3,
        }];
        fates.record_bank(1, 7, Some(3), CONFIRMED);
        assert_eq!(fates.fate_of_blocks(1, &block), Fate::Confirmed);
        fates.prune(RETAINED_SLOTS + 10);
        assert_eq!(fates.fate_of_blocks(1, &block), Fate::Unknown);
    }

    #[test]
    fn misses_wait_for_confirmation_and_on_time_rows_pass() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        let rows = filter.filter(
            vec![lag(10, 0, Outcome::OnTime), lag(10, 1, Outcome::Missed)],
            t,
            &fates,
        );
        assert_eq!(outcomes(&rows), [(10, 0, Outcome::OnTime)]);
        assert!(filter
            .filter(vec![], t + Duration::from_secs(1), &fates)
            .is_empty());
        fates.record(10, CONFIRMED);
        let rows = filter.filter(vec![], t + Duration::from_secs(2), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
        // Already decided: released immediately.
        let rows = filter.filter(vec![lag(10, 1, Outcome::Missed)], t, &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
    }

    #[test]
    fn finalization_does_not_overtake_a_queued_confirmation() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        let held = vec![
            lag(10, 1, Outcome::Missed),
            lag(11, 1, Outcome::Missed),
            lag(12, 1, Outcome::Missed),
            lag(13, 1, Outcome::Missed),
        ];
        assert!(filter.filter(held, t, &fates).is_empty());
        fates.record(11, DEAD);
        fates.record(12, FINALIZED);
        // Another worker's finalization must not resolve slot 10 prematurely.
        let rows = filter.filter(vec![], t, &fates);
        assert_eq!(
            outcomes(&rows),
            [(11, 1, Outcome::Forked), (12, 1, Outcome::Missed),]
        );
        fates.record(10, CONFIRMED);
        let rows = filter.filter(vec![], t + Duration::from_secs(1), &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
        let rows = filter.filter(vec![], t + Duration::from_secs(30), &fates);
        assert_eq!(outcomes(&rows), [(13, 1, Outcome::Forked)]);
    }

    #[test]
    fn draining_releases_held_misses_as_forked() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        let held = vec![lag(10, 1, Outcome::Missed), lag(11, 2, Outcome::Missed)];
        assert!(filter.filter(held, t, &fates).is_empty());
        assert_eq!(
            outcomes(&filter.drain()),
            [(10, 1, Outcome::Forked), (11, 2, Outcome::Forked)]
        );
        fates.record(10, CONFIRMED);
        assert!(filter.filter(vec![], t, &fates).is_empty());
    }

    #[test]
    fn oldest_misses_beyond_capacity_are_forked() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 2);
        let t = Instant::now();
        let rows = filter.filter(
            vec![
                lag(10, 1, Outcome::Missed),
                lag(11, 1, Outcome::Missed),
                lag(11, 2, Outcome::Missed),
            ],
            t,
            &fates,
        );
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Forked)]);
    }

    #[test]
    fn fates_below_the_retained_range_are_forgotten() {
        let fates = SlotFates::default();
        fates.record(5, CONFIRMED);
        fates.record(RETAINED_SLOTS + 10, FINALIZED);
        assert_eq!(
            fates.fate(5),
            Fate::Confirmed,
            "provider finalization cannot prune"
        );
        fates.prune(RETAINED_SLOTS + 10);
        assert_eq!(fates.fate(5), Fate::Unknown);
        assert_eq!(fates.fate(RETAINED_SLOTS + 10), Fate::Confirmed);
        assert_eq!(fates.fate(RETAINED_SLOTS + 11), Fate::Unknown);
    }

    #[test]
    fn a_missed_dead_status_counts_only_on_a_dead_block_the_node_had() {
        let fates = SlotFates::default();
        let mut filter = ForkFilter::new(Duration::from_secs(30), 100);
        let t = Instant::now();
        let processed = SlotStatus::SlotProcessed as i32;
        let completed = SlotStatus::SlotCompleted as i32;
        let first_shred = SlotStatus::SlotFirstShredReceived as i32;
        let held = vec![
            status_miss(10, DEAD),
            status_miss(10, processed),
            status_miss(11, DEAD),
            status_miss(12, DEAD),
            status_miss(13, DEAD),
        ];
        assert!(filter.filter(held, t, &fates).is_empty());
        // Provider 1's node had the full blocks of 10, 11 and 12, but only the first shred of 13.
        fates.record_delivery(10, 1, processed);
        fates.record_delivery(11, 1, completed);
        fates.record_delivery(12, 1, completed);
        fates.record_delivery(13, 1, first_shred);
        fates.record_delivery(10, 0, DEAD);
        fates.record_delivery(11, 0, DEAD);
        fates.record(11, CONFIRMED);
        fates.record_delivery(13, 0, DEAD);
        let rows = filter.filter(vec![], t, &fates);
        assert_eq!(
            outcomes(&rows),
            [
                (10, 1, Outcome::Missed),
                (10, 1, Outcome::Forked),
                (11, 1, Outcome::Forked),
                (13, 1, Outcome::Forked),
            ]
        );
        let rows = filter.filter(vec![], t + Duration::from_secs(30), &fates);
        assert_eq!(outcomes(&rows), [(12, 1, Outcome::Forked)]);
        let rows = filter.filter(vec![status_miss(10, DEAD)], t, &fates);
        assert_eq!(outcomes(&rows), [(10, 1, Outcome::Missed)]);
    }
}
