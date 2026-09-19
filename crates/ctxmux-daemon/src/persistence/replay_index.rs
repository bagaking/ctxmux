//! Retained lookup derived from confirmed replay coordinates.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
};

use super::{
    replay_append::{RawSlice, RunAppend},
    replay_coordinates::{Extent, Position},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FileRange {
    pub(super) ordinal: i64,
    pub(super) start: u64,
    pub(super) physical: u64,
    pub(super) bytes: u64,
}

struct FilePosition {
    ordinal: i64,
    start: u64,
    physical: u64,
}

struct RunReplay {
    floor: u64,
    head: u64,
    // A position ends at the next position or at the confirmed head.
    extents: VecDeque<FilePosition>,
}

impl RunReplay {
    fn empty(at: u64) -> Self {
        Self {
            floor: at,
            head: at,
            extents: VecDeque::new(),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum InvalidReplayRange {
    MissingRun,
    DuplicateOwner,
    OutOfRange,
    Discontinuous,
}

#[derive(Default)]
pub(super) struct ReplayIndex {
    runs: HashMap<u64, RunReplay>,
    retained: u64,
}

impl ReplayIndex {
    /// The committed owner row supplies the first readable byte even if the
    /// entire history was retired. Coordinates cannot establish a new floor.
    pub(super) fn admit(&mut self, slot: u64, floor: u64) -> Result<(), InvalidReplayRange> {
        let std::collections::hash_map::Entry::Vacant(entry) = self.runs.entry(slot) else {
            return Err(InvalidReplayRange::DuplicateOwner);
        };
        entry.insert(RunReplay::empty(floor));
        Ok(())
    }

    /// Install one already committed source retirement before accepting a
    /// producer-proven missing prefix. Ordinary decoding never advances it.
    pub(super) fn skip_retired_prefix(
        &mut self,
        slot: u64,
        floor: u64,
    ) -> Result<(), InvalidReplayRange> {
        let replay = self.run_mut(slot)?;
        if floor <= replay.head {
            return Err(InvalidReplayRange::OutOfRange);
        }
        let retired = replay.head - replay.floor;
        *replay = RunReplay::empty(floor);
        self.retained -= retired;
        Ok(())
    }

    pub(super) fn append(
        &mut self,
        ordinal: i64,
        position: Position,
    ) -> Result<(), InvalidReplayRange> {
        let Position {
            logical: Extent { slot, start, bytes },
            physical,
        } = position;
        let Some(end) = start.checked_add(bytes) else {
            return Err(InvalidReplayRange::OutOfRange);
        };
        if bytes == 0 || physical.checked_add(bytes).is_none() {
            return Err(InvalidReplayRange::OutOfRange);
        }
        let replay = self.run_mut(slot)?;
        if start != replay.head {
            return Err(InvalidReplayRange::Discontinuous);
        }
        replay.head = end;
        replay.extents.push_back(FilePosition {
            ordinal,
            start,
            physical,
        });
        self.retained += bytes;
        Ok(())
    }

    /// Reconstruct the retained part without deriving a floor from Raw.
    pub(super) fn restore(
        &mut self,
        ordinal: i64,
        mut position: Position,
    ) -> Result<(), InvalidReplayRange> {
        let (_, floor) = self
            .head_and_floor(position.logical.slot)
            .ok_or(InvalidReplayRange::MissingRun)?;
        let extent = &mut position.logical;
        let end = extent
            .start
            .checked_add(extent.bytes)
            .ok_or(InvalidReplayRange::OutOfRange)?;
        if end <= floor {
            return Ok(());
        }
        if extent.start < floor {
            position.physical = position
                .physical
                .checked_add(floor - extent.start)
                .ok_or(InvalidReplayRange::OutOfRange)?;
            extent.start = floor;
            extent.bytes = end - floor;
        }
        self.append(ordinal, position)
    }

    /// Layout maintenance may relocate a whole retained extent. Its original
    /// ordinal and logical bounds stay fixed.
    pub(super) fn relocate(
        &mut self,
        ordinal: i64,
        position: Position,
    ) -> Result<(), InvalidReplayRange> {
        let Position {
            logical: Extent { slot, start, bytes },
            physical,
        } = position;
        let replay = self.run_mut(slot)?;
        let index = replay
            .extents
            .partition_point(|extent| extent.start < start);
        let next = replay
            .extents
            .get(index + 1)
            .map_or(replay.head, |extent| extent.start);
        let extent = replay
            .extents
            .get_mut(index)
            .ok_or(InvalidReplayRange::OutOfRange)?;
        if extent.ordinal != ordinal
            || extent.start != start
            || start.checked_add(bytes) != Some(next)
            || physical.checked_add(bytes).is_none()
        {
            return Err(InvalidReplayRange::Discontinuous);
        }
        extent.physical = physical;
        Ok(())
    }

    pub(super) fn head_and_floor(&self, slot: u64) -> Option<(u64, u64)> {
        self.runs
            .get(&slot)
            .map(|replay| (replay.head, replay.floor))
    }

    /// Trim a confirmed prefix while keeping the head when no bytes remain.
    pub(super) fn retire_prefix(
        &mut self,
        slot: u64,
        floor: u64,
    ) -> Result<(), InvalidReplayRange> {
        let replay = self.run_mut(slot)?;
        if floor < replay.floor || floor > replay.head {
            return Err(InvalidReplayRange::OutOfRange);
        }
        if floor == replay.head {
            replay.extents.clear();
        } else {
            while replay
                .extents
                .get(1)
                .is_some_and(|next| next.start <= floor)
            {
                replay.extents.pop_front();
            }
            if let Some(first) = replay.extents.front_mut() {
                first.physical += floor - first.start;
                first.start = floor;
            }
        }
        let retired = floor - replay.floor;
        replay.floor = floor;
        self.retained -= retired;
        Ok(())
    }

    /// Return only positions overlapping the requested original byte range.
    pub(super) fn read_ranges(
        &self,
        slot: u64,
        start: u64,
        end: u64,
    ) -> Result<impl Iterator<Item = FileRange> + '_, InvalidReplayRange> {
        let replay = self.runs.get(&slot).ok_or(InvalidReplayRange::MissingRun)?;
        if start < replay.floor || end > replay.head || start > end {
            return Err(InvalidReplayRange::OutOfRange);
        }
        let first = replay
            .extents
            .partition_point(|extent| extent.start <= start)
            .saturating_sub(1);
        Ok(replay
            .extents
            .iter()
            .enumerate()
            .skip(first)
            .take_while(move |(_, extent)| extent.start < end && start < end)
            .map(move |(index, extent)| {
                let begin = extent.start.max(start);
                let through = replay
                    .extents
                    .get(index + 1)
                    .map_or(replay.head, |next| next.start)
                    .min(end);
                FileRange {
                    ordinal: extent.ordinal,
                    start: begin,
                    physical: extent.physical + (begin - extent.start),
                    bytes: through - begin,
                }
            }))
    }

    /// Plan aggregate retention over confirmed and offered extents in publication
    /// order. Callers publish the chosen floors only with their admitting transaction.
    pub(super) fn select_aggregate_retirement(
        &self,
        limit: u64,
        extent_limit: usize,
        appends: &[RunAppend<'_>],
    ) -> AggregateRetirement {
        let mut retained = self.retained;
        for append in appends {
            if let Some(run) = self.runs.get(&append.slot) {
                retained -= run.head - run.floor;
            }
            retained += append.head - append.floor;
        }
        let mut retirement = AggregateRetirement {
            floors: HashMap::new(),
            remaining_excess: retained.saturating_sub(limit),
        };
        if retirement.remaining_excess == 0 || extent_limit == 0 {
            return retirement;
        }

        let mut offered: HashMap<_, _> = appends
            .iter()
            .enumerate()
            .map(|(order, append)| (append.slot, (order, append)))
            .collect();
        let mut windows = Vec::new();
        for (&slot, run) in &self.runs {
            windows.push(ProjectedReplay::new(slot, Some(run), offered.remove(&slot)));
        }
        for (slot, append) in offered {
            windows.push(ProjectedReplay::new(slot, None, Some(append)));
        }

        let mut oldest = Vec::new();
        let mut largest = Vec::new();
        let mut nonempty = 0_u64;
        for (window, replay) in windows.iter().enumerate() {
            let first = replay.first();
            if let Some(extent) = replay.extent(first) {
                nonempty += 1;
                if replay.extent(first + 1).is_some() {
                    oldest.push(Reverse((extent.order, window, first)));
                } else {
                    largest.push((extent.end - extent.start, Reverse(extent.order), window));
                }
            }
        }

        let mut budget = extent_limit;
        let mut oldest = BinaryHeap::from(oldest);
        while budget > 0 && retirement.remaining_excess > 0 {
            let Some(Reverse((_, window, cursor))) = oldest.pop() else {
                break;
            };
            let replay = &windows[window];
            let extent = replay.extent(cursor).expect("selected a retained extent");
            let next = replay
                .extent(cursor + 1)
                .expect("selected an extent with a successor");
            retirement.shed(replay.slot, extent.start, extent.end - extent.start);
            budget -= 1;
            if replay.extent(cursor + 2).is_some() {
                oldest.push(Reverse((next.order, window, cursor + 1)));
            } else {
                largest.push((next.end - next.start, Reverse(next.order), window));
            }
        }

        // Once each nonempty Run holds a single extent, successively reduce
        // the largest windows toward the fair share. A zero share permits a
        // retained Run to have no visible bytes without losing its byte head.
        let mut largest = BinaryHeap::from(largest);
        while budget > 0 && retirement.remaining_excess > 0 {
            let (bytes, _, window) = largest.pop().expect("excess implies a nonempty window");
            let share = limit / nonempty;
            let replay = &windows[window];
            let shed = retirement.shed(replay.slot, replay.head - bytes, bytes - share);
            budget -= 1;
            if shed == bytes {
                nonempty -= 1;
            }
        }
        retirement
    }

    pub(super) fn select_retirement(
        &self,
        mut needed: u64,
        target: Option<u64>,
        extent_limit: usize,
        preserve_tail: bool,
    ) -> HashMap<u64, u64> {
        // One candidate per participating Run. Only actual pressure walks
        // these fronts; targeted maintenance seeks one Run directly.
        let mut oldest = BinaryHeap::new();
        let mut push_first = |slot, replay: &RunReplay| {
            if let Some(front) = replay.extents.front() {
                oldest.push(Reverse((front.ordinal, front.physical, slot, 0)));
            }
        };
        if let Some(slot) = target {
            if let Some(replay) = self.runs.get(&slot) {
                push_first(slot, replay);
            }
        } else {
            for (&slot, replay) in &self.runs {
                push_first(slot, replay);
            }
        }
        let mut floors = HashMap::new();
        for _ in 0..extent_limit {
            if needed == 0 {
                break;
            }
            let Some(Reverse((_, _, slot, index))) = oldest.pop() else {
                break;
            };
            let replay = &self.runs[&slot];
            let extent = &replay.extents[index];
            let next = replay.extents.get(index + 1);
            let end = next.map_or(replay.head - u64::from(preserve_tail), |extent| {
                extent.start
            });
            let take = needed.min(end - extent.start);
            if take != 0 {
                floors.insert(slot, extent.start + take);
                needed -= take;
            }
            if let Some(next) = next {
                oldest.push(Reverse((next.ordinal, next.physical, slot, index + 1)));
            }
        }
        floors
    }

    pub(super) fn largest_window(&self) -> u64 {
        self.runs
            .values()
            .map(|replay| replay.head - replay.floor)
            .max()
            .unwrap_or(0)
    }

    pub(super) fn retained_bytes(&self) -> u64 {
        self.retained
    }

    pub(super) fn remove(&mut self, slot: u64) {
        if let Some(replay) = self.runs.remove(&slot) {
            self.retained -= replay.head - replay.floor;
        }
    }

    fn run_mut(&mut self, slot: u64) -> Result<&mut RunReplay, InvalidReplayRange> {
        self.runs
            .get_mut(&slot)
            .ok_or(InvalidReplayRange::MissingRun)
    }
}

pub(super) struct AggregateRetirement {
    pub(super) floors: HashMap<u64, u64>,
    pub(super) remaining_excess: u64,
}

impl AggregateRetirement {
    fn shed(&mut self, slot: u64, start: u64, eligible: u64) -> u64 {
        let shed = self.remaining_excess.min(eligible);
        self.floors.insert(slot, start + shed);
        self.remaining_excess -= shed;
        shed
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum ExtentOrder {
    Confirmed(i64, u64),
    Offered(usize, usize),
}

struct RetainedExtent {
    order: ExtentOrder,
    start: u64,
    end: u64,
}

struct ProjectedReplay<'a> {
    slot: u64,
    floor: u64,
    head: u64,
    confirmed: Option<&'a RunReplay>,
    offered: &'a [RawSlice<'a>],
    offer_order: usize,
}

impl<'a> ProjectedReplay<'a> {
    fn new(
        slot: u64,
        confirmed: Option<&'a RunReplay>,
        offered: Option<(usize, &'a RunAppend<'a>)>,
    ) -> Self {
        if let Some((offer_order, offered)) = offered {
            Self {
                slot,
                floor: offered.floor,
                head: offered.head,
                confirmed,
                offered: &offered.slices,
                offer_order,
            }
        } else {
            let run = confirmed.expect("projection includes an existing or an offered Run");
            Self {
                slot,
                floor: run.floor,
                head: run.head,
                confirmed,
                offered: &[],
                offer_order: 0,
            }
        }
    }

    fn first(&self) -> usize {
        let skip_offered = || {
            self.offered
                .partition_point(|slice| slice.start + slice.data.len() as u64 <= self.floor)
        };
        if let Some(run) = self.confirmed {
            if self.floor < run.head {
                return run
                    .extents
                    .partition_point(|extent| extent.start <= self.floor)
                    .saturating_sub(1);
            }
            return run.extents.len() + skip_offered();
        }
        skip_offered()
    }

    fn extent(&self, index: usize) -> Option<RetainedExtent> {
        if let Some(run) = self.confirmed
            && let Some(extent) = run.extents.get(index)
        {
            return Some(RetainedExtent {
                order: ExtentOrder::Confirmed(extent.ordinal, extent.physical),
                start: extent.start.max(self.floor),
                end: run
                    .extents
                    .get(index + 1)
                    .map_or(run.head, |next| next.start),
            });
        }
        let index = index - self.confirmed.map_or(0, |run| run.extents.len());
        let slice = self.offered.get(index)?;
        Some(RetainedExtent {
            order: ExtentOrder::Offered(self.offer_order, index),
            start: slice.start.max(self.floor),
            end: slice.start + slice.data.len() as u64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(slot: u64, start: u64, bytes: u64, physical: u64) -> Position {
        Position {
            logical: Extent { slot, start, bytes },
            physical,
        }
    }

    #[test]
    fn aggregate_prefers_the_oldest_extent_with_a_successor() {
        let mut index = ReplayIndex::default();
        for slot in 1..=3 {
            index.admit(slot, 0).unwrap();
        }
        index.append(1, pos(1, 0, 10, 0)).unwrap();
        index.append(2, pos(2, 0, 4, 10)).unwrap();
        index.append(3, pos(3, 0, 8, 14)).unwrap();
        index.append(4, pos(2, 4, 6, 22)).unwrap();
        let retirement = index.select_aggregate_retirement(26, 10, &[]);
        assert_eq!(retirement.floors, HashMap::from([(2, 2)]));
        assert_eq!(retirement.remaining_excess, 0);
    }

    #[test]
    fn aggregate_singleton_uses_size_and_original_age_even_after_relocation() {
        let mut index = ReplayIndex::default();
        for slot in 1..=3 {
            index.admit(slot, 0).unwrap();
        }
        index.append(1, pos(1, 0, 9, 9)).unwrap();
        index.append(1, pos(2, 0, 9, 0)).unwrap();
        index.append(2, pos(3, 0, 8, 18)).unwrap();
        index.relocate(2, pos(3, 0, 8, 0)).unwrap();
        let first = index.select_aggregate_retirement(25, 10, &[]);
        assert_eq!(first.floors, HashMap::from([(2, 1)]));
        let equal = index.select_aggregate_retirement(18, 10, &[]);
        assert_eq!(equal.floors, HashMap::from([(1, 3), (2, 3), (3, 2)]));
        assert_eq!(equal.remaining_excess, 0);
    }

    #[test]
    fn aggregate_zero_share_retires_a_whole_window_and_keeps_its_head() {
        let mut index = ReplayIndex::default();
        index.admit(9, 0).unwrap();
        index.append(1, pos(9, 0, 1, 0)).unwrap();
        let mut incoming = RunAppend::new(super::super::RunId::new(), 1, 0, 0, false);
        incoming.head = 1;
        incoming.slices.push(RawSlice {
            start: 0,
            data: b"N",
        });
        let retirement = index.select_aggregate_retirement(1, 2, &[incoming]);
        assert_eq!(retirement.floors, HashMap::from([(9, 1)]));
        assert_eq!(retirement.remaining_excess, 0);
        index.retire_prefix(9, 1).unwrap();
        assert_eq!(index.head_and_floor(9), Some((1, 1)));
    }

    #[test]
    fn projected_floor_excludes_bytes_before_a_proven_gap() {
        let mut index = ReplayIndex::default();
        index.admit(1, 0).unwrap();
        index.admit(2, 0).unwrap();
        index.append(1, pos(1, 0, 100, 0)).unwrap();
        index.append(1, pos(2, 0, 4, 100)).unwrap();
        let mut offered = RunAppend::new(super::super::RunId::new(), 1, 100, 0, false);
        offered.source_gap = Some(200);
        offered.floor = 201;
        offered.head = 203;
        offered.slices.push(RawSlice {
            start: 200,
            data: b"gap",
        });
        let retirement = index.select_aggregate_retirement(4, 4, &[offered]);
        assert_eq!(retirement.floors, HashMap::from([(2, 2)]));
        assert_eq!(retirement.remaining_excess, 0);
    }

    #[test]
    fn aggregate_reports_exact_remaining_debt_for_bounded_turn() {
        let mut index = ReplayIndex::default();
        index.admit(1, 0).unwrap();
        index.admit(2, 0).unwrap();
        index.append(1, pos(1, 0, 2, 0)).unwrap();
        index.append(2, pos(1, 2, 2, 2)).unwrap();
        index.append(2, pos(2, 0, 12, 4)).unwrap();
        let first = index.select_aggregate_retirement(9, 1, &[]);
        assert_eq!(first.floors, HashMap::from([(1, 2)]));
        assert_eq!(first.remaining_excess, 5);
        index.retire_prefix(1, 2).unwrap();
        let second = index.select_aggregate_retirement(9, 1, &[]);
        assert_eq!(second.floors, HashMap::from([(2, 5)]));
        assert_eq!(second.remaining_excess, 0);
    }

    #[test]
    fn projected_largest_may_retire_offered_bytes_only_in_their_own_commit() {
        let mut index = ReplayIndex::default();
        index.admit(1, 0).unwrap();
        index.append(1, pos(1, 0, 3, 0)).unwrap();
        let mut incoming = RunAppend::new(super::super::RunId::new(), 2, 0, 0, false);
        incoming.head = 9;
        incoming.slices.push(RawSlice {
            start: 0,
            data: b"123456789",
        });
        let below = index.select_aggregate_retirement(12, 2, std::slice::from_ref(&incoming));
        assert!(below.floors.is_empty());
        assert_eq!(below.remaining_excess, 0);
        let funded = index.select_aggregate_retirement(8, 2, &[incoming]);
        assert_eq!(funded.floors, HashMap::from([(2, 4)]));
        assert_eq!(funded.remaining_excess, 0);
        assert_eq!(index.retained_bytes(), 3);
    }

    #[test]
    fn read_clips_both_extents_without_reading_the_neighbor() {
        let mut index = ReplayIndex::default();
        index.admit(1, 0).unwrap();
        index.admit(2, 0).unwrap();
        index.append(1, pos(1, 0, 3, 0)).unwrap();
        index.append(1, pos(2, 0, 4, 3)).unwrap();
        index.append(2, pos(1, 3, 3, 100)).unwrap();
        assert_eq!(
            index.read_ranges(1, 2, 5).unwrap().collect::<Vec<_>>(),
            [
                FileRange {
                    ordinal: 1,
                    start: 2,
                    physical: 2,
                    bytes: 1
                },
                FileRange {
                    ordinal: 2,
                    start: 3,
                    physical: 100,
                    bytes: 2
                },
            ]
        );
        index.remove(1);
        assert!(matches!(
            index.read_ranges(1, 0, 0),
            Err(InvalidReplayRange::MissingRun)
        ));
        assert_eq!(
            index.read_ranges(2, 1, 3).unwrap().next().unwrap().physical,
            4
        );
    }

    #[test]
    fn a_retired_window_preserves_its_logical_head() {
        let mut index = ReplayIndex::default();
        index.admit(3, 10).unwrap();
        index.append(1, pos(3, 10, 20, 120)).unwrap();
        index.retire_prefix(3, 22).unwrap();
        assert_eq!(
            index
                .read_ranges(3, 22, 30)
                .unwrap()
                .next()
                .unwrap()
                .physical,
            132
        );
        assert!(index.read_ranges(3, 21, 24).is_err());
        index.retire_prefix(3, 30).unwrap();
        assert_eq!(index.head_and_floor(3), Some((30, 30)));
        assert!(index.read_ranges(3, 30, 30).unwrap().next().is_none());
        assert_eq!(
            index.append(2, pos(3, 29, 2, 1)),
            Err(InvalidReplayRange::Discontinuous)
        );
        index.append(2, pos(3, 30, 2, 1)).unwrap();
        assert_eq!(index.head_and_floor(3), Some((32, 30)));
    }

    #[test]
    fn relocating_an_older_group_keeps_the_later_suffix_and_neighbor() {
        let mut index = ReplayIndex::default();
        index.admit(1, 2).unwrap();
        index.admit(2, 0).unwrap();
        index.restore(1, pos(1, 0, 4, 0)).unwrap();
        index.restore(1, pos(2, 0, 2, 4)).unwrap();
        index.append(2, pos(1, 4, 5, 0)).unwrap();
        assert!(index.relocate(2, pos(1, 2, 2, 500)).is_err());
        assert!(index.relocate(1, pos(1, 2, 1, 500)).is_err());
        index.relocate(1, pos(1, 2, 2, 500)).unwrap();
        assert_eq!(index.head_and_floor(1), Some((9, 2)));
        let slices = index.read_ranges(1, 2, 9).unwrap().collect::<Vec<_>>();
        assert_eq!(
            slices
                .iter()
                .map(|entry| (entry.ordinal, entry.physical))
                .collect::<Vec<_>>(),
            [(1, 500), (2, 0)]
        );
        assert_eq!(
            index.read_ranges(2, 0, 2).unwrap().next().unwrap().physical,
            4
        );
    }

    #[test]
    fn only_an_explicit_floor_can_skip_a_missing_prefix() {
        let mut index = ReplayIndex::default();
        index.admit(4, 0).unwrap();
        index.admit(5, 0).unwrap();
        index.append(1, pos(4, 0, 3, 0)).unwrap();
        index.append(1, pos(5, 0, 4, 3)).unwrap();
        assert_eq!(
            index.append(2, pos(4, 9, 1, 7)),
            Err(InvalidReplayRange::Discontinuous)
        );
        assert_eq!(index.head_and_floor(4), Some((3, 0)));
        index.skip_retired_prefix(4, 9).unwrap();
        index.append(2, pos(4, 9, 1, 7)).unwrap();
        assert_eq!(index.head_and_floor(4), Some((10, 9)));
        assert_eq!(index.head_and_floor(5), Some((4, 0)));
        assert_eq!(index.admit(5, 14), Err(InvalidReplayRange::DuplicateOwner));
        assert_eq!(
            index.append(2, pos(6, 0, 1, 8)),
            Err(InvalidReplayRange::MissingRun)
        );
    }
}
