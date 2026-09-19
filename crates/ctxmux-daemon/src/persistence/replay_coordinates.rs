//! Coordinates for one independently decodable Raw append group.

use std::collections::HashMap;

use zstd::zstd_safe::{CParameter, find_frame_compressed_size, get_frame_content_size};

// One ordinary append collects at most this many original PTY bytes.
// The same group bound also funds compaction and limits coordinate decoding.
pub(super) const MAX_TRANSACTION_PAYLOAD_BYTES: usize = 1024 * 1024;

const SQLITE_MAX: u64 = u64::MAX >> 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Extent {
    pub(super) slot: u64,
    pub(super) start: u64,
    pub(super) bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Position {
    pub(super) logical: Extent,
    pub(super) physical: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum InvalidCoordinates {
    Integer,
    Frame,
    Range,
    InvalidSlot,
    UnknownSlot(u64),
    Discontinuous(u64),
}

/// One physical start, the first logical start as a base, and ordered extents.
/// Each extent encodes its slot relative to the previous slot and its length.
/// The first extent for a slot also encodes its start relative to the base.
/// Subsequent extents for that slot continue at its preceding end.
pub(super) fn encode(
    physical_start: u64,
    extents: impl IntoIterator<Item = Extent>,
) -> Result<Vec<u8>, InvalidCoordinates> {
    let mut extents = extents.into_iter().peekable();
    let base = extents.peek().ok_or(InvalidCoordinates::Range)?.start;
    let mut encoded = Vec::new();
    put_integer(&mut encoded, base);
    let mut physical = physical_start;
    let mut previous_slot = 0;
    let mut heads = HashMap::new();
    for Extent { slot, start, bytes } in extents {
        if !(1..=SQLITE_MAX).contains(&slot) {
            return Err(InvalidCoordinates::InvalidSlot);
        }
        let logical_end = extent_end(start, bytes)?;
        physical = extent_end(physical, bytes)?;
        let previous_head = heads.insert(slot, logical_end);
        if previous_head.is_some_and(|head| start != head) {
            return Err(InvalidCoordinates::Discontinuous(slot));
        }
        put_integer(&mut encoded, signed_offset(previous_slot, slot));
        if previous_head.is_none() {
            put_integer(&mut encoded, signed_offset(base, start));
        }
        put_integer(&mut encoded, bytes);
        previous_slot = slot;
    }
    encode_frame(physical_start, &encoded)
}

fn encode_frame(start: u64, data: &[u8]) -> Result<Vec<u8>, InvalidCoordinates> {
    let frame_error = |_| InvalidCoordinates::Frame;
    let mut compressor = zstd::bulk::Compressor::new(1).map_err(frame_error)?;
    compressor
        .set_parameter(CParameter::ChecksumFlag(true))
        .map_err(frame_error)?;
    let frame = compressor.compress(data).map_err(frame_error)?;
    let mut encoded = Vec::with_capacity(8 + frame.len());
    put_integer(&mut encoded, start);
    encoded.extend_from_slice(&frame);
    Ok(encoded)
}

pub(super) fn split_start(mut encoded: &[u8]) -> Result<(u64, &[u8]), InvalidCoordinates> {
    let start = take_integer(&mut encoded)?;
    if start > SQLITE_MAX {
        return Err(InvalidCoordinates::Range);
    }
    Ok((start, encoded))
}

fn decode_frame(frame: &[u8], payload_bytes: u64) -> Result<Vec<u8>, InvalidCoordinates> {
    const LEB128_U64_BYTES: u64 = 10;
    const INTEGERS_PER_EXTENT: u64 = 3;
    // An extent carries at least one byte of Raw and at most three integers.
    // One additional integer is the first logical start for the group.
    if payload_bytes > MAX_TRANSACTION_PAYLOAD_BYTES as u64 {
        return Err(InvalidCoordinates::Range);
    }
    let maximum = LEB128_U64_BYTES * (1 + INTEGERS_PER_EXTENT * payload_bytes);
    if find_frame_compressed_size(frame) != Ok(frame.len()) {
        return Err(InvalidCoordinates::Frame);
    }
    let size = get_frame_content_size(frame)
        .map_err(|_| InvalidCoordinates::Frame)?
        .filter(|&size| size > 0 && size <= maximum)
        .ok_or(InvalidCoordinates::Frame)?;
    let capacity = usize::try_from(size).map_err(|_| InvalidCoordinates::Frame)?;
    let decoded = zstd::bulk::decompress(frame, capacity).map_err(|_| InvalidCoordinates::Frame)?;
    if decoded.len() != capacity {
        return Err(InvalidCoordinates::Frame);
    }
    Ok(decoded)
}

/// Decode against the exact SQL row end and the owner's existing slot bindings.
/// The caller validates the resulting windows, Raw file, and publication state.
pub(super) fn decode(
    encoded: &[u8],
    physical_end: u64,
    mut known_slot: impl FnMut(u64) -> bool,
) -> Result<Vec<Position>, InvalidCoordinates> {
    let (mut physical, rest) = split_start(encoded)?;
    let bytes = physical_end
        .checked_sub(physical)
        .ok_or(InvalidCoordinates::Range)?;
    let decoded = decode_frame(rest, bytes)?;
    let mut encoded = decoded.as_slice();
    let base = take_integer(&mut encoded)?;
    if base > SQLITE_MAX {
        return Err(InvalidCoordinates::Range);
    }
    let mut previous_slot = 0;
    let mut heads = HashMap::new();
    let mut positions = Vec::new();
    while !encoded.is_empty() {
        let delta = take_integer(&mut encoded)?;
        let slot =
            apply_offset(previous_slot, delta).map_err(|_| InvalidCoordinates::InvalidSlot)?;
        if slot == 0 {
            return Err(InvalidCoordinates::InvalidSlot);
        }
        let start = if let Some(&head) = heads.get(&slot) {
            head
        } else {
            if !known_slot(slot) {
                return Err(InvalidCoordinates::UnknownSlot(slot));
            }
            apply_offset(base, take_integer(&mut encoded)?)?
        };
        let bytes = take_integer(&mut encoded)?;
        heads.insert(slot, extent_end(start, bytes)?);
        let next = extent_end(physical, bytes)?;
        if next > physical_end {
            return Err(InvalidCoordinates::Range);
        }
        positions.push(Position {
            logical: Extent { slot, start, bytes },
            physical,
        });
        physical = next;
        previous_slot = slot;
    }
    if positions.is_empty() || physical != physical_end {
        return Err(InvalidCoordinates::Range);
    }
    Ok(positions)
}

fn extent_end(start: u64, bytes: u64) -> Result<u64, InvalidCoordinates> {
    start
        .checked_add(bytes)
        .filter(|&end| end <= SQLITE_MAX && bytes != 0)
        .ok_or(InvalidCoordinates::Range)
}

fn signed_offset(base: u64, start: u64) -> u64 {
    if start >= base {
        (start - base) * 2
    } else {
        (base - start) * 2 - 1
    }
}

fn apply_offset(base: u64, encoded: u64) -> Result<u64, InvalidCoordinates> {
    let magnitude = encoded >> 1;
    let start = if encoded & 1 == 0 {
        base.checked_add(magnitude)
    } else {
        base.checked_sub(magnitude + 1)
    };
    start
        .filter(|&start| start <= SQLITE_MAX)
        .ok_or(InvalidCoordinates::Range)
}

fn put_integer(output: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        output.push((value.to_le_bytes()[0] & 127) | 128);
        value >>= 7;
    }
    output.push(value.to_le_bytes()[0]);
}

fn take_integer(input: &mut &[u8]) -> Result<u64, InvalidCoordinates> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, tail) = input.split_first().ok_or(InvalidCoordinates::Integer)?;
        *input = tail;
        if shift == 63 && byte > 1 {
            break;
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            if shift > 0 && byte == 0 {
                break;
            }
            return Ok(value);
        }
    }
    Err(InvalidCoordinates::Integer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extent(slot: u64, start: u64, bytes: u64) -> Extent {
        Extent { slot, start, bytes }
    }

    #[test]
    fn distinct_slots_and_continuations_have_one_format() {
        let extents = [
            extent(100, 89, 3),
            extent(101, 91, 2),
            extent(100, 92, 4),
            extent(100, 96, 1),
        ];
        let encoded = encode(1_000, extents).unwrap();
        assert_eq!(
            decode_frame(split_start(&encoded).unwrap().1, 10).unwrap(),
            [89, 200, 1, 0, 3, 2, 4, 2, 1, 4, 0, 1]
        );
        let recovered = decode(&encoded, 1_010, |slot| matches!(slot, 100 | 101)).unwrap();
        let physical = [1_000, 1_003, 1_005, 1_009];
        let expected = extents
            .into_iter()
            .zip(physical)
            .map(|(logical, physical)| Position { logical, physical })
            .collect::<Vec<_>>();
        assert_eq!(recovered, expected);
    }

    #[test]
    fn groups_decode_independently_after_rebasing_a_partial_prefix() {
        let first = [extent(7, 523, 4), extent(9, 22, 2), extent(7, 527, 6)];
        let second = [extent(9, 24, 12), extent(7, 533, 2), extent(9, 36, 8)];
        let first = encode(30, first).unwrap();
        let second_bytes = encode(42, second).unwrap();
        let positions = decode(&second_bytes, 64, |slot| matches!(slot, 7 | 9)).unwrap();
        let recover = |position: &Position| (position.logical, position.physical);
        assert_eq!(
            positions.iter().map(recover).collect::<Vec<_>>(),
            [(second[0], 42), (second[1], 54), (second[2], 56)]
        );
        assert_eq!(decode(&first, 42, |_| true).unwrap()[1].physical, 34);

        let retained = extent(7, 530, 3);
        let moved = encode(70, [retained]).unwrap();
        assert_eq!(
            decode(&moved, 73, |slot| slot == 7).unwrap(),
            [Position {
                logical: retained,
                physical: 70
            }]
        );
    }

    #[test]
    fn malformed_coordinates_do_not_become_a_different_run_or_end() {
        let encoded = encode(500, [extent(64, 12, 8), extent(80, 0, 3)]).unwrap();
        assert_eq!(
            decode(&encoded, 511, |slot| slot == 64),
            Err(InvalidCoordinates::UnknownSlot(80))
        );
        assert_eq!(
            decode(&encoded, 510, |_| true),
            Err(InvalidCoordinates::Range)
        );
        assert_eq!(
            decode(&encoded, 512, |_| true),
            Err(InvalidCoordinates::Range)
        );

        // Base 0 and slot 5 without its first start.
        let missing = encode_frame(0, &[0, 10]).unwrap();
        assert_eq!(
            decode(&missing, 1, |_| true),
            Err(InvalidCoordinates::Integer)
        );
        assert_eq!(decode(&[], 1, |_| true), Err(InvalidCoordinates::Integer));
        assert_eq!(
            decode(&missing[..2], 1, |_| true),
            Err(InvalidCoordinates::Frame)
        );

        for delta in [0, 1] {
            // First slot 0, then first slot underflow.
            let bad_slot = encode_frame(0, &[0, delta, 0, 1]).unwrap();
            assert_eq!(
                decode(&bad_slot, 1, |_| true),
                Err(InvalidCoordinates::InvalidSlot)
            );
        }

        let overlong = encode_frame(0, &[128, 0]).unwrap(); // Noncanonical base 0.
        assert_eq!(
            decode(&overlong, 0, |_| true),
            Err(InvalidCoordinates::Integer)
        );
    }

    #[test]
    fn positive_sqlite_slots_and_offsets_cover_the_full_store_range() {
        let extents = [
            extent(SQLITE_MAX, SQLITE_MAX - 2, 1),
            extent(1, 0, 1),
            extent(SQLITE_MAX, SQLITE_MAX - 1, 1),
        ];
        let encoded = encode(SQLITE_MAX - 3, extents).unwrap();
        let positions = decode(&encoded, SQLITE_MAX, |_| true).unwrap();
        assert_eq!(
            positions
                .iter()
                .map(|position| position.logical)
                .collect::<Vec<_>>(),
            extents
        );
        assert_eq!(
            encode(0, [extent(0, 0, 1)]),
            Err(InvalidCoordinates::InvalidSlot)
        );
        assert_eq!(
            encode(0, [extent(SQLITE_MAX + 1, 0, 1)]),
            Err(InvalidCoordinates::InvalidSlot)
        );
        assert_eq!(
            encode(0, [extent(1, SQLITE_MAX, 1)]),
            Err(InvalidCoordinates::Range)
        );
        assert_eq!(
            encode(SQLITE_MAX, [extent(1, 0, 1)]),
            Err(InvalidCoordinates::Range)
        );
        assert_eq!(encode(0, [extent(1, 0, 0)]), Err(InvalidCoordinates::Range));
    }

    #[test]
    fn a_slot_cannot_gap_or_overlap_inside_one_group() {
        for next in [4, 6] {
            let extents = [extent(7, 0, 5), extent(10, 89, 1), extent(7, next, 1)];
            assert_eq!(
                encode(0, extents),
                Err(InvalidCoordinates::Discontinuous(7))
            );
        }
    }
}
