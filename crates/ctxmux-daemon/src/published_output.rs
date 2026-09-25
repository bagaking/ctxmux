//! Same-boot storage for Native output past the last confirmed replay commit.
//! The state lock authenticates the single persistence owner on reopen.

use std::{
    collections::{BTreeMap, VecDeque},
    ffi::CString,
    fs,
    io::{self, ErrorKind},
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ctxmux_protocol::{OutputChunk, RunId, RuntimeId};
use ctxmux_shared_memory::SharedMemory;

use crate::native_runtime::OUTPUT_READ_BUFFER_BYTES;

const HEADER: usize = 80;
const MAGIC: u64 = u64::from_ne_bytes(*b"CXTAIL01");
const HIGH_WATER: usize = 8;
const DIRECTORY_DEVICE: usize = 16;
const DIRECTORY_INODE: usize = 24;
const RUNTIME_ID: usize = 32;
const SLOT_COUNT: usize = 72;

const START: usize = 8;
const RUN_ID: usize = 16;
const EPOCH: usize = 52;
const SLOT_HEADER: usize = 88;
const SLOT_SIZE: usize = SLOT_HEADER + OUTPUT_READ_BUFFER_BYTES;
// A sealed length uses at most one read buffer. Its high bit distinguishes
// bytes captured before publication from an ordinary retained Run tail.
const PRIVATE_SLOT: u64 = 1 << 63;

// Reuse settled pages across short interactive gaps. This is a one-shot
// retirement deadline on the original actor; no periodic idle wake is needed.
const EMPTY_MAPPING_REUSE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct Slot {
    index: usize,
    start: u64,
    len: usize,
    private: bool,
}

impl Slot {
    fn offset(self) -> usize {
        HEADER + self.index * SLOT_SIZE
    }

    fn end(self) -> u64 {
        self.start + self.len as u64
    }
}

struct RunTail {
    epoch: String,
    slots: VecDeque<Slot>,
}

pub(crate) struct PublishedOutput {
    name: CString,
    memory: Option<SharedMemory>,
    device: u64,
    inode: u64,
    runtime: String,
    slot_budget: usize,
    slots: usize,
    idle_since: Option<Instant>,
    last_funding_error: Option<(ErrorKind, Option<i32>)>,
    high_water: usize,
    free: Vec<usize>,
    runs: BTreeMap<RunId, RunTail>,
}

impl PublishedOutput {
    pub(crate) fn open(directory: &Path, runtime: RuntimeId, byte_budget: u64) -> io::Result<Self> {
        let directory = fs::metadata(directory)?;
        let runtime = runtime.to_string();
        let device = directory.dev();
        let inode = directory.ino();
        let identity = (u128::from(device) << 64) | u128::from(inode);
        let uuid: uuid::Uuid = runtime.parse().map_err(io::Error::other)?;
        let name = CString::new(format!(
            "/cxp{}",
            URL_SAFE_NO_PAD.encode((uuid.as_u128() ^ identity).to_le_bytes())
        ))
        .map_err(io::Error::other)?;
        let slots = usize::try_from(byte_budget.div_ceil(OUTPUT_READ_BUFFER_BYTES as u64).max(1))
            .map_err(|_| ErrorKind::InvalidInput)?;

        let mut result = Self {
            memory: None,
            name,
            device,
            inode,
            runtime,
            slot_budget: slots,
            slots,
            idle_since: None,
            last_funding_error: None,
            high_water: 0,
            free: Vec::new(),
            runs: BTreeMap::new(),
        };
        if let Some(mut memory) = SharedMemory::open(&result.name)? {
            result.read_or_initialize(&mut memory)?;
            result.slots = usize::try_from(memory.load_cursor(SLOT_COUNT))
                .ok()
                .filter(|slots| *slots <= (memory.byte_len() - HEADER) / SLOT_SIZE)
                .ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, "invalid shared output slot count")
                })?;
            result.high_water = usize::try_from(memory.load_cursor(HIGH_WATER))
                .ok()
                .filter(|seen| *seen <= result.slots)
                .ok_or(ErrorKind::InvalidData)?;
            result.load_slots(&memory)?;
            result.memory = Some(memory);
            result.retire_empty();
        }
        Ok(result)
    }

    fn activate(&mut self) -> io::Result<()> {
        if self.memory.is_some() {
            return Ok(());
        }
        let size = self
            .slot_budget
            .checked_mul(SLOT_SIZE)
            .and_then(|value| value.checked_add(HEADER))
            .ok_or(ErrorKind::InvalidInput)?;
        let mut memory = SharedMemory::create(&self.name, size)?;
        if let Err(error) = self.read_or_initialize(&mut memory) {
            let _ = ctxmux_shared_memory::unlink(&self.name);
            return Err(error);
        }
        self.memory = Some(memory);
        self.slots = self.slot_budget;
        Ok(())
    }

    fn read_or_initialize(&self, memory: &mut SharedMemory) -> io::Result<()> {
        if memory.byte_len() < HEADER {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "short shared output header",
            ));
        }
        // The publisher may have died after sizing but before the
        // first header store, so the first page has to be funded on reopen too.
        memory.reserve(0, HEADER)?;
        if memory.load_cursor(0) == 0 {
            memory.store_cursor(DIRECTORY_DEVICE, self.device);
            memory.store_cursor(DIRECTORY_INODE, self.inode);
            memory.write_bytes(RUNTIME_ID, self.runtime.as_bytes());
            let slots = self
                .slot_budget
                .min((memory.byte_len() - HEADER) / SLOT_SIZE);
            memory.store_cursor(SLOT_COUNT, slots as u64);
            memory.store_cursor(0, MAGIC);
            return Ok(());
        }
        if memory.load_cursor(0) != MAGIC
            || memory.load_cursor(DIRECTORY_DEVICE) != self.device
            || memory.load_cursor(DIRECTORY_INODE) != self.inode
            || read_id(memory, RUNTIME_ID)? != self.runtime
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "shared output belongs to another state identity",
            ));
        }
        Ok(())
    }

    fn load_slots(&mut self, memory: &SharedMemory) -> io::Result<()> {
        for index in 0..self.high_water {
            let mut slot = Slot {
                index,
                start: 0,
                len: 0,
                private: false,
            };
            let location = slot.offset();
            let seal = memory.load_cursor(location);
            if seal == 0 {
                self.free.push(index);
                continue;
            }
            let size = seal & !PRIVATE_SLOT;
            slot.private = seal & PRIVATE_SLOT != 0;
            slot.len = usize::try_from(size)
                .ok()
                .filter(|size| (1..=OUTPUT_READ_BUFFER_BYTES).contains(size))
                .ok_or(ErrorKind::InvalidData)?;
            slot.start = memory.load_cursor(location + START);
            if slot.start.checked_add(size).is_none() {
                return Err(ErrorKind::InvalidData.into());
            }
            let run = read_id(memory, location + RUN_ID)?
                .parse()
                .map_err(io::Error::other)?;
            let epoch = read_id(memory, location + EPOCH)?;
            let tail = self.runs.entry(run).or_insert_with(|| RunTail {
                epoch: epoch.clone(),
                slots: VecDeque::new(),
            });
            if tail.epoch != epoch {
                return Err(ErrorKind::InvalidData.into());
            }
            tail.slots.push_back(slot);
        }
        for tail in self.runs.values_mut() {
            tail.slots
                .make_contiguous()
                .sort_unstable_by_key(|slot| slot.start);
            if !tail
                .slots
                .iter()
                .zip(tail.slots.iter().skip(1))
                .all(|(left, right)| left.end() == right.start && (left.private || !right.private))
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "shared output slots cross an unproved byte or publication range",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn reserve(&mut self, run: RunId, start: u64) -> io::Result<usize> {
        if let Some(slot) = self.runs.get(&run).and_then(|tail| tail.slots.back()) {
            assert_eq!(
                slot.end(),
                start,
                "PTY bytes keep their original contiguous cursor"
            );
            if slot.len < OUTPUT_READ_BUFFER_BYTES {
                return Ok(OUTPUT_READ_BUFFER_BYTES - slot.len);
            }
        }
        if self.free.is_empty() {
            if self.high_water == self.slots {
                return Ok(0);
            }
            self.activate()?;
            self.memory
                .as_ref()
                .expect("activation owns the mapping")
                .reserve(HEADER + self.high_water * SLOT_SIZE, SLOT_SIZE)?;
            self.last_funding_error = None;
        }
        Ok(OUTPUT_READ_BUFFER_BYTES)
    }

    pub(crate) fn funding_error_changed(&mut self, error: &io::Error) -> bool {
        let token = (error.kind(), error.raw_os_error());
        self.last_funding_error.replace(token) != Some(token)
    }

    pub(crate) fn publish(
        &mut self,
        run: RunId,
        epoch: &str,
        start: u64,
        bytes: &[u8],
        private: bool,
    ) {
        assert!(bytes.len() <= OUTPUT_READ_BUFFER_BYTES);
        if bytes.is_empty() {
            return;
        }
        self.idle_since = None;
        let memory = self
            .memory
            .as_mut()
            .expect("a funded read has an active journal");
        let tail = self.runs.entry(run).or_insert_with(|| RunTail {
            epoch: epoch.to_owned(),
            slots: VecDeque::new(),
        });
        assert_eq!(tail.epoch, epoch);
        if tail
            .slots
            .back()
            .is_none_or(|slot| slot.len == OUTPUT_READ_BUFFER_BYTES)
        {
            let index = self.free.pop().unwrap_or_else(|| {
                let next = self.high_water;
                self.high_water += 1;
                memory.store_cursor(HIGH_WATER, self.high_water as u64);
                next
            });
            let slot = Slot {
                index,
                start,
                len: 0,
                private,
            };
            memory.store_cursor(slot.offset() + START, start);
            memory.write_bytes(slot.offset() + RUN_ID, run.to_string().as_bytes());
            memory.write_bytes(slot.offset() + EPOCH, epoch.as_bytes());
            tail.slots.push_back(slot);
        }
        let slot = tail.slots.back_mut().expect("the publication owns a slot");
        assert_eq!(slot.end(), start);
        assert!(slot.len + bytes.len() <= OUTPUT_READ_BUFFER_BYTES);
        memory.write_bytes(slot.offset() + SLOT_HEADER + slot.len, bytes);
        slot.len += bytes.len();
        slot.private &= private;
        memory.store_cursor(
            slot.offset(),
            slot.len as u64 | if slot.private { PRIVATE_SLOT } else { 0 },
        );
    }

    pub(crate) fn mark_committed(&mut self, run: RunId) {
        let Some(slot) = self
            .runs
            .get_mut(&run)
            .and_then(|tail| tail.slots.back_mut())
        else {
            return;
        };
        // Confirmations retire only prefixes, so the final slot carries the
        // committed-owner witness until all pre-publication bytes settle.
        slot.private = false;
        self.memory
            .as_mut()
            .expect("a sealed slot owns the mapping")
            .store_cursor(slot.offset(), slot.len as u64);
    }

    pub(crate) fn confirm(&mut self, run: RunId, head: u64) {
        let Some(tail) = self.runs.get_mut(&run) else {
            return;
        };
        while tail.slots.front().is_some_and(|slot| slot.end() <= head) {
            let slot = tail
                .slots
                .pop_front()
                .expect("the complete slot was observed");
            self.memory
                .as_mut()
                .expect("a recorded slot has a mapping")
                .store_cursor(slot.offset(), 0);
            self.free.push(slot.index);
        }
        if tail.slots.is_empty() {
            self.runs.remove(&run);
        }
        if self.runs.is_empty() {
            self.idle_since = Some(Instant::now());
        }
    }

    pub(crate) fn retire_unpublished(&mut self) {
        if self.idle_since.is_none() {
            self.retire_empty();
        }
    }

    pub(crate) fn idle_retirement(&mut self, now: Instant) -> Option<Instant> {
        let at = self.idle_since? + EMPTY_MAPPING_REUSE;
        if at > now {
            return Some(at);
        }
        self.retire_empty();
        None
    }

    fn retire_empty(&mut self) {
        if self.memory.is_some() && self.runs.is_empty() {
            let result = ctxmux_shared_memory::unlink(&self.name);
            if result.is_ok() || result.is_err_and(|error| error.kind() == ErrorKind::NotFound) {
                self.memory = None;
                self.high_water = 0;
                self.free.clear();
            }
            self.idle_since = None;
        }
    }

    pub(crate) fn recovered_runs(&self) -> impl Iterator<Item = (RunId, &str, bool)> {
        self.runs.iter().map(|(id, tail)| {
            (
                *id,
                tail.epoch.as_str(),
                tail.slots.iter().all(|slot| slot.private),
            )
        })
    }

    pub(crate) fn chunks(&self, run: RunId, after: u64) -> io::Result<Vec<OutputChunk>> {
        let mut chunks = Vec::new();
        let mut cursor = after;
        if let Some(tail) = self.runs.get(&run) {
            for slot in tail.slots.iter().copied() {
                if slot.end() <= cursor {
                    continue;
                }
                if slot.start > cursor {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "shared output does not reach the confirmed replay",
                    ));
                }
                let skipped =
                    usize::try_from(cursor - slot.start).map_err(|_| ErrorKind::InvalidData)?;
                let mut data = vec![0; slot.len - skipped];
                self.memory
                    .as_ref()
                    .expect("a recorded slot has a mapping")
                    .read_bytes(slot.offset() + SLOT_HEADER + skipped, &mut data);
                chunks.push(OutputChunk {
                    start_byte: cursor,
                    end_byte: slot.end(),
                    data,
                });
                cursor = slot.end();
            }
        }
        Ok(chunks)
    }
}

impl Drop for PublishedOutput {
    fn drop(&mut self) {
        self.retire_empty();
    }
}

fn read_id(memory: &SharedMemory, start: usize) -> io::Result<String> {
    let mut bytes = [0; 36];
    memory.read_bytes(start, &mut bytes);
    String::from_utf8(bytes.to_vec()).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::{EMPTY_MAPPING_REUSE, PublishedOutput, SLOT_HEADER, SharedMemory, Slot};
    use crate::native_runtime::OUTPUT_READ_BUFFER_BYTES;
    use ctxmux_protocol::{RunId, RuntimeId};

    #[test]
    fn reopen_reads_only_the_sealed_suffix_and_releases_the_exact_namespace() {
        let directory = tempfile::tempdir().unwrap();
        let runtime = RuntimeId::new();
        let run = RunId::new();
        let epoch = uuid::Uuid::new_v4().to_string();
        let mut writer =
            PublishedOutput::open(directory.path(), runtime, OUTPUT_READ_BUFFER_BYTES as u64)
                .unwrap();
        let name = writer.name.clone();
        assert!(SharedMemory::open(&name).unwrap().is_none());
        assert_eq!(writer.reserve(run, 8).unwrap(), OUTPUT_READ_BUFFER_BYTES);
        writer.publish(run, &epoch, 8, b"published-tail", false);

        // An owner can die after copying bytes but before completing its
        // release cursor. Also leave an old, already-committed overlap in the
        // slot to model death between COMMIT and shared-credit settlement.
        let slot = Slot {
            start: 8,
            index: 0,
            len: 14,
            private: false,
        };
        writer
            .memory
            .as_mut()
            .unwrap()
            .write_bytes(slot.offset() + SLOT_HEADER + slot.len, b"unpublished");
        drop(writer);

        let mut reader =
            PublishedOutput::open(directory.path(), runtime, OUTPUT_READ_BUFFER_BYTES as u64)
                .unwrap();
        assert_eq!(
            reader.recovered_runs().collect::<Vec<_>>(),
            [(run, epoch.as_str(), false)]
        );
        let suffix = reader.chunks(run, 18).unwrap();
        assert_eq!(suffix.len(), 1);
        assert_eq!((suffix[0].start_byte, suffix[0].end_byte), (18, 22));
        assert_eq!(suffix[0].data, b"tail");
        reader.confirm(run, 22);
        assert!(reader.chunks(run, 22).unwrap().is_empty());
        assert!(SharedMemory::open(&name).unwrap().is_some());
        let retired_at = reader.idle_since.unwrap() + EMPTY_MAPPING_REUSE;
        assert!(reader.idle_retirement(retired_at).is_none());
        assert!(SharedMemory::open(&name).unwrap().is_none());
    }

    #[test]
    fn cold_store_keeps_ordinary_or_promoted_output_when_the_run_row_is_missing() {
        for private in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let state = directory.path().join("state");
            let (writer, _) = crate::Persistence::open(&state).unwrap();
            let runtime = writer.runtime_id();
            let binding = writer.recovered_run(0, 0).output_binding();
            let run = RunId::new();
            let through = {
                let mut output = crate::mutex_lock(binding.published());
                let mut start = 0;
                if private {
                    output.reserve(run, start).unwrap();
                    let prefix = [b'p'; OUTPUT_READ_BUFFER_BYTES];
                    output.publish(run, binding.epoch(), start, &prefix, true);
                    start += prefix.len() as u64;
                }
                output.reserve(run, start).unwrap();
                output.publish(run, binding.epoch(), start, b"original bytes", private);
                if private {
                    output.mark_committed(run);
                }
                start
            };
            drop(binding);
            drop(writer);
            let result = crate::Persistence::open(&state);
            let mut journal =
                PublishedOutput::open(&state, runtime, OUTPUT_READ_BUFFER_BYTES as u64).unwrap();
            let bytes = journal.chunks(run, through).unwrap();
            journal.confirm(run, u64::MAX);
            drop(journal);
            assert!(matches!(result, Err(crate::PersistenceError::Corrupt(_))));
            assert_eq!(bytes[0].data, b"original bytes");
        }
    }
}
