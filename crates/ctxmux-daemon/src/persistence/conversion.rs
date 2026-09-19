//! One-time conversion of a stopped schema-6 copy into the current store.

use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use ctxmux_protocol::RuntimeId;
use rusqlite::{Connection, params_from_iter, types::ToSqlOutput};
use uuid::Uuid;

use super::{
    DATABASE_FILE, LOCK_FILE, REPLAY_DIR, SCHEMA_VERSION, StateLockGuard, create_retirement_domain,
    create_schema, nonnegative_u64, prepare_replay_dir, prepare_state_dir,
    replay_coordinates::{self, Extent, MAX_TRANSACTION_PAYLOAD_BYTES},
    replay_groups::{self, Group},
    sync_directory, validate_creation_retirement_domain, validate_existing_schema,
    validate_packed_state, validate_quick_check, validate_replay_file_name, validate_state_dir,
    validate_state_file,
};

const SOURCE_SCHEMA: i64 = 6;
const RUN_FIELDS: &str = "id, creation_key, spec_json, lineage_json, state_kind, state_json,
    source_epoch, pid, durable_first_available_byte, replay_truncated, metadata_bytes,
    created_at_ms, updated_at_ms, terminal_at_ms";

#[derive(serde::Serialize)]
pub struct ConversionReceipt {
    source_schema: i64,
    destination_schema: i64,
    runtime_id: RuntimeId,
    runs: usize,
    retained_bytes: u64,
    terminal_checkpoints: usize,
}

/// Convert a stopped copy without writing to it. Publication only creates a new
/// directory. Even a concurrent destination creator keeps its original entry.
///
/// # Errors
///
/// Refuses an active, invalid or unsupported source, an existing destination,
/// and an incomplete copy. A parent-directory sync error after publication
/// reports the new directory as present with unconfirmed durability.
pub fn convert_state(source: &Path, destination: &Path) -> Result<ConversionReceipt> {
    validate_state_dir(source)?;
    let source = source.canonicalize()?;
    let name = destination
        .file_name()
        .context("destination needs a name")?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    let destination = parent.join(name);
    ensure!(
        !parent.starts_with(&source),
        "destination must be outside the source"
    );
    match destination.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(_) => anyhow::bail!("destination already exists: {}", destination.display()),
    }

    let lock_path = source.join(LOCK_FILE);
    validate_state_file(&lock_path)?;
    let _source_lock = StateLockGuard::acquire(File::open(&lock_path)?, &source, &lock_path)?;
    let workspace = tempfile::Builder::new()
        .prefix(".ctxmux-convert-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(&parent)
        .context("create private conversion workspace")?;
    let snapshot = workspace.path().join("original");
    let stage = workspace.path().join("converted");
    prepare_state_dir(&snapshot)?;
    prepare_state_dir(&stage)?;
    copy_database(&source, &snapshot)?;
    let receipt = convert_copy(&source, &snapshot, &stage)?;
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        &stage,
        rustix::fs::CWD,
        &destination,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .with_context(|| format!("publish new destination {}", destination.display()))?;
    sync_directory(&parent).with_context(|| {
        format!(
            "destination {} was published but parent sync is unconfirmed",
            destination.display()
        )
    })?;
    Ok(receipt)
}

fn copy_database(source: &Path, snapshot: &Path) -> Result<()> {
    // SQLite may initialize or update the WAL shared-memory file on an ordinary
    // open. Open only this private database/WAL copy and let SQLite rebuild it.
    let database = source.join(DATABASE_FILE);
    validate_state_file(&database)?;
    fs::copy(&database, snapshot.join(DATABASE_FILE)).context("copy source SQLite database")?;
    let wal_name = format!("{DATABASE_FILE}-wal");
    let wal = source.join(&wal_name);
    match wal.symlink_metadata() {
        Ok(_) => {
            validate_state_file(&wal)?;
            fs::copy(&wal, snapshot.join(wal_name)).context("copy source SQLite WAL")?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn convert_copy(source: &Path, snapshot: &Path, stage: &Path) -> Result<ConversionReceipt> {
    let old = Connection::open(snapshot.join(DATABASE_FILE))?;
    old.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")?;
    let version: i64 = old.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        version == SOURCE_SCHEMA,
        "unsupported source schema {version}; expected {SOURCE_SCHEMA}"
    );
    validate_quick_check(&old)?;
    let (runtime_id, epoch, replay_file): (String, String, String) = old.query_row(
        "SELECT runtime_id, current_epoch, replay_file FROM runtime_meta
         WHERE singleton=1 AND schema_version=?1",
        [SOURCE_SCHEMA],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    validate_replay_file_name(&replay_file)?;
    Uuid::parse_str(&epoch)?;
    let runtime_id: RuntimeId = runtime_id.parse()?;
    let source_replay = source.join(REPLAY_DIR);
    validate_state_dir(&source_replay)?;
    validate_source_replay_geometry(&old, &source_replay)?;

    let replay = stage.join(REPLAY_DIR);
    prepare_replay_dir(&replay)?;
    let database = stage.join(DATABASE_FILE);
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&database)?;
    let mut new = Connection::open(&database)?;
    create_schema(&new, &epoch, &replay_file)?;
    new.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
    let transaction = new.transaction()?;
    transaction.execute(
        "UPDATE runtime_meta SET runtime_id=?1 WHERE singleton=1",
        [runtime_id.to_string()],
    )?;
    let mut runs = copy_run_rows(&old, &transaction)?;
    if validate_creation_retirement_domain(&old)? {
        create_retirement_domain(&transaction)?;
        let mut input = old.prepare("SELECT operation_key FROM creation_retirements")?;
        let mut rows = input.query([])?;
        let mut insert = transaction.prepare("INSERT INTO creation_retirements VALUES(?1)")?;
        while let Some(row) = rows.next()? {
            insert.execute([ToSqlOutput::Borrowed(row.get_ref(0)?)])?;
        }
    }
    let retained_bytes = copy_replay(
        &old,
        &transaction,
        &source_replay,
        &replay,
        &replay_file,
        &mut runs,
    )?;
    transaction
        .commit()
        .context("commit converted SQLite state")?;
    validate_quick_check(&new)?;
    ensure!(
        validate_existing_schema(&new)? == runtime_id,
        "converted Runtime identity differs"
    );
    validate_packed_state(&new, &replay, &replay_file, None)
        .context("validate converted replay")?;
    new.close().map_err(|(_, error)| error)?;
    let terminal_checkpoints = copy_checkpoints(source, stage, &runs)?;
    File::open(&database)?.sync_all()?;
    sync_directory(&replay)?;
    sync_directory(stage)?;
    Ok(ConversionReceipt {
        source_schema: SOURCE_SCHEMA,
        destination_schema: SCHEMA_VERSION,
        runtime_id,
        runs: runs.len(),
        retained_bytes,
        terminal_checkpoints,
    })
}

struct ReplayWindow {
    slot: u64,
    next: u64,
    end: u64,
}

fn copy_run_rows(old: &Connection, new: &Connection) -> Result<HashMap<String, ReplayWindow>> {
    let mut read = old.prepare(&format!(
        "SELECT {RUN_FIELDS}, durable_output_bytes, replay_bytes FROM runs ORDER BY id"
    ))?;
    let fields = read.column_count() - 2;
    let mut rows = read.query([])?;
    let mut insert = new.prepare(&format!(
        "INSERT INTO runs ({RUN_FIELDS}) VALUES ({})",
        vec!["?"; fields].join(", ")
    ))?;
    let mut bind = new.prepare("INSERT INTO replay_owners(id,retained_run_id) VALUES(?1,?1)")?;
    let mut saved = HashMap::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get("id")?;
        let next = nonnegative_u64(row.get("durable_first_available_byte")?, "source floor")?;
        let end = nonnegative_u64(row.get("durable_output_bytes")?, "source head")?;
        let retained = nonnegative_u64(row.get("replay_bytes")?, "source retained bytes")?;
        ensure!(
            end.checked_sub(next) == Some(retained),
            "invalid retained window for Run {id}"
        );
        let values = (0..fields)
            .map(|index| row.get_ref(index).map(ToSqlOutput::Borrowed))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        insert.execute(params_from_iter(values))?;
        let slot = u64::try_from(bind.insert([&id])?)?;
        saved.insert(id, ReplayWindow { slot, next, end });
    }
    Ok(saved)
}

fn validate_source_replay_geometry(old: &Connection, replay: &Path) -> Result<()> {
    // Packing rewrites physical offsets. Prove the source ranges are distinct
    // across all Runs before the copy can obscure overlapping coordinates.
    let mut read = old.prepare(
        "SELECT data_file,data_offset,data_bytes FROM replay_chunks
         ORDER BY data_file COLLATE BINARY,data_offset,ordinal",
    )?;
    let mut rows = read.query([])?;
    let mut identities = HashSet::new();
    let mut previous_file: Option<String> = None;
    let mut previous_end = 0;
    let mut file_size = 0;
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        if previous_file.as_ref() != Some(&name) {
            validate_replay_file_name(&name)?;
            let path = replay.join(&name);
            validate_state_file(&path)?;
            let metadata = fs::symlink_metadata(&path)?;
            ensure!(
                identities.insert((metadata.dev(), metadata.ino())),
                "source replay file {name:?} aliases another generation"
            );
            file_size = metadata.len();
            previous_end = 0;
        }
        let offset = nonnegative_u64(row.get(1)?, "source extent file offset")?;
        let bytes = nonnegative_u64(row.get(2)?, "source extent length")?;
        ensure!(bytes > 0, "empty source replay extent in {name:?}");
        let end = offset
            .checked_add(bytes)
            .context("source replay extent overflows its file offset")?;
        ensure!(
            offset >= previous_end,
            "source replay extents overlap in {name:?} at byte {offset}"
        );
        ensure!(end <= file_size, "source replay is truncated in {name:?}");
        previous_file = Some(name);
        previous_end = end;
    }
    Ok(())
}

fn copy_replay(
    old: &Connection,
    new: &Connection,
    original: &Path,
    replay: &Path,
    active: &str,
    runs: &mut HashMap<String, ReplayWindow>,
) -> Result<u64> {
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(replay.join(active))?;
    let mut read = old.prepare(
        "SELECT run_id,start_byte,end_byte,data_file,data_offset,data_bytes
         FROM replay_chunks ORDER BY ordinal",
    )?;
    let mut rows = read.query([])?;
    let mut input: Option<(String, File)> = None;
    let mut extents = Vec::new();
    let mut ordinal = 0_i64;
    let mut head = 0_u64;
    let mut group_start = 0_u64;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let mut start = nonnegative_u64(row.get(1)?, "source extent start")?;
        let end = nonnegative_u64(row.get(2)?, "source extent end")?;
        let name: String = row.get(3)?;
        let offset = nonnegative_u64(row.get(4)?, "source extent file offset")?;
        let bytes = nonnegative_u64(row.get(5)?, "source extent length")?;
        let run = runs
            .get_mut(&id)
            .with_context(|| format!("replay has no Run {id}"))?;
        ensure!(
            start == run.next
                && end <= run.end
                && bytes > 0
                && end.checked_sub(start) == Some(bytes),
            "invalid replay range for Run {id}"
        );
        if input.as_ref().is_none_or(|(current, _)| current != &name) {
            validate_replay_file_name(&name)?;
            let path = original.join(&name);
            validate_state_file(&path)?;
            input = Some((name, File::open(path)?));
        }
        let (_, file) = input.as_mut().context("source replay file is missing")?;
        file.seek(SeekFrom::Start(offset))?;
        while start < end {
            let available = MAX_TRANSACTION_PAYLOAD_BYTES as u64 - (head - group_start);
            let len = (end - start).min(available);
            ensure!(
                io::copy(&mut (&mut *file).take(len), &mut output)? == len,
                "source replay is truncated for Run {id}"
            );
            extents.push(Extent {
                slot: run.slot,
                start,
                bytes: len,
            });
            start += len;
            head += len;
            if head - group_start == MAX_TRANSACTION_PAYLOAD_BYTES as u64 {
                ordinal += 1;
                write_group(new, active, ordinal, group_start, head, &extents)?;
                group_start = head;
                extents.clear();
            }
        }
        run.next = end;
    }
    ensure!(
        runs.values().all(|run| run.next == run.end),
        "source replay is incomplete"
    );
    if !extents.is_empty() {
        write_group(new, active, ordinal + 1, group_start, head, &extents)?;
    }
    output.sync_all().context("sync converted Raw replay")?;
    Ok(head)
}

fn write_group(
    db: &Connection,
    active: &str,
    ordinal: i64,
    start: u64,
    end: u64,
    extents: &[Extent],
) -> Result<()> {
    let coordinates = replay_coordinates::encode(start, extents.iter().copied())
        .map_err(|error| anyhow::anyhow!("encode converted replay: {error:?}"))?;
    replay_groups::insert(
        db,
        &Group {
            ordinal,
            generation: active.to_owned(),
            physical_end: end,
            coordinates,
        },
    )?;
    Ok(())
}

fn copy_checkpoints(
    source: &Path,
    destination: &Path,
    runs: &HashMap<String, ReplayWindow>,
) -> Result<usize> {
    let source = source.join("terminal-checkpoints");
    let checkpoint_files = match source.symlink_metadata() {
        Ok(_) => {
            validate_state_dir(&source)?;
            source.read_dir()?
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let destination = destination.join("terminal-checkpoints");
    prepare_state_dir(&destination)?;
    let mut copied = 0;
    for entry in checkpoint_files {
        let path = entry?.path();
        let name = path.file_name().context("checkpoint file needs a name")?;
        if path.extension().is_some_and(|ext| ext == "json")
            && path
                .file_stem()
                .and_then(std::ffi::OsStr::to_str)
                .is_some_and(|id| runs.contains_key(id))
        {
            validate_state_file(&path)?;
            let target = destination.join(name);
            fs::copy(&path, &target)?;
            File::open(target)?.sync_all()?;
            copied += 1;
        }
    }
    sync_directory(&destination)?;
    Ok(copied)
}
