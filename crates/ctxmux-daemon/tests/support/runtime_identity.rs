use std::collections::BTreeMap;

use ctxmux_protocol::{
    PROTOCOL_VERSION, RUNTIME_CAPABILITY_CREATION_OBSERVATION,
    RUNTIME_CAPABILITY_CREATION_RETIREMENT, RUNTIME_CAPABILITY_FOREGROUND_OBSERVATION,
    RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B, RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A,
    RUNTIME_CAPABILITY_NATIVE_INPUT_CHANNEL, RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE,
    RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT, RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
    RUNTIME_CAPABILITY_NATIVE_START, RUNTIME_CAPABILITY_PERSISTENT_STATE,
    RUNTIME_CAPABILITY_PLANNED_EXEC_UPGRADE_CONTINUITY, RUNTIME_CAPABILITY_STORAGE_OBSERVATION,
    RUNTIME_CAPABILITY_TMUX_DISCOVER, RUNTIME_CAPABILITY_TMUX_IMPORT, RuntimeIdPersistence,
    RuntimeIdentity,
};

pub(super) fn assert_runtime_identity(
    runtime: &RuntimeIdentity,
    persistence: RuntimeIdPersistence,
) {
    assert_eq!(runtime.protocol_generation, PROTOCOL_VERSION);
    assert_eq!(runtime.runtime_id_persistence, persistence);
    assert_eq!(runtime.platform, std::env::consts::OS);
    assert_eq!(runtime.arch, std::env::consts::ARCH);
    let common = [
        RUNTIME_CAPABILITY_NATIVE_START,
        RUNTIME_CAPABILITY_NATIVE_INPUT_CHANNEL,
        RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE,
        RUNTIME_CAPABILITY_CREATION_OBSERVATION,
        RUNTIME_CAPABILITY_STORAGE_OBSERVATION,
        RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_INPUT,
        RUNTIME_CAPABILITY_NATIVE_RECOVERABLE_STOP,
        RUNTIME_CAPABILITY_NATIVE_FORK_LEVEL_A,
        RUNTIME_CAPABILITY_NATIVE_EXECUTE_MATERIALIZED_LEVEL_B,
        RUNTIME_CAPABILITY_TMUX_DISCOVER,
    ];
    let storage: &[&str] = match persistence {
        RuntimeIdPersistence::Daemon => &[RUNTIME_CAPABILITY_TMUX_IMPORT],
        RuntimeIdPersistence::StateDir => &[
            RUNTIME_CAPABILITY_PERSISTENT_STATE,
            RUNTIME_CAPABILITY_CREATION_RETIREMENT,
            RUNTIME_CAPABILITY_PLANNED_EXEC_UPGRADE_CONTINUITY,
        ],
    };
    let mut expected: BTreeMap<_, _> = common
        .into_iter()
        .chain(storage.iter().copied())
        .map(|capability| (capability.to_owned(), 1))
        .collect();
    if cfg!(target_os = "macos") {
        expected.insert(RUNTIME_CAPABILITY_FOREGROUND_OBSERVATION.to_owned(), 1);
    }
    assert_eq!(runtime.capabilities, expected);
}
