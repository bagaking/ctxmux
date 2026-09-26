//! Exercise both control pools through the public socket and original children.
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use ctxmux_client::{Client, ClientError};
use ctxmux_protocol::{
    AppliedInputRange, CommandDisposition, DaemonInstanceId, ErrorCode, InputCursorPolicy,
    InputOperationKey, InputReceiptKey, InputReceiptObservation, RecoverableInput, RecoverableStop,
    RunId, RunSpec, StopOperationKey, TerminalReplyOutcome, TerminalReplyProfile, TerminalSize,
};

use crate::{ResourceLimits, RunManager, tests::InProcessServer};

fn server(resources: ResourceLimits) -> InProcessServer {
    resources.validate().unwrap();
    InProcessServer::start(Arc::new(RunManager::with_instance_stats_and_resources(
        DaemonInstanceId::new(),
        crate::QualificationStats::default(),
        resources,
    )))
}

fn echo() -> RunSpec {
    RunSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            "stty raw -echo; printf READY; exec /bin/cat".into(),
        ],
        cwd: None,
        env: BTreeMap::new(),
        initial_size: TerminalSize::default(),
        declared_inputs: vec![],
        terminal_replies: None,
    }
}

async fn wait_output(client: &Client, id: RunId, target: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = client.status(id).await.unwrap();
            assert!(status.state.is_running());
            if status.latest_output_bytes >= target {
                assert_eq!(status.latest_output_bytes, target);
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

fn assert_refused(error: ClientError, expected: ErrorCode) {
    assert_eq!(
        error.control_disposition(),
        Some(CommandDisposition::NotApplied)
    );
    let ClientError::ControlRejected { failure } = error else {
        panic!("expected a server refusal, got {error:?}");
    };
    assert_eq!(failure.error.code, expected);
}

async fn check_refusals(
    client: &Client,
    original: &RecoverableInput,
    applied: AppliedInputRange,
) -> RecoverableInput {
    let next = RecoverableInput {
        operation_key: InputOperationKey::new("B").unwrap(),
        expected_byte: applied.end_byte,
        ..original.clone()
    };
    let mut oversized = next.clone();
    oversized.data.push(b'y');
    let mut unfunded = next.clone();
    unfunded.operation_key = InputOperationKey::new("BB").unwrap();
    let mut stale = next.clone();
    stale.expected_byte = 0;
    for (request, code) in [
        (oversized, ErrorCode::ControlBackpressure),
        (unfunded, ErrorCode::ControlBackpressure),
        (stale, ErrorCode::InputCursorMismatch),
    ] {
        assert_refused(client.recoverable_input(request).await.unwrap_err(), code);
        let receipt = client
            .observe_input_receipt(InputReceiptKey {
                daemon_instance: original.daemon_instance,
                id: original.id,
                operation_key: original.operation_key.clone(),
                expected_byte: 0,
            })
            .await
            .unwrap();
        assert_eq!(receipt, InputReceiptObservation::Applied { range: applied });
    }
    assert_eq!(
        client
            .recoverable_input(original.clone())
            .await
            .unwrap()
            .receipt,
        applied
    );
    next
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_pool_at_capacity_preserves_receipts_and_attachment_lifecycle() {
    let key = InputOperationKey::new("A").unwrap();
    let data = vec![b'x'; 2048];
    let full = super::input_receipt_charge(&key, &data) as u64;
    let server = server(ResourceLimits {
        control_state_bytes: full,
        input_result_entries: 1,
        input_result_bytes: data.len(),
        ..ResourceLimits::DEFAULT
    });
    let budgets = server.manager.native_input_drains.control_budget();
    let client = &server.client;
    let first = client.start(echo()).await.unwrap();
    let other = client.start(echo()).await.unwrap();
    wait_output(client, first.id, 5).await;
    wait_output(client, other.id, 5).await;
    let original = RecoverableInput {
        daemon_instance: client.daemon_instance().await.unwrap(),
        id: first.id,
        operation_key: key,
        expected_byte: 0,
        cursor_policy: InputCursorPolicy::Exact,
        data,
    };
    let applied = client
        .recoverable_input(original.clone())
        .await
        .unwrap()
        .receipt;
    assert_eq!(
        applied,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 2048
        }
    );
    wait_output(client, first.id, 5 + applied.end_byte).await;
    assert_eq!(budgets.input.used(), full);
    let mut next = check_refusals(client, &original, applied).await;
    assert_eq!(budgets.input.used(), full);
    // Equal-size replacement requires no temporary headroom.
    next.data.fill(b'z');
    assert_eq!(
        client.recoverable_input(next).await.unwrap().receipt,
        AppliedInputRange {
            start_byte: 2048,
            end_byte: 4096
        }
    );
    wait_output(client, first.id, 4101).await;
    assert_eq!(budgets.input.used(), full);
    let (view, _) = client.attach(other.id, 0).await.unwrap();
    assert_refused(
        view.input(b"x".to_vec()).await.unwrap_err(),
        ErrorCode::ControlBackpressure,
    );
    let size = TerminalSize { rows: 25, cols: 81 };
    assert_eq!(view.resize(size).await.unwrap().receipt.applied_size, size);
    let stop = RecoverableStop {
        id: other.id,
        daemon_instance: original.daemon_instance,
        operation_key: StopOperationKey::new("other").unwrap(),
    };
    let stopped = view.stop(stop.clone()).await.unwrap().receipt;
    assert_eq!(client.stop(stop).await.unwrap().receipt, stopped);
    assert_eq!(budgets.input.used(), full);
    // Two full diagnostic reservations cannot coexist here. Settling the
    // first Stop returns its unused reserve before the second Stop enters.
    client.stop_once(first.id).await.unwrap();
    assert!(budgets.lifecycle.used() > 0);
    assert!(budgets.lifecycle.used() < super::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES as u64);
    assert_eq!(
        client.status(first.id).await.unwrap().applied_input_bytes,
        Some(4096)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_reply_history_cannot_starve_another_runs_stop() {
    // The original 64-query workload exhausted the shared 8 KiB allowance.
    // A smaller reply representation must also pass this regression.
    let server = server(ResourceLimits {
        control_state_bytes: 8192,
        ..ResourceLimits::DEFAULT
    });
    let client = &server.client;
    let other = client.start(echo()).await.unwrap();
    let run = client
        .start(RunSpec {
            terminal_replies: Some(TerminalReplyProfile::NativeDsrDa),
            program: "/usr/bin/python3".into(),
            args: vec![
                "-c".into(),
                r"import os, tty, signal
tty.setraw(0)
for _ in range(64):
    os.write(1, b'\x1b[5n')
    reply = b''
    while len(reply) < 4:
        reply += os.read(0, 4 - len(reply))
    assert reply == b'\x1b[0n'
os.write(1, b'READY')
signal.pause()
"
                .into(),
            ],
            ..echo()
        })
        .await
        .unwrap();
    wait_output(client, run.id, 64 * 4 + 5).await;
    let (_, before) = client.observe_terminal_replies(run.id, 0).await.unwrap();
    assert_eq!(before.replies.len(), 64);
    for (index, receipt) in before.replies.iter().enumerate() {
        let start_byte = index as u64 * 4;
        assert_eq!(receipt.query_end_byte, start_byte + 4);
        assert_eq!(
            receipt.outcome,
            TerminalReplyOutcome::Applied {
                applied_range: AppliedInputRange {
                    start_byte,
                    end_byte: start_byte + 4
                },
            }
        );
    }
    let stop = RecoverableStop {
        id: other.id,
        daemon_instance: client.daemon_instance().await.unwrap(),
        operation_key: StopOperationKey::new("neighbor").unwrap(),
    };
    let stopped = client.stop(stop.clone()).await.unwrap();
    assert!(!stopped.run.state.is_running());
    assert_eq!(client.stop(stop).await.unwrap().receipt, stopped.receipt);
    let live = client.status(run.id).await.unwrap();
    assert!(live.state.is_running());
    assert_eq!(live.pid, run.pid);
    assert_eq!(
        client.observe_terminal_replies(run.id, 0).await.unwrap().1,
        before
    );
    client.stop_once(run.id).await.unwrap();
}

#[tokio::test]
async fn terminal_reply_using_the_last_queue_slot_preserves_a_completed_user_receipt() {
    use super::{HandoffInputState, InputDrainGate, NativeControlOwner, NativeInputWriter};
    use std::{
        fs::File,
        io::Read as _,
        os::{fd::OwnedFd, unix::net::UnixStream},
    };

    let limits = ResourceLimits {
        input_queue_commands: 1,
        input_result_entries: 1,
        ..ResourceLimits::DEFAULT
    };
    let runtime = crate::native_runtime::NativeRunOwner::default();
    let (writer, mut reader) = UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    reader
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let owner = NativeControlOwner::new_with_components(
        RunId::new(),
        None,
        Some(NativeInputWriter::File(Arc::new(File::from(
            OwnedFd::from(writer),
        )))),
        InputDrainGate::with_stats_and_resources(crate::QualificationStats::default(), limits),
        runtime.owner_wake(),
        limits.input_result_entries,
        limits.input_result_bytes,
        HandoffInputState::empty(),
        None,
    );
    let key = InputOperationKey::new("A").unwrap();
    let first = owner
        .begin_recoverable_input(key.clone(), 0, b"A".to_vec())
        .unwrap();
    owner.progress_input(1, 1);
    let range = first.resolve().await.unwrap();
    {
        let mut turn = owner.try_terminal_reply_turn().unwrap();
        turn.admit(4, None, b"\x1b[0n".to_vec());
        turn.advance(4);
    }
    let failure = owner
        .begin_recoverable_input(InputOperationKey::new("B").unwrap(), 5, b"B".to_vec())
        .unwrap_err();
    assert_eq!(failure.error.code, ErrorCode::ControlBackpressure);
    assert_eq!(failure.disposition, CommandDisposition::NotApplied);
    assert_eq!(
        owner.observe_input_receipt(&key, 0).await.unwrap(),
        InputReceiptObservation::Applied { range }
    );
    owner.progress_input(1, 4);
    let next = owner
        .begin_recoverable_input_async(
            InputOperationKey::new("C").unwrap(),
            1,
            InputCursorPolicy::AllowTerminalReplies,
            b"C".to_vec(),
        )
        .await
        .unwrap();
    owner.progress_input(1, 1);
    assert_eq!(
        next.resolve().await.unwrap(),
        AppliedInputRange {
            start_byte: 5,
            end_byte: 6
        }
    );
    let mut actual = [0; 6];
    reader.read_exact(&mut actual).unwrap();
    assert_eq!(&actual, b"A\x1b[0nC");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insufficient_lifecycle_funding_refuses_before_any_stop_effect() {
    let server = server(ResourceLimits {
        control_state_bytes: super::INPUT_RESULT_DIAGNOSTIC_RESERVE_BYTES as u64,
        ..ResourceLimits::DEFAULT
    });
    let client = &server.client;
    let run = client
        .start(RunSpec {
            args: vec![
                "-c".into(),
                "stty -echo; printf READY; read -r line; printf %s \"$line\"".into(),
            ],
            ..echo()
        })
        .await
        .unwrap();
    wait_output(client, run.id, 5).await;
    assert_refused(
        client.stop_once(run.id).await.unwrap_err(),
        ErrorCode::ControlBackpressure,
    );
    assert_eq!(
        server
            .manager
            .native_input_drains
            .control_budget()
            .lifecycle
            .used(),
        0
    );
    let original = client.input(run.id, b"x\n".to_vec()).await.unwrap();
    assert_eq!(
        original.receipt.range,
        AppliedInputRange {
            start_byte: 0,
            end_byte: 2
        }
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = client.status(run.id).await.unwrap();
            assert_eq!(status.pid, run.pid);
            if !status.state.is_running() {
                assert_eq!(status.latest_output_bytes, 6);
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}
