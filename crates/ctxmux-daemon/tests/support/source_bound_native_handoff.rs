// The legacy header declares the generation-25 reader. Only the second line
// describes the actual writer in a directional image. Check independently of
// the production parser so an accidental token reuse cannot bless itself.
struct HandoffImage {
    path: PathBuf,
    protocol: u16,
    writes: String,
    token: String,
}

impl HandoffImage {
    fn inspect(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let output = Command::new(&path).arg("--version").output().unwrap();
        assert!(output.status.success());
        let text = String::from_utf8(output.stdout).unwrap();
        let mut lines = text.lines();
        let (_, suffix) = lines.next().unwrap().split_once(" (protocol ").unwrap();
        let (protocol, token) = suffix
            .strip_suffix(')')
            .unwrap()
            .split_once(", handoff ")
            .unwrap();
        let protocol = protocol.parse::<u16>().unwrap();
        let writes = if let Some(record) = lines.next() {
            let record: Value = serde_json::from_str(record).unwrap();
            assert_eq!(record["schema"], "ctxmux.handoff-contract.v1");
            assert_eq!(record["protocol"], protocol);
            assert_eq!(record["stateSchema"], 12);
            assert!(lines.next().is_none());
            record["writes"].as_str().unwrap().to_owned()
        } else {
            assert!(protocol <= 25, "directional declaration required");
            token.to_owned()
        };
        if protocol == PROTOCOL_VERSION {
            assert_eq!(text.trim_end(), ctxmux_daemon::version_output());
        }
        Self {
            path,
            protocol,
            writes,
            token: token.to_owned(),
        }
    }
}

fn bound_handoff_images() -> (HandoffImage, HandoffImage) {
    let baseline =
        HandoffImage::inspect(std::env::var_os("CTXMUX_PRIOR_STATE_FORMAT_DAEMON").unwrap());
    let selected =
        HandoffImage::inspect(std::env::var_os("CTXMUX_SELECTED_STATE_FORMAT_DAEMON").unwrap());
    assert_eq!(selected.protocol, PROTOCOL_VERSION);
    (baseline, selected)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "source-bound gate supplies the actually rebuilt original v9 Native binary"]
async fn socket_publication_original_v9_refuses_selected_format_before_extract_with_two_live_runs()
{
    let baseline = HandoffImage::inspect(std::env::var_os("CTXMUX_PUBLICATION_V9_NATIVE").unwrap());
    assert_eq!(
        (baseline.protocol, baseline.writes.as_str()),
        (22, "ctxmux.daemon-handoff.v9")
    );
    let selected = HandoffImage::inspect(env!("CARGO_BIN_EXE_ctxmuxd"));
    qualify_handoff(&baseline, &selected, HandoffExpectation::Refused).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "source-bound gate supplies an incompatible persistent format or a colliding v22 image"]
async fn each_format_refuses_the_other_live_image_before_extract() {
    let (baseline, selected) = bound_handoff_images();
    assert!(matches!(
        (baseline.protocol, baseline.writes.as_str()),
        (25, "ctxmux.daemon-handoff.v18") | (31, "ctxmux.daemon-handoff.v22")
    ));
    qualify_handoff(&baseline, &selected, HandoffExpectation::Refused).await;
    qualify_handoff(&selected, &baseline, HandoffExpectation::Refused).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "source-bound gate supplies the actual generation-25 schema-12 v20 image"]
async fn original_v20_upgrades_but_reverse_exec_is_refused() {
    let (baseline, selected) = bound_handoff_images();
    assert_eq!(
        (baseline.protocol, baseline.writes.as_str()),
        (25, "ctxmux.daemon-handoff.v20")
    );
    qualify_handoff(&selected, &baseline, HandoffExpectation::Refused).await;
    qualify_handoff(&baseline, &selected, HandoffExpectation::Adopted).await;
}

enum HandoffExpectation {
    Refused,
    Adopted,
    ProbeFailed {
        script: &'static str,
        reason: &'static str,
    },
}

type HandoffWire = Framed<UnixStream, LinesCodec>;

// Exercise the shared subset of the original wire with that image's exact
// Hello. The current SDK deliberately cannot open an older generation.
async fn handoff_hello(
    daemon: &TestDaemon,
    protocol: u16,
) -> (HandoffWire, ctxmux_protocol::RuntimeIdentity) {
    let stream = timeout(scaled(Duration::from_secs(5)), async {
        loop {
            match UnixStream::connect(daemon.client.socket_path()).await {
                Ok(stream) => return stream,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    sleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("connect to source image: {error}"),
            }
        }
    })
    .await
    .unwrap();
    let mut wire = Framed::new(stream, LinesCodec::new_with_max_length(MAX_FRAME_BYTES));
    wire.send(
        encode_frame(&ClientFrame::Hello {
            hello: ClientHello { protocol },
        })
        .unwrap(),
    )
    .await
    .unwrap();
    let ServerFrame::Hello { runtime } =
        receive_server_frame(&mut wire, "checking source Hello").await
    else {
        panic!("expected protocol {protocol} Hello");
    };
    assert_eq!(runtime.protocol_generation, protocol);
    (wire, runtime)
}

async fn handoff_request(
    daemon: &TestDaemon,
    runtime: &ctxmux_protocol::RuntimeIdentity,
    request: Request,
) -> (HandoffWire, ServerFrame) {
    let (mut wire, observed) = handoff_hello(daemon, runtime.protocol_generation).await;
    assert_eq!(observed, *runtime);
    wire.send(encode_frame(&ClientFrame::Request { request }).unwrap())
        .await
        .unwrap();
    let response = receive_server_frame(&mut wire, "reading source response").await;
    (wire, response)
}

async fn handoff_output(
    wire: &mut HandoffWire,
    cursor: &mut u64,
    needle: &[u8],
    mut expected_input: Option<Value>,
) {
    let mut bytes = Vec::new();
    while expected_input.is_some() || !bytes.windows(needle.len()).any(|part| part == needle) {
        let line = receive_server_line(wire, "checking original PTY output").await;
        let frame: Value = serde_json::from_str(&line).unwrap();
        if frame["type"] == "command_result" {
            let receipt = expected_input.take().expect("one Input acknowledgement");
            assert_eq!(
                frame,
                serde_json::json!({
                    "type": "command_result", "command_id": 1,
                    "outcome": {"type": "accepted", "receipt": receipt}
                })
            );
            continue;
        }
        match serde_json::from_value(frame).unwrap() {
            ServerFrame::Event {
                event: RunEvent::Output { chunk, .. },
            } => {
                assert_eq!(chunk.start_byte, *cursor);
                *cursor = chunk.end_byte;
                bytes.extend(chunk.data);
            }
            ServerFrame::Event {
                event: RunEvent::ServiceChanged { .. },
            } => {}
            frame => panic!("original PTY continuity failed: {frame:?}"),
        }
    }
}

const HANDOFF_INPUT: &[u8] = b"schema-retains-owner\n";

// Make the old v22 collision observable. READY proves the child received
// the entire DSR reply before we submit a write at logical cursor zero.
fn replying_shell() -> RunSpec {
    let mut spec = interactive_shell();
    spec.terminal_replies = Some(ctxmux_protocol::TerminalReplyProfile::NativeDsrDa);
    spec.args[1].insert_str(
        0,
        r#"stty raw -echo || exit 1
printf '\033[5n'
test "$(dd bs=1 count=4 2>/dev/null)" = "$(printf '\033[0n')" || exit 1
"#,
    );
    spec
}

async fn assert_shifted_receipt(client: &Client, operation: &RecoverableInput) {
    let accepted = client.recoverable_input(operation.clone()).await.unwrap();
    assert_eq!(accepted.run.id, operation.id);
    assert_eq!(accepted.receipt.start_byte, 4);
    assert_eq!(accepted.receipt.end_byte, 5);
    assert_eq!(accepted.run.applied_input_bytes, Some(5));
}

async fn handoff_attach(
    daemon: &TestDaemon,
    runtime: &ctxmux_protocol::RuntimeIdentity,
    id: RunId,
    after_byte: u64,
) -> HandoffWire {
    let (wire, attached) = handoff_request(
        daemon,
        runtime,
        Request::Attach {
            id,
            view: ctxmux_protocol::AttachmentView::Raw,
            after_byte,
        },
    )
    .await;
    assert!(matches!(attached, ServerFrame::Attached { snapshot } if snapshot.run.id == id));
    wire
}

async fn handoff_outcome(
    daemon: &TestDaemon,
    source: &HandoffImage,
    target: &HandoffImage,
    original: ctxmux_protocol::RuntimeIdentity,
    expected: &HandoffExpectation,
) -> ctxmux_protocol::RuntimeIdentity {
    if matches!(expected, HandoffExpectation::Adopted) {
        assert!(daemon.wait_resume_signal(10).await.contains(" 2 run(s)"));
        let (_, runtime) = handoff_hello(daemon, target.protocol).await;
        assert_eq!(runtime.runtime_id, original.runtime_id);
        assert_eq!(runtime.daemon_instance_id, original.daemon_instance_id);
        runtime
    } else {
        let refusal = daemon
            .wait_stderr_line(
                "exec target rejected before any live Run was risked",
                5,
                "the original daemon must refuse the incompatible image before extraction",
            )
            .await;
        if let HandoffExpectation::ProbeFailed { reason, .. } = expected {
            assert!(refusal.contains(reason), "{refusal}");
        } else {
            assert!(
                refusal.contains(&format!("this image writes {}", source.writes)),
                "{refusal}"
            );
            if source.protocol == PROTOCOL_VERSION {
                let reason = if target.protocol <= 25 {
                    "declares no directional handoff contract".to_owned()
                } else {
                    format!("protocol {} writes {}", target.protocol, target.writes)
                };
                assert!(refusal.contains(&reason), "{refusal}");
            } else {
                assert!(
                    refusal.contains(&format!("accepts handoff schema {}", target.token)),
                    "{refusal}"
                );
            }
        }
        original
    }
}

struct HandoffRunProbe {
    run: ctxmux_protocol::RunInfo,
    wire: HandoffWire,
    cursor: u64,
    shifted: Option<RecoverableInput>,
}

async fn start_handoff_run(
    daemon: &TestDaemon,
    original: &ctxmux_protocol::RuntimeIdentity,
    index: usize,
) -> HandoffRunProbe {
    let replies = original.protocol_generation == PROTOCOL_VERSION && index == 0;
    let (_, started) = handoff_request(
        daemon,
        original,
        Request::Start {
            operation_key: CreateOperationKey::new(format!("schema-run-{index}")).unwrap(),
            spec: if replies {
                replying_shell()
            } else {
                interactive_shell()
            },
        },
    )
    .await;
    let ServerFrame::Response {
        response: ctxmux_protocol::Response::Started { run },
    } = started
    else {
        panic!("start: {started:?}")
    };
    let mut wire = handoff_attach(daemon, original, run.id, 0).await;
    let mut cursor = 0;
    handoff_output(&mut wire, &mut cursor, b"READY", None).await;
    let shifted = replies.then(|| RecoverableInput {
        daemon_instance: original.daemon_instance_id,
        operation_key: InputOperationKey::new("shifted-by-reply").unwrap(),
        id: run.id,
        expected_byte: 0,
        cursor_policy: ctxmux_protocol::InputCursorPolicy::AllowTerminalReplies,
        data: b"X".to_vec(),
    });
    if let Some(operation) = &shifted {
        assert_shifted_receipt(&daemon.client, operation).await;
    }
    HandoffRunProbe {
        run,
        wire,
        cursor,
        shifted,
    }
}

async fn check_handoff_run(
    daemon: &TestDaemon,
    runtime: &ctxmux_protocol::RuntimeIdentity,
    probe: HandoffRunProbe,
    adopted: bool,
) {
    use ctxmux_protocol::{ControlReceipt, Response};

    let HandoffRunProbe {
        run,
        mut wire,
        mut cursor,
        shifted,
    } = probe;
    let (_, status) = handoff_request(daemon, runtime, Request::Status { id: run.id }).await;
    assert!(
        matches!(status, ServerFrame::Response { response: Response::Status { run: current } }
        if current.id == run.id && current.pid == run.pid && current.state.is_running())
    );
    assert!(process_exists(run.pid.unwrap()));
    if adopted {
        wire = handoff_attach(daemon, runtime, run.id, cursor).await;
    }
    if let Some(operation) = &shifted {
        assert_shifted_receipt(&daemon.client, operation).await;
    }
    wire.send(
        encode_frame(&ClientFrame::Input {
            command_id: AttachmentCommandId::new(1).unwrap(),
            data: HANDOFF_INPUT.to_vec(),
        })
        .unwrap(),
    )
    .await
    .unwrap();
    let (start, needle) = if shifted.is_some() {
        (5, b"OUT:Xschema-retains-owner".as_slice())
    } else {
        (0, b"OUT:schema-retains-owner".as_slice())
    };
    // The original v9 image used protocol 22, before physical ranges.
    let receipt = if runtime.protocol_generation == 22 {
        serde_json::json!({"type": "input", "written_bytes": HANDOFF_INPUT.len()})
    } else {
        serde_json::json!({"type": "input", "range": {"start_byte": start, "end_byte": start + HANDOFF_INPUT.len()}})
    };
    handoff_output(&mut wire, &mut cursor, needle, Some(receipt)).await;
    let (_, stopped) = handoff_request(
        daemon,
        runtime,
        Request::Stop {
            operation: RecoverableStop {
                daemon_instance: runtime.daemon_instance_id,
                operation_key: StopOperationKey::new(format!("schema-stop-{}", run.id)).unwrap(),
                id: run.id,
            },
        },
    )
    .await;
    assert!(matches!(
        stopped,
        ServerFrame::Response {
            response: Response::ControlAccepted {
                receipt: ControlReceipt::Stop { .. },
                ..
            }
        }
    ));
}

async fn qualify_handoff(
    source: &HandoffImage,
    target: &HandoffImage,
    expected: HandoffExpectation,
) {
    let permit = daemon_spawn_permit().await;
    let directory = Arc::new(tempfile::tempdir().unwrap());
    let route = directory.path().join("native-route");
    copy_fixture_image(&source.path, &route);
    let socket = directory.path().join("ctxmux.sock");
    let mut command = Command::new(&route);
    let next = if let HandoffExpectation::ProbeFailed { script, .. } = expected {
        let fixture = directory.path().join("probe.sh");
        std::fs::write(&fixture, format!(
            "[ \"$1\" = --version ] || exit 99\nprintf '%s\\n' \"$CTXMUX_FIXTURE_VERSION\"\n{script}\n"
        )).unwrap();
        command
            .env("CTXMUX_FIXTURE_TMUX_SCRIPT", fixture)
            .env("CTXMUX_FIXTURE_VERSION", ctxmux_daemon::version_output());
        ctxmux_test_support::fixture_executable()
    } else {
        target.path.as_path()
    };
    let mut child = command
        .arg("--socket")
        .arg(&socket)
        .arg("--state-dir")
        .arg(directory.path().join("state"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = TestDaemon::drain_stderr(&mut child);
    let mut daemon = TestDaemon {
        child,
        directory: Arc::clone(&directory),
        client: Client::new(socket),
        stderr_lines: Some(stderr),
    };
    let (_, original) = handoff_hello(&daemon, source.protocol).await;
    drop(permit);
    let original_pid = daemon.child.id();
    let mut runs = Vec::new();
    for index in 0..2 {
        runs.push(start_handoff_run(&daemon, &original, index).await);
    }
    let replacement = directory.path().join("next-image");
    copy_fixture_image(next, &replacement);
    std::fs::rename(replacement, &route).unwrap();
    daemon.sighup();
    let runtime = handoff_outcome(&daemon, source, target, original, &expected).await;
    assert_eq!(daemon.child.id(), original_pid);
    assert!(daemon.child.try_wait().unwrap().is_none());
    for run in runs {
        check_handoff_run(
            &daemon,
            &runtime,
            run,
            matches!(expected, HandoffExpectation::Adopted),
        )
        .await;
    }
}
