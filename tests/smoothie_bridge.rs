use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use protocol::{
    AlbumId, AlbumRef, ArtistId, ArtistRef, ClientFrame, Command as ProtoCmd, CommandEgress,
    ContextUri, DaemonSnapshot, DeviceId, DeviceInfo, Endpoint, Event as ProtoEvent,
    HealthTelemetry, IpcError, IpcListener, LibrarySyncPhase, LibrarySyncState, NoticeCode,
    NoticeLevel, PROTOCOL_VERSION, PlaybackState, PlaybackStatus, PlaylistId, PlaylistSummary,
    PositionAnchor, QueueEntry, QueueLayer, QueueSlice, QueueSummary, RepeatMode as ProtoRepeat,
    ResponseData, ServerFrame, SyncState, TrackSummary, TrackUri, read_frame, write_frame,
};
use spotifast::backend::{ApiRequest, ApiResponse, AuthStatus, Command, Event, LocalPlayback};
use spotifast::player::{LoadSpec, Playback, PlayerCommand, RepeatMode};
use spotifast::smoothie_bridge::{
    playback_state_to_local_state, playback_state_to_remote_state, queue_slice_to_queue,
    run_headless_bridge,
};

fn synthetic_track(id: &str, name: &str) -> TrackSummary {
    TrackSummary {
        uri: TrackUri::from(format!("spotify:track:{id}")),
        linked_from_uri: None,
        isrc: Some("US0002600001".to_owned()),
        name: name.to_owned(),
        artists: vec![ArtistRef {
            id: Some(ArtistId::from("art_1")),
            name: "Artist Alpha".to_owned(),
        }],
        album: AlbumRef {
            id: Some(AlbumId::from("alb_1")),
            name: "Album One".to_owned(),
        },
        duration_ms: 210_000,
        explicit: false,
        release_year: Some(2026),
        cover_url: Some("https://example.invalid/cover.jpg".to_owned()),
    }
}

fn synthetic_snapshot(is_local_active: bool, device_id: &str, track_name: &str) -> DaemonSnapshot {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let track = synthetic_track("t1", track_name);
    DaemonSnapshot {
        sync_state: if is_local_active {
            SyncState::LocalActive
        } else {
            SyncState::RemoteActive
        },
        playback: PlaybackState {
            status: PlaybackStatus::Playing,
            is_local_active,
            active_device: Some(DeviceInfo {
                id: DeviceId::from(device_id),
                name: if is_local_active {
                    "Smoothie".to_owned()
                } else {
                    String::new()
                },
                device_type: "Computer".to_owned(),
                is_active: true,
                is_local: is_local_active,
                is_restricted: false,
                volume_pct: Some(50),
                supports_volume: if is_local_active { Some(true) } else { None },
            }),
            context_uri: Some(ContextUri::from("spotify:playlist:pl_1")),
            item: Some(track.clone()),
            position: Some(PositionAnchor {
                position_ms: 30_000,
                timestamp_ms: now_ms,
                speed: 1.0,
            }),
            volume_pct: 50,
            shuffle: true,
            repeat: ProtoRepeat::Context,
        },
        queue: QueueSummary {
            revision: 1,
            current: Some(track),
            external_len: 0,
            manual_len: 1,
            context_len: 0,
            loop_manual_only: false,
            dirty: false,
            can_undo: false,
            can_redo: false,
        },
        playlist_count: 1,
        track_count: 2,
        library_sync: LibrarySyncState {
            phase: LibrarySyncPhase::Idle,
            synced_playlists: 1,
            total_playlists: 1,
            last_completed_ms: Some(now_ms),
        },
        health: HealthTelemetry {
            soloist_connected: true,
            soloist_device_id: Some(DeviceId::from("dev_local")),
            soloist_expires_in_days: Some(60),
            oauth_authenticated: true,
            http_requests_total: 1,
            http_bytes_rx: 512,
            http_429_count: 0,
            background_in_flight: 0,
        },
        user_profile: None,
    }
}

fn temp_socket(tag: &str) -> (Endpoint, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let path = std::env::temp_dir().join(format!(
        "spotifast-bridge-{tag}-{}-{nanos}.sock",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    (Endpoint::UnixSocket(path.clone()), path)
}

async fn wait_event<F>(
    rx: &std::sync::mpsc::Receiver<Event>,
    timeout: Duration,
    mut pred: F,
) -> Event
where
    F: FnMut(&Event) -> bool,
{
    let deadline = std::time::Instant::now() + timeout;
    loop {
        while let Ok(ev) = rx.try_recv() {
            if pred(&ev) {
                return ev;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for expected bridge event"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[test]
fn playback_and_queue_mappers_preserve_track_position_volume_and_remote_isolation() {
    let snap_local = synthetic_snapshot(true, "dev_local", "Track Alpha");
    let local = playback_state_to_local_state(&snap_local.playback, 1, 0);
    assert_eq!(local.playback, Playback::Playing);
    assert!(local.position_at.is_some());
    assert_eq!(local.track.as_ref().unwrap().title, "Track Alpha");
    assert_eq!(((u32::from(local.volume) * 100) + 32_767) / 65_535, 50);
    assert!(local.shuffle);
    assert_eq!(local.repeat, RepeatMode::Context);

    // When a remote device is active, LocalState must report Stopped rather than local Playing.
    let snap_remote = synthetic_snapshot(false, "dev_phone", "Track Alpha");
    let local_when_remote = playback_state_to_local_state(&snap_remote.playback, 1, 0);
    assert_eq!(local_when_remote.playback, Playback::Stopped);

    // Remote state must always synthesize an active Device entry even before ListDevices arrives.
    let remote = playback_state_to_remote_state(&snap_remote.playback, &[]);
    assert!(remote.is_playing);
    let dev = remote.device.as_ref().expect("device should be present");
    assert_eq!(dev.id.as_deref(), Some("dev_phone"));
    assert!(dev.is_active);

    let slice = QueueSlice {
        revision: 1,
        offset: 0,
        total_len: 1,
        entries: vec![QueueEntry {
            index: 0,
            layer: QueueLayer::Manual,
            track: synthetic_track("t2", "Track Beta"),
        }],
    };
    let queue = queue_slice_to_queue(snap_local.playback.item.as_ref(), &slice);
    assert_eq!(
        queue.currently_playing.as_ref().unwrap().name(),
        "Track Alpha"
    );
    assert_eq!(queue.queue.len(), 1);
    assert_eq!(queue.queue[0].name(), "Track Beta");
}

#[tokio::test]
async fn bridge_hydrates_remote_snapshot_and_handles_unsolicited_pushes() {
    let (endpoint, sock_path) = temp_socket("hydrate");
    let mut listener = IpcListener::bind(&endpoint).unwrap();
    let initial_snap = synthetic_snapshot(false, "dev_phone", "Track Alpha");

    let server = tokio::spawn(async move {
        let mut stream = listener.accept().await.unwrap();
        let hello: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
        assert!(matches!(hello, ClientFrame::Hello { .. }));
        write_frame(
            &mut stream,
            &ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 4242,
                seq: 1,
                snapshot: Box::new(initial_snap),
            },
        )
        .await
        .unwrap();

        // Push an unsolicited PlaybackChanged switching ownership to local Soloist.
        let mut local_pb = synthetic_snapshot(true, "dev_local", "Track Beta").playback;
        local_pb.volume_pct = 75;
        write_frame(
            &mut stream,
            &ServerFrame::Event {
                seq: 2,
                event: ProtoEvent::PlaybackChanged(Box::new(local_pb)),
            },
        )
        .await
        .unwrap();

        // Reply to startup hydration requests (ListDevices/ListPlaylists/GetQueueSlice)
        // so the bridge enters its event loop and receives the pushed PlaybackChanged.
        let mut seq = 2u64;
        while let Ok(Some(ClientFrame::Request { id, cmd })) =
            read_frame::<_, ClientFrame>(&mut stream).await
        {
            seq += 1;
            let result = match cmd {
                ProtoCmd::ListDevices => Ok(ResponseData::Devices(Vec::new())),
                ProtoCmd::ListPlaylists => Ok(ResponseData::Playlists(Vec::new())),
                ProtoCmd::GetQueueSlice { .. } => Ok(ResponseData::QueueSlice(QueueSlice {
                    revision: 1,
                    offset: 0,
                    total_len: 0,
                    entries: Vec::new(),
                })),
                _ => Ok(ResponseData::Ack),
            };
            let _ = write_frame(&mut stream, &ServerFrame::Response { id, seq, result }).await;
        }
    });

    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let bridge = tokio::spawn(run_headless_bridge(endpoint, cmd_rx, ev_tx));

    // 1. Auth becomes Connected from Welcome snapshot.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Auth(AuthStatus::Connected { .. }))
    })
    .await;

    // 2. Unsolicited PlaybackChanged switches LocalState to Playing "Track Beta".
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(
            e,
            Event::Local(s)
                if s.playback == Playback::Playing
                    && s.track.as_ref().map(|t| t.title.as_str()) == Some("Track Beta")
        )
    })
    .await;

    let _ = cmd_tx.send(Command::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(2), bridge).await;
    server.abort();
    let _ = std::fs::remove_file(sock_path);
}

#[tokio::test]
async fn bridge_translates_commands_surfaces_errors_and_recovers_on_resync_notice() {
    let (endpoint, sock_path) = temp_socket("commands");
    let mut listener = IpcListener::bind(&endpoint).unwrap();
    let initial_snap = synthetic_snapshot(true, "dev_local", "Track Alpha");
    let received_cmds = Arc::new(Mutex::new(Vec::<ProtoCmd>::new()));
    let received_srv = Arc::clone(&received_cmds);

    let server = tokio::spawn(async move {
        let mut stream = listener.accept().await.unwrap();
        let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
        let mut seq = 1u64;
        write_frame(
            &mut stream,
            &ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 4242,
                seq,
                snapshot: Box::new(initial_snap.clone()),
            },
        )
        .await
        .unwrap();

        while let Ok(Some(ClientFrame::Request { id, cmd })) =
            read_frame::<_, ClientFrame>(&mut stream).await
        {
            received_srv.lock().unwrap().push(cmd.clone());
            seq += 1;
            let result = match cmd {
                ProtoCmd::SetVolume { .. } => Err(IpcError::BackendUnavailable {
                    detail: "VOLUME_CONTROL_DISALLOW".to_owned(),
                }),
                ProtoCmd::ListDevices => Ok(ResponseData::Devices(vec![DeviceInfo {
                    id: DeviceId::from("dev_local"),
                    name: "Smoothie".to_owned(),
                    device_type: "Computer".to_owned(),
                    is_active: true,
                    is_local: true,
                    is_restricted: false,
                    volume_pct: Some(50),
                    supports_volume: Some(true),
                }])),
                ProtoCmd::ListPlaylists => Ok(ResponseData::Playlists(vec![PlaylistSummary {
                    id: PlaylistId::from("pl_1"),
                    name: "Synthetic Mix".to_owned(),
                    owner_name: "synthetic_user".to_owned(),
                    snapshot_id: "snap_1".to_owned(),
                    track_count: 1,
                    public: Some(false),
                    collaborative: false,
                    locked: false,
                    playback_prefs: None,
                    cover_url: None,
                }])),
                ProtoCmd::GetPlaylistTracks { .. } | ProtoCmd::SearchLibrary { .. } => {
                    Ok(ResponseData::Tracks(vec![synthetic_track(
                        "t1",
                        "Track Alpha",
                    )]))
                }
                ProtoCmd::GetQueueSlice { .. } => Ok(ResponseData::QueueSlice(QueueSlice {
                    revision: 1,
                    offset: 0,
                    total_len: 1,
                    entries: vec![QueueEntry {
                        index: 0,
                        layer: QueueLayer::Manual,
                        track: synthetic_track("t2", "Track Beta"),
                    }],
                })),
                ProtoCmd::GetSnapshot => Ok(ResponseData::Snapshot(Box::new(initial_snap.clone()))),
                _ => Ok(ResponseData::Ack),
            };

            write_frame(&mut stream, &ServerFrame::Response { id, seq, result })
                .await
                .unwrap();

            // After SearchLibrary, emit ClientResyncRequired to verify bridge requests GetSnapshot.
            if matches!(cmd, ProtoCmd::SearchLibrary { .. }) {
                seq += 1;
                write_frame(
                    &mut stream,
                    &ServerFrame::Event {
                        seq,
                        event: ProtoEvent::Notice {
                            level: NoticeLevel::Warning,
                            code: NoticeCode::ClientResyncRequired,
                            message: "lagged".to_owned(),
                            retry_after_secs: None,
                        },
                    },
                )
                .await
                .unwrap();
            }
        }
    });

    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let bridge = tokio::spawn(run_headless_bridge(endpoint, cmd_rx, ev_tx));

    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Auth(AuthStatus::Connected { .. }))
    })
    .await;

    // Exercise transport, load, volume error, devices, playlists, tracks, queue, and search.
    cmd_tx.send(Command::Player(PlayerCommand::Toggle)).unwrap();
    cmd_tx.send(Command::Player(PlayerCommand::Next)).unwrap();
    cmd_tx.send(Command::Player(PlayerCommand::Seek(15_000))).unwrap();
    cmd_tx.send(Command::Player(PlayerCommand::Volume(32_768))).unwrap();
    cmd_tx.send(Command::Player(PlayerCommand::Transfer)).unwrap();
    cmd_tx
        .send(Command::Player(PlayerCommand::Load(LoadSpec {
            context_uri: Some("spotify:playlist:pl_1".to_owned()),
            offset_uri: Some("spotify:track:t2".to_owned()),
            offset_index: Some(0),
            ..LoadSpec::default()
        })))
        .unwrap();
    cmd_tx.send(Command::Api(ApiRequest::Devices)).unwrap();
    cmd_tx
        .send(Command::Api(ApiRequest::MyPlaylists {
            offset: 0,
            generation: 1,
        }))
        .unwrap();
    cmd_tx
        .send(Command::Api(ApiRequest::PlaylistItems {
            id: "pl_1".to_owned(),
            offset: 0,
            generation: 1,
        }))
        .unwrap();
    cmd_tx
        .send(Command::Api(ApiRequest::Queue { seq: 1 }))
        .unwrap();
    cmd_tx
        .send(Command::Api(ApiRequest::Search {
            query: "Alpha".to_owned(),
            serial: 1,
        }))
        .unwrap();

    // Verify VOLUME_CONTROL_DISALLOW surfaced as Event::Error without dropping the session.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Error(msg) if msg.contains("VOLUME_CONTROL_DISALLOW"))
    })
    .await;
    // Verify Search response arrived and subsequent ClientResyncRequired triggered GetSnapshot.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Api(resp) if matches!(resp.as_ref(), ApiResponse::Search { serial: 1, result: Ok(_), .. }))
    })
    .await;

    // Wait briefly for the resync GetSnapshot request to land on the server.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if received_cmds
                .lock()
                .unwrap()
                .iter()
                .any(|c| matches!(c, ProtoCmd::GetSnapshot))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("bridge should request GetSnapshot on ClientResyncRequired");

    let recorded = received_cmds.lock().unwrap().clone();
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::TogglePlay)));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::Next)));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::Seek { position_ms: 15_000 })));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::ClaimLocal)));
    assert!(recorded.iter().any(|c| matches!(
        c,
        ProtoCmd::PlayContext {
            offset: Some(protocol::Offset::Uri(uri)),
            ..
        } if uri.as_str() == "spotify:track:t2"
    )));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::ListDevices)));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::ListPlaylists)));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::GetPlaylistTracks { .. })));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::GetQueueSlice { .. })));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::SearchLibrary { .. })));
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::GetSnapshot)));

    let _ = cmd_tx.send(Command::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(2), bridge).await;
    server.abort();
    let _ = std::fs::remove_file(sock_path);
}

#[tokio::test]
async fn bridge_sign_in_forwards_client_id_and_transitions_on_push_notice() {
    let (endpoint, sock_path) = temp_socket("signin");
    let mut listener = IpcListener::bind(&endpoint).unwrap();
    let mut initial_snap = synthetic_snapshot(false, "dev_phone", "Track Alpha");
    initial_snap.health.oauth_authenticated = false;
    initial_snap.playlist_count = 0;

    let server = tokio::spawn(async move {
        let mut stream = listener.accept().await.unwrap();
        let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
        let mut seq = 1u64;
        write_frame(
            &mut stream,
            &ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 4242,
                seq,
                snapshot: Box::new(initial_snap),
            },
        )
        .await
        .unwrap();

        while let Ok(Some(ClientFrame::Request { id, cmd })) =
            read_frame::<_, ClientFrame>(&mut stream).await
        {
            seq += 1;
            match cmd {
                ProtoCmd::StartOAuthLogin { client_id, .. } => {
                    assert_eq!(client_id.as_deref(), Some("gui-client-id"));
                    write_frame(
                        &mut stream,
                        &ServerFrame::Response {
                            id,
                            seq,
                            result: Ok(ResponseData::OAuthUrl {
                                url: "https://accounts.example.invalid/authorize".to_owned(),
                            }),
                        },
                    )
                    .await
                    .unwrap();
                    seq += 1;
                    write_frame(
                        &mut stream,
                        &ServerFrame::Event {
                            seq,
                            event: ProtoEvent::Notice {
                                level: NoticeLevel::Info,
                                code: NoticeCode::AuthRequired,
                                message: "Spotify OAuth authentication succeeded".to_owned(),
                                retry_after_secs: None,
                            },
                        },
                    )
                    .await
                    .unwrap();
                }
                _ => {
                    write_frame(
                        &mut stream,
                        &ServerFrame::Response {
                            id,
                            seq,
                            result: Ok(ResponseData::Ack),
                        },
                    )
                    .await
                    .unwrap();
                }
            }
        }
    });

    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let bridge = tokio::spawn(run_headless_bridge(endpoint, cmd_rx, ev_tx));

    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Auth(AuthStatus::SignedOut))
    })
    .await;

    cmd_tx
        .send(Command::SignIn {
            request: 1,
            config: spotifast::settings::ProxyConfig::default(),
            client_id: Some("gui-client-id".to_owned()),
        })
        .unwrap();

    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Auth(AuthStatus::Connected { .. }))
    })
    .await;

    let _ = cmd_tx.send(Command::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(2), bridge).await;
    server.abort();
    let _ = std::fs::remove_file(sock_path);
}

#[tokio::test]
async fn bridge_recovers_local_readiness_propagates_supports_volume_and_syncs_active_device() {
    let (endpoint, sock_path) = temp_socket("coldstart");
    let mut listener = IpcListener::bind(&endpoint).unwrap();
    let mut initial_snap = synthetic_snapshot(false, "dev_phone", "Track Alpha");
    initial_snap.health.soloist_connected = false;
    initial_snap.health.soloist_device_id = None;
    initial_snap.playback.active_device = Some(DeviceInfo {
        id: DeviceId::from("dev_phone"),
        name: "Synthetic Phone".to_owned(),
        device_type: "Smartphone".to_owned(),
        is_active: true,
        is_local: false,
        is_restricted: false,
        volume_pct: Some(50),
        supports_volume: Some(false),
    });
    let received_cmds = Arc::new(Mutex::new(Vec::<ProtoCmd>::new()));
    let received_srv = Arc::clone(&received_cmds);

    let server = tokio::spawn(async move {
        let mut stream = listener.accept().await.unwrap();
        let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
        let mut seq = 1u64;
        let ready_health = HealthTelemetry {
            soloist_connected: true,
            soloist_device_id: Some(DeviceId::from("dev_local")),
            ..initial_snap.health.clone()
        };
        write_frame(
            &mut stream,
            &ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 4242,
                seq,
                snapshot: Box::new(initial_snap),
            },
        )
        .await
        .unwrap();

        // Push HealthChanged asynchronously when Soloist finishes attaching.
        seq += 1;
        write_frame(
            &mut stream,
            &ServerFrame::Event {
                seq,
                event: ProtoEvent::HealthChanged(ready_health),
            },
        )
        .await
        .unwrap();

        while let Ok(Some(ClientFrame::Request { id, cmd })) =
            read_frame::<_, ClientFrame>(&mut stream).await
        {
            received_srv.lock().unwrap().push(cmd.clone());
            seq += 1;
            let result = match cmd {
                ProtoCmd::ListDevices => Ok(ResponseData::Devices(vec![
                    DeviceInfo {
                        id: DeviceId::from("dev_phone"),
                        name: "Synthetic Phone".to_owned(),
                        device_type: "Smartphone".to_owned(),
                        is_active: true,
                        is_local: false,
                        is_restricted: false,
                        volume_pct: Some(50),
                        supports_volume: Some(false),
                    },
                    DeviceInfo {
                        id: DeviceId::from("dev_local"),
                        name: "Smoothie".to_owned(),
                        device_type: "Computer".to_owned(),
                        is_active: false,
                        is_local: true,
                        is_restricted: false,
                        volume_pct: Some(50),
                        supports_volume: Some(true),
                    },
                ])),
                ProtoCmd::ListPlaylists => Ok(ResponseData::Playlists(Vec::new())),
                ProtoCmd::GetQueueSlice { .. } => Ok(ResponseData::QueueSlice(QueueSlice {
                    revision: 1,
                    offset: 0,
                    total_len: 0,
                    entries: Vec::new(),
                })),
                ProtoCmd::ClaimLocal => Ok(ResponseData::Ack),
                _ => Ok(ResponseData::Ack),
            };
            write_frame(&mut stream, &ServerFrame::Response { id, seq, result })
                .await
                .unwrap();

            if matches!(cmd, ProtoCmd::ClaimLocal) {
                seq += 1;
                write_frame(
                    &mut stream,
                    &ServerFrame::Event {
                        seq,
                        event: ProtoEvent::SyncStateChanged {
                            state: SyncState::LocalActive,
                            active_device_id: Some(DeviceId::from("dev_local")),
                            active_context_uri: None,
                        },
                    },
                )
                .await
                .unwrap();
            }
        }
    });

    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let bridge = tokio::spawn(run_headless_bridge(endpoint, cmd_rx, ev_tx));

    // 1. Startup playback state uses Welcome's pushed active_device with supports_volume=Some(false)
    //    without calling ListDevices.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(
            e,
            Event::Api(resp) if matches!(
                resp.as_ref(),
                ApiResponse::PlaybackState {
                    result: Ok(Some(pb)),
                    ..
                } if pb.device.as_ref().and_then(|d| d.supports_volume) == Some(false)
                    && pb.device.as_ref().map(|d| d.name.as_str()) == Some("Synthetic Phone")
            )
        )
    })
    .await;

    // 2. Pushed HealthChanged promotes LocalPlayback to Ready without any client probe.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Playback(LocalPlayback::Ready { device_id }) if device_id == "dev_local")
    })
    .await;

    // Verify startup only issued LocalOnly commands (zero Network or RouteDependent calls).
    {
        let startup_cmds = received_cmds.lock().unwrap();
        assert!(
            startup_cmds
                .iter()
                .all(|c| c.egress() == CommandEgress::LocalOnly),
            "startup should only send LocalOnly commands, got: {startup_cmds:?}"
        );
    }

    // 3. Explicit device picker fetch populates devices, then ClaimLocal syncs active flags.
    cmd_tx.send(Command::Api(ApiRequest::Devices)).unwrap();
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Api(resp) if matches!(resp.as_ref(), ApiResponse::Devices(Ok(d)) if d.len() == 2))
    })
    .await;

    cmd_tx
        .send(Command::Api(ApiRequest::Transfer {
            device_id: "dev_local".to_owned(),
            play: true,
        }))
        .unwrap();

    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(
            e,
            Event::Api(resp) if matches!(
                resp.as_ref(),
                ApiResponse::Devices(Ok(devs))
                    if devs.iter().any(|d| d.id.as_deref() == Some("dev_local") && d.is_active)
                        && devs.iter().any(|d| d.id.as_deref() == Some("dev_phone") && !d.is_active)
            )
        )
    })
    .await;

    // 4. Unhandled mutation requests emit explicit errors, and wired catalog requests forward to smoothied.
    cmd_tx
        .send(Command::Api(ApiRequest::CreatePlaylist {
            name: "New".to_owned(),
            public: false,
            description: String::new(),
        }))
        .unwrap();
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(
            e,
            Event::Api(resp) if matches!(resp.as_ref(), ApiResponse::PlaylistCreated(Err(_)))
        )
    })
    .await;

    cmd_tx
        .send(Command::Api(ApiRequest::Artist {
            id: "art_1".to_owned(),
        }))
        .unwrap();
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(
            e,
            Event::Api(resp) if matches!(resp.as_ref(), ApiResponse::Artist { id, .. } if id == "art_1")
        )
    })
    .await;

    let recorded = received_cmds.lock().unwrap().clone();
    assert!(recorded.iter().any(|c| matches!(c, ProtoCmd::ClaimLocal)));
    assert!(!recorded.iter().any(|c| matches!(c, ProtoCmd::TransferTo { .. })));

    let _ = cmd_tx.send(Command::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(2), bridge).await;
    server.abort();
    let _ = std::fs::remove_file(sock_path);
}

#[tokio::test]
async fn bridge_disconnect_resets_local_playback_and_reconnect_restores_session() {
    let (endpoint, sock_path) = temp_socket("reconnect");
    let mut listener = IpcListener::bind(&endpoint).unwrap();
    let initial_snap = synthetic_snapshot(true, "dev_local", "Track Alpha");

    let server = tokio::spawn(async move {
        // First connection: send Welcome, reply to startup hydration, then drop stream.
        {
            let mut stream = listener.accept().await.unwrap();
            let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
            let mut seq = 1u64;
            write_frame(
                &mut stream,
                &ServerFrame::Welcome {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_pid: 4242,
                    seq,
                    snapshot: Box::new(initial_snap.clone()),
                },
            )
            .await
            .unwrap();
            for _ in 0..2 {
                if let Ok(Some(ClientFrame::Request { id, cmd })) =
                    read_frame::<_, ClientFrame>(&mut stream).await
                {
                    seq += 1;
                    let result = match cmd {
                        ProtoCmd::ListDevices => Ok(ResponseData::Devices(Vec::new())),
                        ProtoCmd::ListPlaylists => Ok(ResponseData::Playlists(Vec::new())),
                        ProtoCmd::GetQueueSlice { .. } => {
                            Ok(ResponseData::QueueSlice(QueueSlice {
                                revision: 1,
                                offset: 0,
                                total_len: 0,
                                entries: Vec::new(),
                            }))
                        }
                        _ => Ok(ResponseData::Ack),
                    };
                    let _ =
                        write_frame(&mut stream, &ServerFrame::Response { id, seq, result }).await;
                }
            }
        }

        // Second connection after Command::Reconnect.
        let mut stream = listener.accept().await.unwrap();
        let _: ClientFrame = read_frame(&mut stream).await.unwrap().unwrap();
        let mut seq = 1u64;
        write_frame(
            &mut stream,
            &ServerFrame::Welcome {
                protocol_version: PROTOCOL_VERSION,
                daemon_pid: 4243,
                seq,
                snapshot: Box::new(initial_snap),
            },
        )
        .await
        .unwrap();
        while let Ok(Some(ClientFrame::Request { id, cmd })) =
            read_frame::<_, ClientFrame>(&mut stream).await
        {
            seq += 1;
            let result = match cmd {
                ProtoCmd::ListDevices => Ok(ResponseData::Devices(Vec::new())),
                ProtoCmd::ListPlaylists => Ok(ResponseData::Playlists(Vec::new())),
                ProtoCmd::GetQueueSlice { .. } => Ok(ResponseData::QueueSlice(QueueSlice {
                    revision: 1,
                    offset: 0,
                    total_len: 0,
                    entries: Vec::new(),
                })),
                _ => Ok(ResponseData::Ack),
            };
            let _ = write_frame(&mut stream, &ServerFrame::Response { id, seq, result }).await;
        }
    });

    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let bridge = tokio::spawn(run_headless_bridge(endpoint, cmd_rx, ev_tx));

    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Playback(LocalPlayback::Ready { .. }))
    })
    .await;

    // Server drops the first connection -> bridge emits LocalPlayback::Unavailable.
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Playback(LocalPlayback::Unavailable))
    })
    .await;

    // Reconnect restores the session and LocalPlayback::Ready.
    cmd_tx.send(Command::Reconnect).unwrap();
    wait_event(&ev_rx, Duration::from_secs(3), |e| {
        matches!(e, Event::Playback(LocalPlayback::Ready { .. }))
    })
    .await;

    let _ = cmd_tx.send(Command::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(2), bridge).await;
    server.abort();
    let _ = std::fs::remove_file(sock_path);
}
