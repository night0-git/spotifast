//! Bidirectional translation and full-duplex IPC worker connecting Spotifast's
//! `Backend` seam to `smoothied` over `crates/protocol`.

use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use protocol::{
    AlbumDetail, AlbumId, AlbumSummary, ArtistId, ArtistSummary, AudioQuality,
    CatalogSearchResults, ClientError, Command as ProtoCmd, CommandEgress, ConnectOptions,
    ContextUri, DaemonClient, DaemonHandle, DaemonSnapshot, DeviceId, DeviceInfo,
    Event as ProtoEvent, EventStream, HealthTelemetry, IpcError, LibrarySyncPhase, LyricsResult,
    NoticeCode, NoticeLevel, Offset, PlaybackState as ProtoPlayback, PlaybackStatus,
    PlaylistDetail, PlaylistId, PlaylistSummary, PositionAnchor, QueueSlice,
    RepeatMode as ProtoRepeat, ResponseData, SyncState, TopTimeRange, TrackSummary, TrackUri,
    UserProfile, default_endpoint,
};
use tokio::sync::mpsc;

use crate::api::models::{
    Album, Artist, ArtistRef, Context, CursorPage, Cursors, Device, ExternalIds, Image,
    LinkedTrack, Owner, Page, PlayHistory, PlayableItem, PlaybackState as UiPlaybackState,
    Playlist, PlaylistItem, Queue, SavedAlbum, SavedTrack, SearchResults, Track, TrackCount, User,
};
use crate::api::{ApiError, NetActivity, PlayRequest};
use crate::backend::{
    ApiRequest, ApiResponse, AuthStatus, AutostartRequest, Command, Event, LocalPlayback,
    PLAYLIST_PAGE_SIZE, RemoteAction, Waker, autostart,
};
use crate::images::ArtLoader;
use crate::lyrics::{Line as LyricLine, Lyrics as UiLyrics};
use crate::model::TopPeriod;
use crate::paths::AppDirs;
use crate::player::{LocalState, LocalTrack, Playback, PlayerCommand, RepeatMode};

const CLIENT_NAME: &str = "spotifast";
const QUEUE_SLICE_LIMIT: usize = 200;
const SEARCH_LIMIT: usize = 50;
const PLACEHOLDER_USER_ID: &str = "smoothie-user";

#[derive(Clone)]
struct Emitter {
    event_tx: std::sync::mpsc::Sender<Event>,
    waker: Option<Waker>,
    activity: Arc<NetActivity>,
}

impl Emitter {
    fn emit(&self, event: Event) {
        let _ = self.event_tx.send(event);
        if let Some(waker) = &self.waker {
            waker.wake();
        }
    }

    async fn request(
        &self,
        session: &DaemonHandle,
        cmd: ProtoCmd,
        local_active: bool,
    ) -> Result<(u64, ResponseData), ClientError> {
        let track_activity = match cmd.egress() {
            CommandEgress::LocalOnly => false,
            CommandEgress::RouteDependent => !local_active,
            CommandEgress::Network => true,
        };
        if track_activity {
            self.activity.begin();
        }
        let res = session.request(cmd).await;
        if track_activity {
            self.activity.end();
        }
        res
    }
}

enum WorkerInternal {
    DevicesLoaded {
        devices: Vec<Device>,
        local_device_id: Option<String>,
    },
    PlaylistsLoaded(Vec<Playlist>),
    SnapshotLoaded(Box<DaemonSnapshot>),
}

pub(crate) struct SmoothieWorker {
    dirs: AppDirs,
    activity: Arc<NetActivity>,
    event_tx: std::sync::mpsc::Sender<Event>,
    waker: Option<Waker>,
    endpoint_override: Option<protocol::Endpoint>,
    session: Option<DaemonHandle>,
    ipc_events: Option<EventStream>,
    internal_tx: mpsc::UnboundedSender<WorkerInternal>,
    internal_rx: mpsc::UnboundedReceiver<WorkerInternal>,
    last_playback: Option<ProtoPlayback>,
    last_sync: SyncState,
    last_health: Option<HealthTelemetry>,
    user_profile: Option<UserProfile>,
    local_ready: bool,
    local_device_id: Option<String>,
    last_queue_current: Option<TrackSummary>,
    last_devices: Vec<Device>,
    playlists_cache: Vec<Playlist>,
    playlists_loaded: bool,
    track_seq: u64,
    seek_seq: u64,
    last_track_uri: Option<String>,
    queue_seq: u64,
}

impl SmoothieWorker {
    pub(crate) fn new(
        dirs: AppDirs,
        _art: ArtLoader,
        activity: Arc<NetActivity>,
        event_tx: std::sync::mpsc::Sender<Event>,
        waker: Waker,
    ) -> Self {
        let (internal_tx, internal_rx) = mpsc::unbounded_channel();
        Self {
            dirs,
            activity,
            event_tx,
            waker: Some(waker),
            endpoint_override: None,
            session: None,
            ipc_events: None,
            internal_tx,
            internal_rx,
            last_playback: None,
            last_sync: SyncState::Detached,
            last_health: None,
            user_profile: None,
            local_ready: false,
            local_device_id: None,
            last_queue_current: None,
            last_devices: Vec::new(),
            playlists_cache: Vec::new(),
            playlists_loaded: false,
            track_seq: 0,
            seek_seq: 0,
            last_track_uri: None,
            queue_seq: 0,
        }
    }

    fn emitter(&self) -> Emitter {
        Emitter {
            event_tx: self.event_tx.clone(),
            waker: self.waker.clone(),
            activity: Arc::clone(&self.activity),
        }
    }

    fn emit(&self, event: Event) {
        let _ = self.event_tx.send(event);
        if let Some(waker) = &self.waker {
            waker.wake();
        }
    }

    pub(crate) async fn run(&mut self, mut command_rx: mpsc::UnboundedReceiver<Command>, connect_on_start: bool) {
        if connect_on_start {
            self.connect_daemon().await;
        }

        loop {
            if let Some(ipc_rx) = self.ipc_events.as_mut() {
                tokio::select! {
                    cmd = command_rx.recv() => {
                        match cmd {
                            Some(Command::Shutdown) | None => {
                                self.shutdown_daemon_if_owned().await;
                                break;
                            }
                            Some(cmd) => self.handle_command(cmd).await,
                        }
                    }
                    ev = ipc_rx.next() => {
                        match ev {
                            Some((_seq, event)) => self.handle_daemon_event(event).await,
                            None => {
                                self.session = None;
                                self.ipc_events = None;
                                self.local_ready = false;
                                self.local_device_id = None;
                                self.emit(Event::Playback(LocalPlayback::Unavailable));
                                self.emit(Event::Error("Lost connection to smoothied".to_owned()));
                            }
                        }
                    }
                    internal = self.internal_rx.recv() => {
                        if let Some(msg) = internal {
                            self.handle_internal(msg).await;
                        }
                    }
                }
            } else {
                tokio::select! {
                    cmd = command_rx.recv() => {
                        match cmd {
                            Some(Command::Shutdown) | None => {
                                self.shutdown_daemon_if_owned().await;
                                break;
                            }
                            Some(cmd) => self.handle_command(cmd).await,
                        }
                    }
                    internal = self.internal_rx.recv() => {
                        if let Some(msg) = internal {
                            self.handle_internal(msg).await;
                        }
                    }
                }
            }
        }
    }

    async fn handle_internal(&mut self, msg: WorkerInternal) {
        match msg {
            WorkerInternal::DevicesLoaded {
                devices,
                local_device_id,
            } => {
                if let Some(id) = local_device_id {
                    self.mark_local_ready(id);
                }
                self.last_devices = devices;
            }
            WorkerInternal::PlaylistsLoaded(playlists) => {
                self.playlists_cache = playlists;
                self.playlists_loaded = true;
            }
            WorkerInternal::SnapshotLoaded(snap) => {
                self.apply_snapshot(*snap).await;
            }
        }
    }

    async fn shutdown_daemon_if_owned(&self) {
        if self.endpoint_override.is_none()
            && let Some(session) = &self.session
        {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                session.request(ProtoCmd::ShutdownDaemon),
            )
            .await;
        }
    }

    async fn connect_daemon(&mut self) {
        self.emit(Event::Auth(AuthStatus::Connecting));
        let opts = match &self.endpoint_override {
            Some(ep) => ConnectOptions::new(ep.clone(), true, false, CLIENT_NAME),
            None => ConnectOptions::new(default_endpoint(), false, true, CLIENT_NAME),
        };
        match DaemonClient::connect_or_spawn(&opts).await {
            Ok(client) => {
                let (handle, event_stream) = client.split();
                let snapshot = handle.initial_snapshot().clone();
                self.session = Some(handle);
                self.ipc_events = Some(event_stream);
                self.apply_snapshot(snapshot).await;
            }
            Err(err) => {
                log::warn!("failed to connect to smoothied: {err}");
                self.emit(Event::Auth(AuthStatus::Failed(format!(
                    "Could not connect to smoothied: {err}"
                ))));
            }
        }
    }

    async fn ensure_session(&mut self) -> Option<DaemonHandle> {
        if self.session.is_none() {
            self.connect_daemon().await;
        }
        self.session.clone()
    }

    async fn apply_snapshot(&mut self, snapshot: DaemonSnapshot) {
        self.last_sync = snapshot.sync_state;
        self.last_playback = Some(snapshot.playback.clone());
        self.last_health = Some(snapshot.health.clone());
        self.last_queue_current = snapshot.queue.current.clone();
        self.activity
            .set_busy(snapshot.library_sync.phase == LibrarySyncPhase::Running);

        if let Some(profile) = snapshot.user_profile.clone() {
            self.user_profile = Some(profile);
        }

        if snapshot.health.oauth_authenticated || snapshot.playlist_count > 0 {
            let user = self
                .user_profile
                .as_ref()
                .map(user_profile_to_user)
                .unwrap_or_else(placeholder_user);
            let username = user
                .display_name
                .clone()
                .unwrap_or_else(|| user.id.clone());
            self.emit(Event::Auth(AuthStatus::Connected { username }));
            self.emit(Event::Api(Box::new(ApiResponse::Me(Ok(user)))));
        } else {
            self.emit(Event::Auth(AuthStatus::SignedOut));
        }

        self.emit_soloist_playback_status(&snapshot.health);
        self.emit_playback_update(&snapshot.playback, false);

        if let Some(session) = self.session.clone() {
            // Pull local SQLite/RAM projections only; device state arrives via daemon pushes.
            self.spawn_refresh_playlists(session.clone(), 0);
            // `seq == 0` marks an authoritative daemon push accepted directly by `App`.
            self.spawn_refresh_queue(session, 0);
        }
    }

    fn mark_local_ready(&mut self, device_id: String) {
        let changed =
            !self.local_ready || self.local_device_id.as_deref() != Some(device_id.as_str());
        self.local_ready = true;
        self.local_device_id = Some(device_id.clone());
        if let Some(health) = self.last_health.as_mut() {
            health.soloist_connected = true;
            health.soloist_device_id = Some(DeviceId::from(device_id.clone()));
        }
        if changed {
            self.emit(Event::Playback(LocalPlayback::Ready { device_id }));
        }
    }

    fn emit_soloist_playback_status(&mut self, health: &HealthTelemetry) {
        if health.soloist_connected {
            let device_id = health
                .soloist_device_id
                .as_ref()
                .map(|id| id.as_str().to_owned())
                .unwrap_or_else(|| "smoothie-local".to_owned());
            self.mark_local_ready(device_id);
        } else {
            self.local_ready = false;
            self.emit(Event::Playback(LocalPlayback::Connecting));
        }
    }

    fn sync_active_device_in_cache(&mut self, active_device_id: Option<&DeviceId>) {
        if self.last_devices.is_empty() {
            return;
        }
        let active_str = active_device_id.map(DeviceId::as_str);
        let mut changed = false;
        for dev in &mut self.last_devices {
            let should_be_active = active_str.is_some() && dev.id.as_deref() == active_str;
            if dev.is_active != should_be_active {
                dev.is_active = should_be_active;
                changed = true;
            }
        }
        if changed {
            self.emit(Event::Api(Box::new(ApiResponse::Devices(Ok(
                self.last_devices.clone(),
            )))));
        }
    }

    fn emit_playback_update(&mut self, pb: &ProtoPlayback, is_seek: bool) {
        let next_uri = pb.item.as_ref().map(|item| item.uri.as_str().to_owned());
        if next_uri != self.last_track_uri {
            self.track_seq = self.track_seq.saturating_add(1);
            self.last_track_uri = next_uri;
        }
        if is_seek {
            self.seek_seq = self.seek_seq.saturating_add(1);
        }
        let local = playback_state_to_local_state(pb, self.track_seq, self.seek_seq);
        self.emit(Event::Local(Box::new(local)));
        let remote = playback_state_to_remote_state(pb, &self.last_devices);
        self.emit(Event::Api(Box::new(ApiResponse::PlaybackState {
            seq: 0,
            result: Ok(Some(remote)),
        })));
    }

    async fn handle_daemon_event(&mut self, event: ProtoEvent) {
        match event {
            ProtoEvent::PlaybackChanged(pb) => {
                if pb.is_local_active
                    && let Some(id) = pb.active_device_id()
                {
                    self.mark_local_ready(id.as_str().to_owned());
                }
                self.sync_active_device_in_cache(pb.active_device_id());
                self.last_playback = Some((*pb).clone());
                self.emit_playback_update(&pb, false);
            }
            ProtoEvent::PositionCorrected(anchor) => {
                if let Some(mut pb) = self.last_playback.clone() {
                    pb.position = Some(anchor);
                    self.last_playback = Some(pb.clone());
                    self.emit_playback_update(&pb, true);
                }
            }
            ProtoEvent::SyncStateChanged {
                state,
                active_device_id,
                active_context_uri,
            } => {
                self.last_sync = state;
                if state == SyncState::LocalActive
                    && let Some(id) = &active_device_id
                {
                    self.mark_local_ready(id.as_str().to_owned());
                }
                self.sync_active_device_in_cache(active_device_id.as_ref());
                if let Some(mut pb) = self.last_playback.clone() {
                    pb.is_local_active = state == SyncState::LocalActive;
                    if pb.active_device_id() != active_device_id.as_ref() {
                        pb.active_device = active_device_id.map(|id| DeviceInfo {
                            id,
                            name: String::new(),
                            device_type: String::new(),
                            is_active: true,
                            is_local: state == SyncState::LocalActive,
                            is_restricted: false,
                            volume_pct: Some(pb.volume_pct),
                            supports_volume: if state == SyncState::LocalActive {
                                Some(true)
                            } else {
                                None
                            },
                        });
                    }
                    pb.context_uri = active_context_uri;
                    self.last_playback = Some(pb.clone());
                    self.emit_playback_update(&pb, false);
                }
            }
            ProtoEvent::QueueChanged(summary) => {
                self.last_queue_current = summary.current;
                if let Some(session) = self.session.clone() {
                    self.spawn_refresh_queue(session, 0);
                }
            }
            ProtoEvent::LibrarySyncProgress(state) => {
                self.activity
                    .set_busy(state.phase == LibrarySyncPhase::Running);
            }
            ProtoEvent::PlaylistsUpdated { .. } => {
                if let Some(session) = self.session.clone() {
                    self.spawn_refresh_playlists(session, 0);
                }
            }
            ProtoEvent::HealthChanged(health) => {
                self.last_health = Some(health.clone());
                self.emit_soloist_playback_status(&health);
            }
            ProtoEvent::UserProfileUpdated(profile) => {
                let user = user_profile_to_user(&profile);
                let username = user
                    .display_name
                    .clone()
                    .unwrap_or_else(|| user.id.clone());
                self.user_profile = Some(profile);
                self.emit(Event::Auth(AuthStatus::Connected { username }));
                self.emit(Event::Api(Box::new(ApiResponse::Me(Ok(user)))));
            }
            ProtoEvent::Notice {
                level,
                code,
                message,
                ..
            } => {
                if code == NoticeCode::ClientResyncRequired {
                    if let Some(session) = self.session.clone() {
                        let internal_tx = self.internal_tx.clone();
                        tokio::spawn(async move {
                            if let Ok((_, ResponseData::Snapshot(snap))) =
                                session.request(ProtoCmd::GetSnapshot).await
                            {
                                let _ = internal_tx.send(WorkerInternal::SnapshotLoaded(snap));
                            }
                        });
                    }
                    return;
                }
                if code == NoticeCode::AuthRequired && level == NoticeLevel::Info {
                    self.emit(Event::Auth(AuthStatus::Connected {
                        username: PLACEHOLDER_USER_ID.to_owned(),
                    }));
                    self.emit(Event::Api(Box::new(ApiResponse::Me(Ok(
                        placeholder_user(),
                    )))));
                    return;
                }
                if code == NoticeCode::AuthRequired && level == NoticeLevel::Error {
                    self.emit(Event::Auth(AuthStatus::Failed(message.clone())));
                }
                if matches!(level, NoticeLevel::Warning | NoticeLevel::Error) {
                    self.emit(Event::Error(message));
                }
            }
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::SignIn { client_id, .. } => self.handle_sign_in(client_id).await,
            Command::CancelSignIn => {
                self.emit(Event::Auth(AuthStatus::SignedOut));
            }
            Command::SignOut => {
                self.emit(Event::Auth(AuthStatus::SignedOut));
            }
            Command::Player(player_cmd) => self.handle_player_command(player_cmd).await,
            Command::Api(req) => self.handle_api_request(req).await,
            Command::OpenThemesFolder => {
                let dir = self.dirs.config.join("themes");
                let _ = std::fs::create_dir_all(&dir);
                let _ = open::that(&dir);
            }
            Command::Autostart(request) => {
                let result = tokio::task::spawn_blocking(move || {
                    let registration = autostart();
                    match request {
                        AutostartRequest::Read => Ok(registration.state()),
                        AutostartRequest::Set(mode) => registration
                            .set(mode)
                            .map_err(|err| err.to_string()),
                    }
                })
                .await
                .unwrap_or_else(|err| Err(err.to_string()));
                self.emit(Event::Autostart { request, result });
            }
            Command::ClearAudioCache => {
                let dir = self.dirs.audio_cache_dir();
                let result = tokio::task::spawn_blocking(move || crate::storage::clear_audio(&dir))
                    .await
                    .unwrap_or_else(|err| {
                        Err(crate::storage::ClearAudioError::Failed(err.to_string()))
                    });
                self.emit(Event::AudioCacheCleared(result));
            }
            Command::ListOutputDevices => {
                self.emit(Event::OutputDevices(Ok(Vec::new())));
            }
            Command::DiscoverReceivers => {
                self.emit(Event::Receivers(Vec::new()));
            }
            Command::Accent { url } => {
                self.emit(Event::Accent {
                    url,
                    palette: Ok(Vec::new()),
                });
            }
            Command::Soloist { prefs, .. } => {
                if let Some(session) = self.session.clone() {
                    let emitter = self.emitter();
                    let local_active = self.last_sync == SyncState::LocalActive;
                    tokio::spawn(async move {
                        let current = match emitter
                            .request(&session, ProtoCmd::GetPlaybackSettings, local_active)
                            .await
                        {
                            Ok((_, ResponseData::PlaybackSettings(s))) => s,
                            _ => protocol::PlaybackSettings::default(),
                        };
                        let quality = match prefs.quality {
                            Some(2) => AudioQuality::Normal,
                            Some(3) => AudioQuality::High,
                            Some(4) => AudioQuality::VeryHigh,
                            Some(5) => AudioQuality::Lossless,
                            _ => AudioQuality::Auto,
                        };
                        let updated = protocol::PlaybackSettings {
                            quality,
                            normalize: prefs.normalize,
                            ..current
                        };
                        let _ = emitter
                            .request(
                                &session,
                                ProtoCmd::SetPlaybackSettings { settings: updated },
                                local_active,
                            )
                            .await;
                    });
                }
            }
            Command::Lyrics(req) => {
                if let Some(session) = self.ensure_session().await {
                    let emitter = self.emitter();
                    let local_active = self.last_sync == SyncState::LocalActive;
                    tokio::spawn(async move {
                        let album = (!req.query.album.trim().is_empty())
                            .then(|| req.query.album.clone());
                        let duration_ms =
                            (req.query.duration_ms > 0).then(|| u64::from(req.query.duration_ms));
                        let res = emitter
                            .request(
                                &session,
                                ProtoCmd::GetLyrics {
                                    track_uri: TrackUri::from(req.uri.clone()),
                                    title: req.query.title,
                                    artist: req.query.artist,
                                    album,
                                    duration_ms,
                                    force_refresh: false,
                                },
                                local_active,
                            )
                            .await;
                        let mapped = match res {
                            Ok((_, ResponseData::Lyrics(opt))) => {
                                Ok(opt.map(lyrics_result_to_ui_lyrics))
                            }
                            Ok(_) => Ok(None),
                            Err(err) => Err(err.to_string()),
                        };
                        emitter.emit(Event::Lyrics {
                            uri: req.uri,
                            result: mapped,
                        });
                    });
                } else {
                    self.emit(Event::Lyrics {
                        uri: req.uri,
                        result: Ok(None),
                    });
                }
            }
            Command::Rootlist => {
                self.emit(Event::Rootlist {
                    result: Ok(crate::player::Rootlist::default()),
                });
            }
            Command::LoadPlaylistCache { id, generation } => {
                self.emit(Event::PlaylistCache {
                    account_id: PLACEHOLDER_USER_ID.to_owned(),
                    id,
                    generation,
                    cache: None,
                });
            }
            Command::LoadLikedSongsCache { generation } => {
                self.emit(Event::LikedSongsCache {
                    account_id: PLACEHOLDER_USER_ID.to_owned(),
                    generation,
                    cache: None,
                });
            }
            Command::LoadAccountCaches { generation } => {
                self.emit(Event::AccountCaches {
                    account_id: PLACEHOLDER_USER_ID.to_owned(),
                    generation,
                    playlists: None,
                    home: None,
                });
            }
            Command::FriendActivity(generation) => {
                self.emit(Event::FriendActivity {
                    generation,
                    result: Ok(Vec::new()),
                });
            }
            Command::PlayCounts { uri, generation } => {
                self.emit(Event::PlayCounts {
                    uri,
                    generation,
                    result: Ok(crate::session_reads::PageMetadata::default()),
                });
            }
            Command::Radio { seed, generation } => {
                self.emit(Event::Radio {
                    seed,
                    generation,
                    result: Ok(Vec::new()),
                });
            }
            Command::RestartEngine(config) => {
                if let Some(session) = self.ensure_session().await {
                    let emitter = self.emitter();
                    let local_active = self.last_sync == SyncState::LocalActive;
                    tokio::spawn(async move {
                        let current = match emitter
                            .request(&session, ProtoCmd::GetPlaybackSettings, local_active)
                            .await
                        {
                            Ok((_, ResponseData::PlaybackSettings(s))) => s,
                            _ => protocol::PlaybackSettings::default(),
                        };
                        let quality = match config.bitrate_kbps {
                            96 => AudioQuality::Normal,
                            160 => AudioQuality::High,
                            320 => AudioQuality::VeryHigh,
                            _ => current.quality,
                        };
                        let cache_size_mb = config
                            .audio_cache_limit
                            .map(|bytes| (bytes / (1024 * 1024)).clamp(64, u32::MAX as u64) as u32)
                            .unwrap_or(current.cache_size_mb);
                        let updated = protocol::PlaybackSettings {
                            quality,
                            normalize: config.normalisation,
                            audio_device: config.audio_device,
                            initial_volume: u16_volume_to_pct(config.initial_volume),
                            cache_size_mb,
                        };
                        let _ = emitter
                            .request(
                                &session,
                                ProtoCmd::SetPlaybackSettings { settings: updated },
                                local_active,
                            )
                            .await;
                        let _ = emitter
                            .request(&session, ProtoCmd::ReconcileNow, local_active)
                            .await;
                    });
                }
            }
            Command::Reconnect => {
                self.session = None;
                self.ipc_events = None;
                self.local_ready = false;
                self.connect_daemon().await;
                if let Some(session) = self.session.clone() {
                    let emitter = self.emitter();
                    let local_active = self.last_sync == SyncState::LocalActive;
                    tokio::spawn(async move {
                        let _ = emitter
                            .request(&session, ProtoCmd::ReconcileNow, local_active)
                            .await;
                        let _ = emitter
                            .request(
                                &session,
                                ProtoCmd::TriggerLibrarySync { force_full: false },
                                local_active,
                            )
                            .await;
                    });
                }
            }
            Command::Shutdown => {}
            _ => {}
        }
    }

    async fn handle_sign_in(&mut self, client_id: Option<String>) {
        let Some(session) = self.ensure_session().await else {
            return;
        };
        let emitter = self.emitter();
        let open_browser = self.endpoint_override.is_none();
        tokio::spawn(async move {
            match session
                .request(ProtoCmd::StartOAuthLogin {
                    client_id,
                    redirect_uri: None,
                })
                .await
            {
                Ok((_, ResponseData::OAuthUrl { url })) => {
                    if open_browser {
                        let _ = open::that(&url);
                    }
                    emitter.emit(Event::Auth(AuthStatus::WaitingForBrowser { url }));
                }
                Ok(_) => {
                    emitter.emit(Event::Auth(AuthStatus::Connected {
                        username: PLACEHOLDER_USER_ID.to_owned(),
                    }));
                    emitter.emit(Event::Api(Box::new(ApiResponse::Me(Ok(
                        placeholder_user(),
                    )))));
                }
                Err(err) => {
                    emitter.emit(Event::Auth(AuthStatus::Failed(err.to_string())));
                }
            }
        });
    }

    async fn handle_player_command(&mut self, cmd: PlayerCommand) {
        let Some(session) = self.ensure_session().await else {
            return;
        };
        let proto = match cmd {
            PlayerCommand::Toggle => ProtoCmd::TogglePlay,
            PlayerCommand::Next => ProtoCmd::Next,
            PlayerCommand::Previous => ProtoCmd::Prev,
            PlayerCommand::ClearQueue => ProtoCmd::QueueClearExternal,
            PlayerCommand::AddToQueue(uri) => ProtoCmd::QueueAppend {
                uris: vec![TrackUri::from(uri)],
            },
            PlayerCommand::RemoveNextTrack { index, .. } => ProtoCmd::QueueRemove {
                indices: vec![index],
            },
            PlayerCommand::Seek(ms) => ProtoCmd::Seek {
                position_ms: u64::from(ms),
            },
            PlayerCommand::Volume(v) => ProtoCmd::SetVolume {
                pct: u16_volume_to_pct(v),
            },
            PlayerCommand::VolumePreview(_) => return,
            PlayerCommand::Shuffle(enabled) => ProtoCmd::SetShuffle { enabled },
            PlayerCommand::Repeat(mode) => ProtoCmd::SetRepeat {
                mode: repeat_to_protocol(mode),
            },
            PlayerCommand::Transfer => ProtoCmd::ClaimLocal,
            PlayerCommand::Load(spec) => {
                if let Some(ctx) = spec.context_uri {
                    let offset = spec
                        .offset_uri
                        .map(|uri| Offset::Uri(TrackUri::from(uri)))
                        .or_else(|| spec.offset_index.map(|i| Offset::Position(i as usize)));
                    ProtoCmd::PlayContext {
                        context_uri: ContextUri::from(ctx),
                        offset,
                        position_ms: u64::from(spec.position_ms),
                        resume_saved: false,
                        apply_saved_prefs: true,
                    }
                } else if !spec.uris.is_empty() {
                    ProtoCmd::PlayTracks {
                        uris: spec.uris.into_iter().map(TrackUri::from).collect(),
                        offset: spec.offset_index.unwrap_or(0) as usize,
                        position_ms: u64::from(spec.position_ms),
                    }
                } else {
                    return;
                }
            }
        };

        let emitter = self.emitter();
        let local_active = self.last_sync == SyncState::LocalActive;
        tokio::spawn(async move {
            if let Err(err) = emitter.request(&session, proto, local_active).await {
                emitter.emit(Event::Error(format!("Playback command failed: {err}")));
            }
        });
    }

    async fn handle_api_request(&mut self, req: ApiRequest) {
        let Some(session) = self.ensure_session().await else {
            return;
        };

        let emitter = self.emitter();
        let local_active = self.last_sync == SyncState::LocalActive;

        match req {
            ApiRequest::Me => {
                if let Some(profile) = &self.user_profile {
                    self.emit(Event::Api(Box::new(ApiResponse::Me(Ok(
                        user_profile_to_user(profile),
                    )))));
                } else {
                    tokio::spawn(async move {
                        let res = emitter
                            .request(
                                &session,
                                ProtoCmd::GetUserProfile {
                                    force_refresh: false,
                                },
                                local_active,
                            )
                            .await;
                        let mapped = match res {
                            Ok((_, ResponseData::UserProfile(Some(p)))) => {
                                Ok(user_profile_to_user(&p))
                            }
                            Ok(_) => Ok(placeholder_user()),
                            Err(err) => Err(client_error_to_api_error(&err)),
                        };
                        emitter.emit(Event::Api(Box::new(ApiResponse::Me(mapped))));
                    });
                }
            }
            ApiRequest::Devices => {
                self.spawn_refresh_devices(session);
            }
            ApiRequest::PlaybackState { seq } => {
                // Serve from the daemon-pushed snapshot rather than triggering extra Web API polls.
                let remote = self
                    .last_playback
                    .as_ref()
                    .map(|pb| playback_state_to_remote_state(pb, &self.last_devices));
                self.emit(Event::Api(Box::new(ApiResponse::PlaybackState {
                    seq,
                    result: Ok(remote),
                })));
            }
            ApiRequest::Queue { seq } => {
                self.queue_seq = seq;
                self.spawn_refresh_queue(session, seq);
            }
            ApiRequest::MyPlaylists { offset, generation } => {
                if offset == 0 {
                    self.spawn_refresh_playlists(session.clone(), generation);
                    if self.playlists_loaded {
                        tokio::spawn(async move {
                            let _ = emitter
                                .request(
                                    &session,
                                    ProtoCmd::TriggerLibrarySync { force_full: false },
                                    local_active,
                                )
                                .await;
                        });
                    }
                } else {
                    self.emit(Event::Api(Box::new(ApiResponse::MyPlaylists {
                        offset,
                        generation,
                        result: Ok(Page {
                            items: Vec::new(),
                            total: self.playlists_cache.len() as u32,
                            limit: 0,
                            offset,
                            next: None,
                        }),
                    })));
                }
            }
            ApiRequest::Playlist { id, generation } => {
                if let Some(local) = self.playlists_cache.iter().find(|p| p.id == id).cloned() {
                    self.emit(Event::Api(Box::new(ApiResponse::Playlist {
                        id,
                        generation,
                        result: Ok(local),
                    })));
                } else {
                    let internal_tx = self.internal_tx.clone();
                    tokio::spawn(async move {
                        if let Ok((_, ResponseData::Playlists(list))) =
                            session.request(ProtoCmd::ListPlaylists).await
                        {
                            let converted: Vec<Playlist> =
                                list.iter().map(playlist_summary_to_playlist).collect();
                            let found = converted.iter().find(|p| p.id == id).cloned();
                            let _ = internal_tx.send(WorkerInternal::PlaylistsLoaded(converted));
                            if let Some(local) = found {
                                emitter.emit(Event::Api(Box::new(ApiResponse::Playlist {
                                    id,
                                    generation,
                                    result: Ok(local),
                                })));
                                return;
                            }
                        }
                        let res = emitter
                            .request(
                                &session,
                                ProtoCmd::GetExternalPlaylist {
                                    playlist_id: PlaylistId::from(id.clone()),
                                },
                                local_active,
                            )
                            .await;
                        let mapped = match res {
                            Ok((_, ResponseData::PlaylistDetail(detail))) => {
                                Ok(playlist_detail_to_playlist(&detail))
                            }
                            Ok(_) => Err(ApiError::Status {
                                status: 404,
                                message: format!("Playlist {id} not found"),
                            }),
                            Err(err) => Err(client_error_to_api_error(&err)),
                        };
                        emitter.emit(Event::Api(Box::new(ApiResponse::Playlist {
                            id,
                            generation,
                            result: mapped,
                        })));
                    });
                }
            }
            ApiRequest::PlaylistItems {
                id,
                offset,
                generation,
            } => {
                let in_local = self.playlists_cache.iter().any(|p| p.id == id);
                if in_local {
                    tokio::spawn(async move {
                        let result = fetch_playlist_items(&session, &id, offset).await;
                        emitter.emit(Event::Api(Box::new(ApiResponse::PlaylistItems {
                            id,
                            offset,
                            generation,
                            result,
                        })));
                    });
                } else {
                    tokio::spawn(async move {
                        let res = emitter
                            .request(
                                &session,
                                ProtoCmd::GetExternalPlaylist {
                                    playlist_id: PlaylistId::from(id.clone()),
                                },
                                local_active,
                            )
                            .await;
                        let mapped = match res {
                            Ok((_, ResponseData::PlaylistDetail(detail))) => {
                                Ok(tracks_to_playlist_page(&detail.tracks, offset))
                            }
                            Ok(_) => Ok(Page::default()),
                            Err(err) => Err(client_error_to_api_error(&err)),
                        };
                        emitter.emit(Event::Api(Box::new(ApiResponse::PlaylistItems {
                            id,
                            offset,
                            generation,
                            result: mapped,
                        })));
                    });
                }
            }
            ApiRequest::PlaylistSample {
                id,
                offset,
                generation,
            } => {
                tokio::spawn(async move {
                    let result = fetch_playlist_items(&session, &id, offset).await;
                    emitter.emit(Event::Api(Box::new(ApiResponse::PlaylistSample {
                        id,
                        generation,
                        result,
                    })));
                });
            }
            ApiRequest::Search { query, serial } | ApiRequest::SearchCatalogue { query, serial } => {
                tokio::spawn(async move {
                    let catalog_res = emitter
                        .request(
                            &session,
                            ProtoCmd::SearchCatalog {
                                query: query.clone(),
                                limit: 10,
                            },
                            local_active,
                        )
                        .await;
                    let result = match catalog_res {
                        Ok((_, ResponseData::CatalogSearch(res))) => {
                            Ok(catalog_search_to_results(&res))
                        }
                        _ => {
                            // Fall back to instant offline SQLite FTS5 search if catalog search is
                            // unavailable or offline.
                            match session
                                .request(ProtoCmd::SearchLibrary {
                                    query: query.clone(),
                                    limit: SEARCH_LIMIT,
                                })
                                .await
                            {
                                Ok((_, ResponseData::Tracks(tracks))) => {
                                    let converted: Vec<Track> =
                                        tracks.iter().map(track_summary_to_track).collect();
                                    Ok(SearchResults {
                                        tracks: Some(Page::whole(converted)),
                                        ..SearchResults::default()
                                    })
                                }
                                Ok(_) => Ok(SearchResults::default()),
                                Err(err) => Err(client_error_to_api_error(&err)),
                            }
                        }
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Search {
                        query,
                        serial,
                        result,
                    })));
                });
            }
            ApiRequest::Transfer { device_id, .. } => {
                let is_local = self.local_device_id.as_deref() == Some(device_id.as_str())
                    || self
                        .last_health
                        .as_ref()
                        .and_then(|h| h.soloist_device_id.as_ref())
                        .is_some_and(|local_id| local_id.as_str() == device_id);
                let cmd = if is_local {
                    ProtoCmd::ClaimLocal
                } else {
                    ProtoCmd::TransferTo {
                        device_id: DeviceId::from(device_id.clone()),
                        handoff_queue: true,
                    }
                };
                tokio::spawn(async move {
                    let result = emitter
                        .request(&session, cmd, local_active)
                        .await
                        .map(|_| ())
                        .map_err(|err| client_error_to_api_error(&err));
                    emitter.emit(Event::Api(Box::new(ApiResponse::Transferred {
                        device_id,
                        result,
                    })));
                });
            }
            ApiRequest::Remote {
                action,
                play,
                position_ms,
                percent,
                flag,
                repeat,
                ..
            } => {
                let cmd = match action {
                    RemoteAction::Play => match play {
                        Some(req) => play_request_to_proto(req),
                        None => Some(ProtoCmd::Resume),
                    },
                    RemoteAction::Pause => Some(ProtoCmd::Pause),
                    RemoteAction::Next => Some(ProtoCmd::Next),
                    RemoteAction::Previous => Some(ProtoCmd::Prev),
                    RemoteAction::Seek => Some(ProtoCmd::Seek {
                        position_ms: u64::from(position_ms),
                    }),
                    RemoteAction::Volume { .. } => Some(ProtoCmd::SetVolume { pct: percent }),
                    RemoteAction::Shuffle => Some(ProtoCmd::SetShuffle { enabled: flag }),
                    RemoteAction::Repeat => Some(ProtoCmd::SetRepeat {
                        mode: repeat_to_protocol(RepeatMode::from_api(&repeat)),
                    }),
                };
                tokio::spawn(async move {
                    let result = if let Some(cmd) = cmd {
                        emitter
                            .request(&session, cmd, local_active)
                            .await
                            .map(|_| ())
                            .map_err(|err| client_error_to_api_error(&err))
                    } else {
                        Ok(())
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Remote { action, result })));
                });
            }
            ApiRequest::ShufflePlay { play, .. } => {
                let play_cmd = play_request_to_proto(play);
                tokio::spawn(async move {
                    let _ = emitter
                        .request(&session, ProtoCmd::SetShuffle { enabled: true }, local_active)
                        .await;
                    let result = if let Some(cmd) = play_cmd {
                        emitter
                            .request(&session, cmd, local_active)
                            .await
                            .map(|_| ())
                            .map_err(|err| client_error_to_api_error(&err))
                    } else {
                        Ok(())
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Remote {
                        action: RemoteAction::Play,
                        result,
                    })));
                });
            }
            ApiRequest::AddToQueue { uri, label, .. } => {
                tokio::spawn(async move {
                    let result = session
                        .request(ProtoCmd::QueueAppend {
                            uris: vec![TrackUri::from(uri)],
                        })
                        .await
                        .map(|_| ())
                        .map_err(|err| client_error_to_api_error(&err));
                    emitter.emit(Event::Api(Box::new(ApiResponse::QueueAdded {
                        label,
                        result,
                    })));
                });
            }
            ApiRequest::AddManyToQueue { request, uris, .. } => {
                let added = uris.len();
                tokio::spawn(async move {
                    let result = session
                        .request(ProtoCmd::QueueAppend {
                            uris: uris.into_iter().map(TrackUri::from).collect(),
                        })
                        .await
                        .map(|_| ())
                        .map_err(|err| client_error_to_api_error(&err));
                    emitter.emit(Event::Api(Box::new(ApiResponse::QueueBatchAdded {
                        request,
                        added,
                        result,
                    })));
                });
            }
            ApiRequest::CreatePlaylist { .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::PlaylistCreated(Err(
                    unsupported_api_error("Creating playlists is not yet supported by smoothied"),
                )))));
            }
            ApiRequest::RecentlyPlayed {
                who,
                generation,
                limit,
                ..
            } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetRecentlyPlayed {
                                limit: limit.clamp(1, 50) as usize,
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::Tracks(tracks))) => {
                            let items: Vec<PlayHistory> = tracks
                                .iter()
                                .map(|t| PlayHistory {
                                    track: track_summary_to_track(t),
                                    played_at: None,
                                    context: None,
                                })
                                .collect();
                            Ok(CursorPage {
                                total: Some(items.len() as u32),
                                items,
                                next: None,
                                cursors: None,
                            })
                        }
                        Ok(_) => Ok(CursorPage::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::RecentlyPlayed {
                        who,
                        generation,
                        limit,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::TopTracks {
                period,
                offset,
                full,
                generation,
            } => {
                tokio::spawn(async move {
                    let limit = if full { 50 } else { 20 };
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetTopTracks {
                                time_range: top_period_to_time_range(period),
                                limit,
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::Tracks(tracks))) => {
                            let converted: Vec<Track> =
                                tracks.iter().map(track_summary_to_track).collect();
                            Ok(Page::whole(converted))
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::TopTracks {
                        period,
                        offset,
                        full,
                        generation,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::TopArtists { generation } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetTopArtists {
                                time_range: TopTimeRange::MediumTerm,
                                limit: 20,
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::Artists(artists))) => {
                            Ok(artists.iter().map(artist_summary_to_artist).collect())
                        }
                        Ok(_) => Ok(Vec::new()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::TopArtists {
                        generation,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::Recommendations { generation, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::Recommendations {
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::MadeForYou { generation, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::MadeForYou {
                    generation,
                    personalized: false,
                    result: Ok(Vec::new()),
                    top_mixes: Ok(Vec::new()),
                })));
            }
            ApiRequest::NewReleases { generation } => {
                self.emit(Event::Api(Box::new(ApiResponse::NewReleases {
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::NewReleaseTracks { generation, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::NewReleaseTracks {
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::HiddenSongs { generation } => {
                self.emit(Event::Api(Box::new(ApiResponse::HiddenSongs {
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::SavedTracks { offset, generation } => {
                let account_id = self
                    .user_profile
                    .as_ref()
                    .map(|p| p.id.clone())
                    .or_else(|| Some(PLACEHOLDER_USER_ID.to_owned()));
                tokio::spawn(async move {
                    let res = session.request(ProtoCmd::GetLikedTracks).await;
                    let mapped = match res {
                        Ok((_, ResponseData::Tracks(tracks))) => {
                            let total = tracks.len() as u32;
                            let start = (offset as usize).min(tracks.len());
                            let end = (start + PLAYLIST_PAGE_SIZE as usize).min(tracks.len());
                            let items: Vec<SavedTrack> = tracks[start..end]
                                .iter()
                                .map(|t| SavedTrack {
                                    added_at: None,
                                    track: track_summary_to_track(t),
                                })
                                .collect();
                            let next = (end < tracks.len()).then(|| format!("local:{end}"));
                            Ok(Page {
                                items,
                                total,
                                limit: PLAYLIST_PAGE_SIZE,
                                offset,
                                next,
                            })
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::SavedTracks {
                        offset,
                        generation,
                        account_id,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::SavedAlbums { offset } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetSavedAlbums {
                                limit: 20,
                                offset: offset as usize,
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::Albums(albums))) => {
                            let items: Vec<SavedAlbum> = albums
                                .iter()
                                .map(|a| SavedAlbum {
                                    added_at: None,
                                    album: album_summary_to_album(a),
                                })
                                .collect();
                            let total = offset + items.len() as u32;
                            Ok(Page {
                                items,
                                total,
                                limit: 20,
                                offset,
                                next: None,
                            })
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::SavedAlbums {
                        offset,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::FollowedArtists { after } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetFollowedArtists {
                                limit: 20,
                                after: after.clone(),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::FollowedArtists(page))) => {
                            let items: Vec<Artist> =
                                page.artists.iter().map(artist_summary_to_artist).collect();
                            let next = page.next_cursor.clone();
                            Ok(CursorPage {
                                total: Some(items.len() as u32),
                                items,
                                next: next.clone(),
                                cursors: next.map(|c| Cursors {
                                    after: Some(c),
                                    before: None,
                                }),
                            })
                        }
                        Ok(_) => Ok(CursorPage::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::FollowedArtists {
                        after,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::SavedShows { offset } => {
                self.emit(Event::Api(Box::new(ApiResponse::SavedShows {
                    offset,
                    result: Ok(Page::default()),
                })));
            }
            ApiRequest::SavedEpisodes { offset } => {
                self.emit(Event::Api(Box::new(ApiResponse::SavedEpisodes {
                    offset,
                    result: Ok(Page::default()),
                })));
            }
            ApiRequest::Contains { uris } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::CheckLibraryContains { uris: uris.clone() },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::LibraryContains(flags))) => Ok(flags),
                        Ok(_) => Ok(vec![false; uris.len()]),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Contains {
                        uris,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::HomeEpisodes { generation, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::HomeEpisodes {
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::SearchPlaylists { query, serial } => {
                let q = query.to_lowercase();
                let items: Vec<Playlist> = self
                    .playlists_cache
                    .iter()
                    .filter(|p| p.name.to_lowercase().contains(&q))
                    .cloned()
                    .collect();
                self.emit(Event::Api(Box::new(ApiResponse::SearchPlaylists {
                    query,
                    serial,
                    result: Ok(Page::whole(items)),
                })));
            }
            ApiRequest::SetHiddenInPlaylist {
                playlist_uri,
                track_uri,
                hidden,
            } => {
                self.emit(Event::Api(Box::new(ApiResponse::HiddenInPlaylistSet {
                    playlist_uri,
                    track_uri,
                    hidden,
                    result: Err(unsupported_api_error(
                        "Hiding tracks is not yet supported by smoothied",
                    )),
                })));
            }
            ApiRequest::UploadPlaylistCover {
                id,
                request,
                previous_urls,
                cover,
            } => {
                self.emit(Event::Api(Box::new(ApiResponse::PlaylistCoverUploaded {
                    id,
                    request,
                    previous_urls,
                    cover,
                    result: Err(unsupported_api_error(
                        "Uploading playlist covers is not yet supported by smoothied",
                    )),
                })));
            }
            ApiRequest::UpdatePlaylist {
                id,
                name,
                description,
                public,
            } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::UpdatePlaylistDetails {
                                playlist_id: PlaylistId::from(id.clone()),
                                name,
                                description,
                                public,
                            },
                            local_active,
                        )
                        .await
                        .map(|_| ())
                        .map_err(|err| client_error_to_api_error(&err));
                    emitter.emit(Event::Api(Box::new(ApiResponse::PlaylistUpdated {
                        id,
                        result: res,
                    })));
                });
            }
            ApiRequest::CheckPlaylistDuplicates {
                playlist_id,
                playlist_name,
                items,
                position,
            } => {
                self.emit(Event::Api(Box::new(
                    ApiResponse::PlaylistDuplicatesChecked {
                        playlist_id,
                        playlist_name,
                        items,
                        position,
                        result: Ok(Vec::new()),
                    },
                )));
            }
            ApiRequest::AddToPlaylist { playlist_id, .. }
            | ApiRequest::RemoveFromPlaylist { playlist_id, .. }
            | ApiRequest::ReorderPlaylist { playlist_id, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::PlaylistItemsChanged {
                    id: playlist_id,
                    message: String::new(),
                    result: Err(unsupported_api_error(
                        "Direct playlist edits are not yet wired to smoothied",
                    )),
                })));
            }
            ApiRequest::FollowPlaylist { id, follow } => {
                self.emit(Event::Api(Box::new(ApiResponse::PlaylistFollowChanged {
                    id,
                    followed: follow,
                    result: Err(unsupported_api_error(
                        "Following playlists is not yet supported by smoothied",
                    )),
                })));
            }
            ApiRequest::SetSaved { uris, saved } => {
                tokio::spawn(async move {
                    let cmd = if saved {
                        ProtoCmd::SaveToLibrary { uris: uris.clone() }
                    } else {
                        ProtoCmd::RemoveFromLibrary { uris: uris.clone() }
                    };
                    let res = emitter
                        .request(&session, cmd, local_active)
                        .await
                        .map(|_| ())
                        .map_err(|err| client_error_to_api_error(&err));
                    emitter.emit(Event::Api(Box::new(ApiResponse::SavedChanged {
                        uris,
                        saved,
                        result: res,
                    })));
                });
            }
            ApiRequest::SearchMore {
                query,
                kind,
                offset,
                serial,
            } => {
                self.emit(Event::Api(Box::new(ApiResponse::SearchMore {
                    query,
                    kind,
                    offset,
                    serial,
                    result: Ok(SearchResults::default()),
                })));
            }
            ApiRequest::PlaySearch { query, serial, .. } => {
                self.emit(Event::Api(Box::new(ApiResponse::PlaySearch {
                    query,
                    serial,
                    result: Ok(None),
                })));
            }
            ApiRequest::Artist { id } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetArtist {
                                artist_id: ArtistId::from(id.clone()),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::ArtistDetail(detail))) => {
                            Ok(artist_summary_to_artist(&detail.artist))
                        }
                        Ok(_) => Err(ApiError::Status {
                            status: 404,
                            message: format!("Artist {id} not found"),
                        }),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Artist {
                        id,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::ArtistTopTracks { id, generation } => {
                self.emit(Event::Api(Box::new(ApiResponse::ArtistTopTracks {
                    id,
                    generation,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::ArtistAlbums { id, groups, offset } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetArtist {
                                artist_id: ArtistId::from(id.clone()),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::ArtistDetail(detail))) => {
                            let albums: Vec<Album> =
                                detail.albums.iter().map(album_summary_to_album).collect();
                            Ok(Page::whole(albums))
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::ArtistAlbums {
                        id,
                        groups,
                        offset,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::RelatedArtists { id } => {
                self.emit(Event::Api(Box::new(ApiResponse::RelatedArtists {
                    id,
                    result: Ok(Vec::new()),
                })));
            }
            ApiRequest::Album { id } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetAlbum {
                                album_id: AlbumId::from(id.clone()),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::AlbumDetail(detail))) => {
                            Ok(album_detail_to_album(&detail))
                        }
                        Ok(_) => Err(ApiError::Status {
                            status: 404,
                            message: format!("Album {id} not found"),
                        }),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Album {
                        id,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::AlbumTracks {
                id,
                offset,
                generation,
            } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetAlbum {
                                album_id: AlbumId::from(id.clone()),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::AlbumDetail(detail))) => {
                            let tracks: Vec<Track> =
                                detail.tracks.iter().map(track_summary_to_track).collect();
                            Ok(Page::whole(tracks))
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::AlbumTracks {
                        id,
                        offset,
                        generation,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::AlbumQueueTracks {
                id,
                offset,
                request,
            } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetAlbum {
                                album_id: AlbumId::from(id),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::AlbumDetail(detail))) => {
                            let tracks: Vec<Track> =
                                detail.tracks.iter().map(track_summary_to_track).collect();
                            Ok(Page::whole(tracks))
                        }
                        Ok(_) => Ok(Page::default()),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::AlbumQueueTracks {
                        offset,
                        request,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::Show { id } => {
                self.emit(Event::Api(Box::new(ApiResponse::Show {
                    id,
                    result: Err(unsupported_api_error(
                        "Podcast pages are not yet supported by smoothied",
                    )),
                })));
            }
            ApiRequest::ShowEpisodes { id, offset } => {
                self.emit(Event::Api(Box::new(ApiResponse::ShowEpisodes {
                    id,
                    offset,
                    result: Ok(Page::default()),
                })));
            }
            ApiRequest::Track { id } => {
                tokio::spawn(async move {
                    let res = emitter
                        .request(
                            &session,
                            ProtoCmd::GetTrack {
                                track_id: id.clone(),
                            },
                            local_active,
                        )
                        .await;
                    let mapped = match res {
                        Ok((_, ResponseData::Track(t))) => Ok(track_summary_to_track(&t)),
                        Ok(_) => Err(ApiError::Status {
                            status: 404,
                            message: format!("Track {id} not found"),
                        }),
                        Err(err) => Err(client_error_to_api_error(&err)),
                    };
                    emitter.emit(Event::Api(Box::new(ApiResponse::Track {
                        id,
                        result: mapped,
                    })));
                });
            }
            ApiRequest::Episode { id } => {
                self.emit(Event::Api(Box::new(ApiResponse::Episode {
                    id,
                    result: Err(unsupported_api_error(
                        "Episode detail pages are not yet supported by smoothied",
                    )),
                })));
            }
        }
    }

    fn spawn_refresh_devices(&self, session: DaemonHandle) {
        let emitter = self.emitter();
        let internal_tx = self.internal_tx.clone();
        let local_active = self.last_sync == SyncState::LocalActive;
        tokio::spawn(async move {
            let res = emitter
                .request(&session, ProtoCmd::ListDevices, local_active)
                .await;
            let mapped = match res {
                Ok((_, ResponseData::Devices(devices))) => {
                    let local_device_id = devices
                        .iter()
                        .find(|d| d.is_local)
                        .map(|d| d.id.as_str().to_owned());
                    let converted: Vec<Device> =
                        devices.iter().map(device_info_to_device).collect();
                    let _ = internal_tx.send(WorkerInternal::DevicesLoaded {
                        devices: converted.clone(),
                        local_device_id,
                    });
                    Ok(converted)
                }
                Ok(_) => Ok(Vec::new()),
                Err(err) => Err(client_error_to_api_error(&err)),
            };
            emitter.emit(Event::Api(Box::new(ApiResponse::Devices(mapped))));
        });
    }

    fn spawn_refresh_playlists(&self, session: DaemonHandle, generation: u64) {
        let emitter = self.emitter();
        let internal_tx = self.internal_tx.clone();
        tokio::spawn(async move {
            let res = session.request(ProtoCmd::ListPlaylists).await;
            let result = match res {
                Ok((_, ResponseData::Playlists(list))) => {
                    let converted: Vec<Playlist> =
                        list.iter().map(playlist_summary_to_playlist).collect();
                    let _ = internal_tx.send(WorkerInternal::PlaylistsLoaded(converted.clone()));
                    Ok(Page::whole(converted))
                }
                Ok(_) => Ok(Page::default()),
                Err(err) => Err(client_error_to_api_error(&err)),
            };
            emitter.emit(Event::Api(Box::new(ApiResponse::MyPlaylists {
                offset: 0,
                generation,
                result,
            })));
        });
    }

    fn spawn_refresh_queue(&self, session: DaemonHandle, seq: u64) {
        let emitter = self.emitter();
        let current = self
            .last_queue_current
            .clone()
            .or_else(|| self.last_playback.as_ref().and_then(|p| p.item.clone()));
        tokio::spawn(async move {
            let res = session
                .request(ProtoCmd::GetQueueSlice {
                    offset: 0,
                    limit: QUEUE_SLICE_LIMIT,
                })
                .await;
            let result = match res {
                Ok((_, ResponseData::QueueSlice(slice))) => {
                    Ok(queue_slice_to_queue(current.as_ref(), &slice))
                }
                Ok(_) => Ok(Queue::default()),
                Err(err) => Err(client_error_to_api_error(&err)),
            };
            emitter.emit(Event::Api(Box::new(ApiResponse::Queue { seq, result })));
        });
    }
}

async fn fetch_playlist_items(
    session: &DaemonHandle,
    id: &str,
    offset: u32,
) -> Result<Page<PlaylistItem>, ApiError> {
    let res = session
        .request(ProtoCmd::GetPlaylistTracks {
            playlist_id: PlaylistId::from(id.to_owned()),
        })
        .await;
    match res {
        Ok((_, ResponseData::Tracks(tracks))) => {
            let total = tracks.len() as u32;
            let start = (offset as usize).min(tracks.len());
            let end = (start + PLAYLIST_PAGE_SIZE as usize).min(tracks.len());
            let items: Vec<PlaylistItem> = tracks[start..end]
                .iter()
                .map(|t| {
                    let playable = PlayableItem::Track(track_summary_to_track(t));
                    PlaylistItem {
                        added_at: None,
                        added_by: None,
                        is_local: false,
                        item: Some(playable.clone()),
                        track: Some(playable),
                    }
                })
                .collect();
            let next = (end < tracks.len()).then(|| format!("local:{end}"));
            Ok(Page {
                items,
                total,
                limit: PLAYLIST_PAGE_SIZE,
                offset,
                next,
            })
        }
        Ok(_) => Ok(Page::default()),
        Err(err) => Err(client_error_to_api_error(&err)),
    }
}

fn play_request_to_proto(req: PlayRequest) -> Option<ProtoCmd> {
    if let Some(ctx) = req.context_uri {
        let offset = req
            .offset_uri
            .map(|uri| Offset::Uri(TrackUri::from(uri)))
            .or_else(|| req.offset_position.map(|i| Offset::Position(i as usize)));
        Some(ProtoCmd::PlayContext {
            context_uri: ContextUri::from(ctx),
            offset,
            position_ms: u64::from(req.position_ms),
            resume_saved: false,
            apply_saved_prefs: true,
        })
    } else if !req.uris.is_empty() {
        Some(ProtoCmd::PlayTracks {
            uris: req.uris.into_iter().map(TrackUri::from).collect(),
            offset: req.offset_position.unwrap_or(0) as usize,
            position_ms: u64::from(req.position_ms),
        })
    } else {
        None
    }
}

fn u16_volume_to_pct(vol: u16) -> u8 {
    (((u32::from(vol) * 100) + 32_767) / 65_535).min(100) as u8
}

fn pct_to_u16_volume(pct: u8) -> u16 {
    (((u32::from(pct.min(100)) * 65_535) + 50) / 100) as u16
}

pub(crate) fn repeat_from_protocol(mode: ProtoRepeat) -> RepeatMode {
    match mode {
        ProtoRepeat::Off => RepeatMode::Off,
        ProtoRepeat::Context => RepeatMode::Context,
        ProtoRepeat::Track => RepeatMode::Track,
    }
}

pub(crate) fn repeat_to_protocol(mode: RepeatMode) -> ProtoRepeat {
    match mode {
        RepeatMode::Off => ProtoRepeat::Off,
        RepeatMode::Context => ProtoRepeat::Context,
        RepeatMode::Track => ProtoRepeat::Track,
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn anchor_to_local_position(anchor: PositionAnchor, playing: bool) -> (u32, Option<Instant>) {
    if playing && anchor.speed > 0.0 {
        let elapsed_ms = if anchor.timestamp_ms > 0 {
            now_epoch_ms().saturating_sub(anchor.timestamp_ms).max(0) as u64
        } else {
            0
        };
        let scaled = (elapsed_ms as f64 * f64::from(anchor.speed)) as u64;
        let current = anchor.position_ms.saturating_add(scaled).min(u32::MAX as u64) as u32;
        (current, Some(Instant::now()))
    } else {
        (anchor.position_ms.min(u32::MAX as u64) as u32, None)
    }
}

pub(crate) fn track_summary_to_track(summary: &TrackSummary) -> Track {
    let uri = summary.uri.as_str().to_owned();
    let id = uri.strip_prefix("spotify:track:").map(str::to_owned);
    let artists: Vec<ArtistRef> = summary
        .artists
        .iter()
        .map(|a| ArtistRef {
            id: a.id.as_ref().map(|id| id.as_str().to_owned()),
            name: a.name.clone(),
            uri: a
                .id
                .as_ref()
                .map(|id| format!("spotify:artist:{}", id.as_str())),
        })
        .collect();
    let images = summary
        .cover_url
        .as_ref()
        .map(|url| {
            vec![Image {
                url: url.clone(),
                width: None,
                height: None,
            }]
        })
        .unwrap_or_default();
    let album_id = summary
        .album
        .id
        .as_ref()
        .map(|id| id.as_str().to_owned())
        .unwrap_or_default();
    let album_uri = if album_id.is_empty() {
        String::new()
    } else {
        format!("spotify:album:{album_id}")
    };
    Track {
        id,
        name: summary.name.clone(),
        uri,
        duration_ms: summary.duration_ms.min(u32::MAX as u64) as u32,
        explicit: summary.explicit,
        artists: artists.clone(),
        album: Some(Album {
            id: album_id,
            name: summary.album.name.clone(),
            uri: album_uri,
            images,
            artists,
            release_date: summary.release_year.map(|y| y.to_string()),
            ..Album::default()
        }),
        external_ids: ExternalIds {
            isrc: summary.isrc.clone(),
        },
        linked_from: summary.linked_from_uri.as_ref().map(|u| LinkedTrack {
            id: u.as_str().strip_prefix("spotify:track:").map(str::to_owned),
            uri: u.as_str().to_owned(),
        }),
        ..Track::default()
    }
}

pub(crate) fn track_summary_to_local_track(summary: &TrackSummary) -> LocalTrack {
    LocalTrack {
        uri: summary.uri.as_str().to_owned(),
        title: summary.name.clone(),
        artists: summary
            .artists
            .iter()
            .map(|a| ArtistRef {
                id: a.id.as_ref().map(|id| id.as_str().to_owned()),
                name: a.name.clone(),
                uri: a
                    .id
                    .as_ref()
                    .map(|id| format!("spotify:artist:{}", id.as_str())),
            })
            .collect(),
        album: summary.album.name.clone(),
        art_url: summary.cover_url.clone(),
        art_small_url: summary.cover_url.clone(),
        duration_ms: summary.duration_ms.min(u32::MAX as u64) as u32,
        is_episode: false,
    }
}

pub(crate) fn playlist_summary_to_playlist(summary: &PlaylistSummary) -> Playlist {
    let id = summary.id.as_str().to_owned();
    let images = summary
        .cover_url
        .as_ref()
        .map(|url| {
            vec![Image {
                url: url.clone(),
                width: None,
                height: None,
            }]
        })
        .unwrap_or_default();
    Playlist {
        id: id.clone(),
        name: summary.name.clone(),
        uri: format!("spotify:playlist:{id}"),
        description: None,
        images,
        owner: Owner {
            id: Some(summary.owner_name.clone()),
            display_name: Some(summary.owner_name.clone()),
            uri: None,
        },
        public: summary.public,
        collaborative: summary.collaborative,
        snapshot_id: Some(summary.snapshot_id.clone()),
        tracks: Some(TrackCount {
            total: summary.track_count,
        }),
        items_count: Some(TrackCount {
            total: summary.track_count,
        }),
        ..Playlist::default()
    }
}

pub(crate) fn device_info_to_device(info: &DeviceInfo) -> Device {
    Device {
        id: Some(info.id.as_str().to_owned()),
        name: info.name.clone(),
        is_active: info.is_active,
        is_restricted: info.is_restricted,
        volume_percent: info.volume_pct,
        supports_volume: info.supports_volume.or(Some(!info.is_restricted)),
        kind: info.device_type.clone(),
    }
}

pub fn playback_state_to_local_state(
    pb: &ProtoPlayback,
    track_seq: u64,
    seek_seq: u64,
) -> LocalState {
    if !pb.is_local_active {
        return LocalState {
            playback: Playback::Stopped,
            track: None,
            position_ms: 0,
            position_at: None,
            volume: pct_to_u16_volume(pb.volume_pct),
            shuffle: pb.shuffle,
            repeat: repeat_from_protocol(pb.repeat),
            connected: true,
            username: PLACEHOLDER_USER_ID.to_owned(),
            active_client: pb
                .active_device_id()
                .map(|id| id.as_str().to_owned())
                .unwrap_or_default(),
            error: None,
            seek_sequence: seek_seq,
            loading: false,
            loading_uri: None,
            track_sequence: track_seq,
            replay_pending: false,
        };
    }
    let playback = match pb.status {
        PlaybackStatus::Idle => Playback::Stopped,
        PlaybackStatus::Buffering => Playback::Loading,
        PlaybackStatus::Playing => Playback::Playing,
        PlaybackStatus::Paused => Playback::Paused,
    };
    let playing = playback == Playback::Playing;
    let (position_ms, position_at) = pb
        .position
        .map(|anchor| anchor_to_local_position(anchor, playing))
        .unwrap_or_else(|| (0, playing.then(Instant::now)));
    LocalState {
        playback,
        track: pb.item.as_ref().map(track_summary_to_local_track),
        position_ms,
        position_at,
        volume: pct_to_u16_volume(pb.volume_pct),
        shuffle: pb.shuffle,
        repeat: repeat_from_protocol(pb.repeat),
        connected: true,
        username: PLACEHOLDER_USER_ID.to_owned(),
        active_client: pb
            .active_device_id()
            .map(|id| id.as_str().to_owned())
            .unwrap_or_default(),
        error: None,
        seek_sequence: seek_seq,
        loading: playback == Playback::Loading,
        loading_uri: None,
        track_sequence: track_seq,
        replay_pending: false,
    }
}

pub fn playback_state_to_remote_state(
    pb: &ProtoPlayback,
    devices: &[Device],
) -> UiPlaybackState {
    let active_device = pb.active_device.as_ref().map(|info| {
        if !info.name.is_empty() {
            let mut d = device_info_to_device(info);
            d.is_active = true;
            d.volume_percent = Some(pb.volume_pct);
            d
        } else {
            devices
                .iter()
                .find(|d| d.id.as_deref() == Some(info.id.as_str()))
                .cloned()
                .map(|mut d| {
                    d.is_active = true;
                    d.volume_percent = Some(pb.volume_pct);
                    d
                })
                .unwrap_or_else(|| Device {
                    id: Some(info.id.as_str().to_owned()),
                    name: if pb.is_local_active {
                        "Smoothie".to_owned()
                    } else {
                        info.id.as_str().to_owned()
                    },
                    is_active: true,
                    is_restricted: info.is_restricted,
                    volume_percent: Some(pb.volume_pct),
                    supports_volume: info.supports_volume.or_else(|| {
                        if pb.is_local_active { Some(true) } else { None }
                    }),
                    kind: if info.device_type.is_empty() {
                        "Computer".to_owned()
                    } else {
                        info.device_type.clone()
                    },
                })
        }
    });
    let playing = pb.status == PlaybackStatus::Playing;
    let (progress_ms, _) = pb
        .position
        .map(|anchor| anchor_to_local_position(anchor, playing))
        .unwrap_or((0, None));
    UiPlaybackState {
        device: active_device,
        repeat_state: pb.repeat.as_str().to_owned(),
        shuffle_state: pb.shuffle,
        context: pb.context_uri.as_ref().map(|uri| Context {
            uri: uri.as_str().to_owned(),
            kind: String::new(),
        }),
        timestamp: now_epoch_ms().max(0) as u64,
        progress_ms: Some(progress_ms),
        is_playing: playing,
        item: pb
            .item
            .as_ref()
            .map(|item| PlayableItem::Track(track_summary_to_track(item))),
        currently_playing_type: pb.item.as_ref().map(|_| "track".to_owned()),
    }
}

pub fn queue_slice_to_queue(current: Option<&TrackSummary>, slice: &QueueSlice) -> Queue {
    Queue {
        currently_playing: current.map(|t| PlayableItem::Track(track_summary_to_track(t))),
        queue: slice
            .entries
            .iter()
            .map(|entry| PlayableItem::Track(track_summary_to_track(&entry.track)))
            .collect(),
    }
}

pub(crate) fn placeholder_user() -> User {
    User {
        id: PLACEHOLDER_USER_ID.to_owned(),
        display_name: Some("Smoothie".to_owned()),
        images: Vec::new(),
        product: Some("premium".to_owned()),
        country: None,
        uri: None,
    }
}

fn user_profile_to_user(profile: &UserProfile) -> User {
    let images = profile
        .avatar_url
        .as_ref()
        .map(|url| {
            vec![Image {
                url: url.clone(),
                width: None,
                height: None,
            }]
        })
        .unwrap_or_default();
    User {
        id: profile.id.clone(),
        display_name: profile.display_name.clone(),
        images,
        product: profile.product.clone(),
        country: profile.country.clone(),
        uri: Some(format!("spotify:user:{}", profile.id)),
    }
}

fn lyrics_result_to_ui_lyrics(result: LyricsResult) -> UiLyrics {
    if result.instrumental {
        return UiLyrics {
            lines: Vec::new(),
            synced: false,
            instrumental: true,
        };
    }
    if !result.synced.is_empty() {
        let lines = result
            .synced
            .into_iter()
            .map(|line| LyricLine {
                at_ms: Some(line.start_ms.min(u32::MAX as u64) as u32),
                text: line.text,
            })
            .collect();
        return UiLyrics {
            lines,
            synced: true,
            instrumental: false,
        };
    }
    let lines = result
        .plain
        .unwrap_or_default()
        .lines()
        .map(|text| LyricLine {
            at_ms: None,
            text: text.to_owned(),
        })
        .collect();
    UiLyrics {
        lines,
        synced: false,
        instrumental: false,
    }
}

fn top_period_to_time_range(period: TopPeriod) -> TopTimeRange {
    match period {
        TopPeriod::ShortTerm => TopTimeRange::ShortTerm,
        TopPeriod::MediumTerm => TopTimeRange::MediumTerm,
        TopPeriod::LongTerm => TopTimeRange::LongTerm,
    }
}

fn album_summary_to_album(summary: &AlbumSummary) -> Album {
    let id = summary.id.as_str().to_owned();
    let images = summary
        .cover_url
        .as_ref()
        .map(|url| {
            vec![Image {
                url: url.clone(),
                width: None,
                height: None,
            }]
        })
        .unwrap_or_default();
    let artists = summary
        .artists
        .iter()
        .map(|a| ArtistRef {
            id: a.id.as_ref().map(|id| id.as_str().to_owned()),
            name: a.name.clone(),
            uri: a
                .id
                .as_ref()
                .map(|id| format!("spotify:artist:{}", id.as_str())),
        })
        .collect();
    Album {
        id: id.clone(),
        name: summary.name.clone(),
        uri: format!("spotify:album:{id}"),
        total_tracks: Some(summary.total_tracks),
        images,
        artists,
        release_date: summary.release_year.map(|y| y.to_string()),
        ..Album::default()
    }
}

fn album_detail_to_album(detail: &AlbumDetail) -> Album {
    let mut album = album_summary_to_album(&detail.album);
    album.album_type = detail.album_type.clone();
    album.label = detail.label.clone();
    let tracks: Vec<Track> = detail.tracks.iter().map(track_summary_to_track).collect();
    album.total_tracks = Some(tracks.len() as u32);
    album.tracks = Some(Page::whole(tracks));
    album
}

fn artist_summary_to_artist(summary: &ArtistSummary) -> Artist {
    let id = summary.id.as_str().to_owned();
    let images = summary
        .image_url
        .as_ref()
        .map(|url| {
            vec![Image {
                url: url.clone(),
                width: None,
                height: None,
            }]
        })
        .unwrap_or_default();
    Artist {
        id: id.clone(),
        name: summary.name.clone(),
        uri: format!("spotify:artist:{id}"),
        images,
        ..Artist::default()
    }
}

fn playlist_detail_to_playlist(detail: &PlaylistDetail) -> Playlist {
    let mut pl = playlist_summary_to_playlist(&detail.playlist);
    pl.description = detail.description.clone();
    pl
}

fn tracks_to_playlist_page(tracks: &[TrackSummary], offset: u32) -> Page<PlaylistItem> {
    let total = tracks.len() as u32;
    let start = (offset as usize).min(tracks.len());
    let end = (start + PLAYLIST_PAGE_SIZE as usize).min(tracks.len());
    let items: Vec<PlaylistItem> = tracks[start..end]
        .iter()
        .map(|t| {
            let playable = PlayableItem::Track(track_summary_to_track(t));
            PlaylistItem {
                added_at: None,
                added_by: None,
                is_local: false,
                item: Some(playable.clone()),
                track: Some(playable),
            }
        })
        .collect();
    let next = (end < tracks.len()).then(|| format!("ext:{end}"));
    Page {
        items,
        total,
        limit: PLAYLIST_PAGE_SIZE,
        offset,
        next,
    }
}

fn catalog_search_to_results(res: &CatalogSearchResults) -> SearchResults {
    let tracks: Vec<Track> = res.tracks.iter().map(track_summary_to_track).collect();
    let albums: Vec<Album> = res.albums.iter().map(album_summary_to_album).collect();
    let artists: Vec<Artist> = res.artists.iter().map(artist_summary_to_artist).collect();
    let playlists: Vec<Playlist> = res
        .playlists
        .iter()
        .map(playlist_summary_to_playlist)
        .collect();
    SearchResults {
        tracks: (!tracks.is_empty()).then(|| Page::whole(tracks)),
        albums: (!albums.is_empty()).then(|| Page::whole(albums)),
        artists: (!artists.is_empty()).then(|| Page::whole(artists)),
        playlists: (!playlists.is_empty()).then(|| Page::whole(playlists)),
        ..SearchResults::default()
    }
}

fn unsupported_api_error(message: &str) -> ApiError {
    ApiError::Status {
        status: 501,
        message: message.to_owned(),
    }
}

fn client_error_to_api_error(err: &ClientError) -> ApiError {
    match err {
        ClientError::Daemon(IpcError::RateLimited { .. }) => ApiError::RateLimited,
        ClientError::Daemon(IpcError::NotAuthenticated) => ApiError::NotSignedIn,
        ClientError::Daemon(ipc) => ApiError::Status {
            status: 500,
            message: ipc.to_string(),
        },
        other => ApiError::Network(other.to_string()),
    }
}

/// Runs the Smoothie IPC bridge headlessly against an explicit `Endpoint` (used by
/// integration tests without opening a GUI window or spawning an external daemon).
pub async fn run_headless_bridge(
    endpoint: protocol::Endpoint,
    command_rx: mpsc::UnboundedReceiver<Command>,
    event_tx: std::sync::mpsc::Sender<Event>,
) {
    let (internal_tx, internal_rx) = mpsc::unbounded_channel();
    let mut worker = SmoothieWorker {
        dirs: AppDirs::installed(),
        activity: Arc::new(NetActivity::default()),
        event_tx,
        waker: None,
        endpoint_override: Some(endpoint),
        session: None,
        ipc_events: None,
        internal_tx,
        internal_rx,
        last_playback: None,
        last_sync: SyncState::Detached,
        last_health: None,
        user_profile: None,
        local_ready: false,
        local_device_id: None,
        last_queue_current: None,
        last_devices: Vec::new(),
        playlists_cache: Vec::new(),
        playlists_loaded: false,
        track_seq: 0,
        seek_seq: 0,
        last_track_uri: None,
        queue_seq: 0,
    };
    worker.run(command_rx, true).await;
}
