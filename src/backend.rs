//! Bridge between the Spotifast UI thread and `smoothied` over `crates/protocol`.
//!
//! All Spotify Web API calls, Connect sync, playback transport, and SQLite
//! persistence live inside `smoothied`. This module hosts the dedicated Tokio
//! thread running [`crate::smoothie_bridge::SmoothieWorker`] and the temporary
//! CDN cover-art loader.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::api::models::*;
use crate::api::{AccountId, ApiError, ApiSource, NetActivity, PlayRequest};
use crate::credentials::{Lease as CredentialLease, Slot as CredentialSlot};
use crate::http::Http;
use crate::images::ArtLoader;
use crate::model::{PlaylistCache, TopPeriod};
use crate::paths::AppDirs;
use crate::player::{EngineConfig, LocalState, OutputDeviceInfo, PlayerCommand};
use crate::session_reads;
use crate::settings::ProxyConfig;
use crate::smoothie_bridge::SmoothieWorker;

pub type ApiResult<T> = Result<T, ApiError>;

pub const PLAYLIST_PAGE_SIZE: u32 = 50;

#[derive(Clone, Debug, PartialEq)]
pub enum AuthStatus {
    Starting,
    SignedOut,
    WaitingForBrowser { url: String },
    Connecting,
    Connected { username: String },
    Failed(String),
    Refused(SignInProblem),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignInProblem {
    MalformedClientId,
    UnknownClient,
    AccountNotAllowed,
    SharedRetired,
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteAction {
    Play,
    Pause,
    Next,
    Previous,
    Seek,
    Volume { request: u64 },
    Shuffle,
    Repeat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecentsFor {
    Home,
    Panel,
}

#[derive(Clone, Debug)]
pub enum ApiRequest {
    Me,
    Devices,
    PlaybackState {
        seq: u64,
    },
    Queue {
        seq: u64,
    },
    RecentlyPlayed {
        who: RecentsFor,
        generation: u64,
        before: Option<String>,
        limit: u32,
    },
    TopTracks {
        period: TopPeriod,
        offset: u32,
        full: bool,
        generation: u64,
    },
    TopArtists {
        generation: u64,
    },
    Recommendations {
        seed_tracks: Vec<String>,
        seed_artists: Vec<String>,
        generation: u64,
    },
    MadeForYou {
        generation: u64,
        force: bool,
    },
    NewReleases {
        generation: u64,
    },
    NewReleaseTracks {
        albums: Vec<Album>,
        generation: u64,
    },
    HiddenSongs {
        generation: u64,
    },
    SetHiddenInPlaylist {
        playlist_uri: String,
        track_uri: String,
        hidden: bool,
    },
    MyPlaylists {
        offset: u32,
        generation: u64,
    },
    Playlist {
        id: String,
        generation: u64,
    },
    PlaylistItems {
        id: String,
        offset: u32,
        generation: u64,
    },
    PlaylistSample {
        id: String,
        offset: u32,
        generation: u64,
    },
    CreatePlaylist {
        name: String,
        public: bool,
        description: String,
    },
    UploadPlaylistCover {
        id: String,
        request: u64,
        previous_urls: Vec<String>,
        cover: crate::playlist_cover::Cover,
    },
    UpdatePlaylist {
        id: String,
        name: Option<String>,
        description: Option<String>,
        public: Option<bool>,
    },
    CheckPlaylistDuplicates {
        playlist_id: String,
        playlist_name: String,
        items: Vec<PlayableItem>,
        position: Option<u32>,
    },
    AddToPlaylist {
        playlist_id: String,
        playlist_name: String,
        uris: Vec<String>,
        position: Option<u32>,
    },
    RemoveFromPlaylist {
        playlist_id: String,
        uris: Vec<String>,
        snapshot_id: Option<String>,
    },
    ReorderPlaylist {
        playlist_id: String,
        range_start: u32,
        insert_before: u32,
        snapshot_id: Option<String>,
    },
    FollowPlaylist {
        id: String,
        follow: bool,
    },
    SavedTracks {
        offset: u32,
        generation: u64,
    },
    SavedAlbums {
        offset: u32,
    },
    FollowedArtists {
        after: Option<String>,
    },
    SavedShows {
        offset: u32,
    },
    SavedEpisodes {
        offset: u32,
    },
    SetSaved {
        uris: Vec<String>,
        saved: bool,
    },
    Contains {
        uris: Vec<String>,
    },
    Search {
        query: String,
        serial: u64,
    },
    SearchCatalogue {
        query: String,
        serial: u64,
    },
    SearchPlaylists {
        query: String,
        serial: u64,
    },
    SearchMore {
        query: String,
        kind: String,
        offset: u32,
        serial: u64,
    },
    PlaySearch {
        kind: String,
        query: String,
        serial: u64,
    },
    Artist {
        id: String,
    },
    ArtistTopTracks {
        id: String,
        generation: u64,
    },
    ArtistAlbums {
        id: String,
        groups: String,
        offset: u32,
    },
    RelatedArtists {
        id: String,
    },
    Album {
        id: String,
    },
    AlbumTracks {
        id: String,
        offset: u32,
        generation: u64,
    },
    AlbumQueueTracks {
        id: String,
        offset: u32,
        request: u64,
    },
    Show {
        id: String,
    },
    ShowEpisodes {
        id: String,
        offset: u32,
    },
    HomeEpisodes {
        shows: Vec<Show>,
        generation: u64,
    },
    Track {
        id: String,
    },
    Episode {
        id: String,
    },
    Remote {
        action: RemoteAction,
        device_id: Option<String>,
        play: Option<PlayRequest>,
        position_ms: u32,
        percent: u8,
        flag: bool,
        repeat: String,
    },
    Transfer {
        device_id: String,
        play: bool,
    },
    ShufflePlay {
        device_id: Option<String>,
        play: PlayRequest,
    },
    AddToQueue {
        uri: String,
        device_id: Option<String>,
        label: String,
    },
    AddManyToQueue {
        request: u64,
        uris: Vec<String>,
        device_id: Option<String>,
    },
}

#[derive(Debug)]
pub enum ApiResponse {
    Me(ApiResult<User>),
    Devices(ApiResult<Vec<Device>>),
    PlaybackState {
        seq: u64,
        result: ApiResult<Option<PlaybackState>>,
    },
    Queue {
        seq: u64,
        result: ApiResult<Queue>,
    },
    RecentlyPlayed {
        who: RecentsFor,
        generation: u64,
        limit: u32,
        result: ApiResult<CursorPage<PlayHistory>>,
    },
    TopTracks {
        period: TopPeriod,
        offset: u32,
        full: bool,
        generation: u64,
        result: ApiResult<Page<Track>>,
    },
    TopArtists {
        generation: u64,
        result: ApiResult<Vec<Artist>>,
    },
    Recommendations {
        generation: u64,
        result: ApiResult<Vec<Track>>,
    },
    MadeForYou {
        generation: u64,
        personalized: bool,
        result: ApiResult<Vec<Playlist>>,
        top_mixes: ApiResult<Vec<Playlist>>,
    },
    NewReleases {
        generation: u64,
        result: ApiResult<Vec<Album>>,
    },
    NewReleaseTracks {
        generation: u64,
        result: ApiResult<Vec<Track>>,
    },
    HiddenSongs {
        generation: u64,
        result: ApiResult<Vec<(String, String)>>,
    },
    HiddenInPlaylistSet {
        playlist_uri: String,
        track_uri: String,
        hidden: bool,
        result: ApiResult<()>,
    },
    MyPlaylists {
        offset: u32,
        generation: u64,
        result: ApiResult<Page<Playlist>>,
    },
    Playlist {
        id: String,
        generation: u64,
        result: ApiResult<Playlist>,
    },
    PlaylistItems {
        id: String,
        offset: u32,
        generation: u64,
        result: ApiResult<Page<PlaylistItem>>,
    },
    PlaylistSample {
        id: String,
        generation: u64,
        result: ApiResult<Page<PlaylistItem>>,
    },
    PlaylistCreated(ApiResult<Playlist>),
    PlaylistCoverUploaded {
        id: String,
        request: u64,
        previous_urls: Vec<String>,
        cover: crate::playlist_cover::Cover,
        result: ApiResult<()>,
    },
    PlaylistUpdated {
        id: String,
        result: ApiResult<()>,
    },
    PlaylistDuplicatesChecked {
        playlist_id: String,
        playlist_name: String,
        items: Vec<PlayableItem>,
        position: Option<u32>,
        result: ApiResult<Vec<String>>,
    },
    PlaylistItemsChanged {
        id: String,
        message: String,
        result: ApiResult<Option<String>>,
    },
    PlaylistFollowChanged {
        id: String,
        followed: bool,
        result: ApiResult<()>,
    },
    SavedTracks {
        offset: u32,
        generation: u64,
        account_id: Option<String>,
        result: ApiResult<Page<SavedTrack>>,
    },
    SavedAlbums {
        offset: u32,
        result: ApiResult<Page<SavedAlbum>>,
    },
    FollowedArtists {
        after: Option<String>,
        result: ApiResult<CursorPage<Artist>>,
    },
    SavedShows {
        offset: u32,
        result: ApiResult<Page<SavedShow>>,
    },
    SavedEpisodes {
        offset: u32,
        result: ApiResult<Page<SavedEpisode>>,
    },
    SavedChanged {
        uris: Vec<String>,
        saved: bool,
        result: ApiResult<()>,
    },
    Contains {
        uris: Vec<String>,
        result: ApiResult<Vec<bool>>,
    },
    SearchStarted {
        query: String,
        serial: u64,
        split: bool,
    },
    Search {
        query: String,
        serial: u64,
        result: ApiResult<SearchResults>,
    },
    SearchPlaylists {
        query: String,
        serial: u64,
        result: ApiResult<Page<Playlist>>,
    },
    SearchMore {
        query: String,
        kind: String,
        offset: u32,
        serial: u64,
        result: ApiResult<SearchResults>,
    },
    PlaySearch {
        query: String,
        serial: u64,
        result: ApiResult<Option<String>>,
    },
    Artist {
        id: String,
        result: ApiResult<Artist>,
    },
    ArtistTopTracks {
        id: String,
        generation: u64,
        result: ApiResult<Vec<Track>>,
    },
    ArtistAlbums {
        id: String,
        groups: String,
        offset: u32,
        result: ApiResult<Page<Album>>,
    },
    RelatedArtists {
        id: String,
        result: ApiResult<Vec<Artist>>,
    },
    Album {
        id: String,
        result: ApiResult<Album>,
    },
    AlbumTracks {
        id: String,
        offset: u32,
        generation: u64,
        result: ApiResult<Page<Track>>,
    },
    AlbumQueueTracks {
        offset: u32,
        request: u64,
        result: ApiResult<Page<Track>>,
    },
    Show {
        id: String,
        result: ApiResult<Show>,
    },
    ShowEpisodes {
        id: String,
        offset: u32,
        result: ApiResult<Page<Episode>>,
    },
    HomeEpisodes {
        generation: u64,
        result: ApiResult<Vec<(Show, Vec<Episode>)>>,
    },
    Track {
        id: String,
        result: ApiResult<Track>,
    },
    Episode {
        id: String,
        result: ApiResult<Episode>,
    },
    Remote {
        action: RemoteAction,
        result: ApiResult<()>,
    },
    Transferred {
        device_id: String,
        result: ApiResult<()>,
    },
    QueueAdded {
        label: String,
        result: ApiResult<()>,
    },
    QueueBatchAdded {
        request: u64,
        added: usize,
        result: ApiResult<()>,
    },
}

pub enum PlaylistCacheRows {
    Replace(Vec<PlaylistItem>),
    Append {
        previous_rows: usize,
        previous_offset: u32,
        items: Vec<PlaylistItem>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutostartRequest {
    Read,
    Set(Option<fastframe_autostart::Start>),
}

pub fn autostart() -> fastframe_autostart::Autostart {
    fastframe_autostart::Autostart::new("smoothie", "Smoothie")
}

pub enum Command {
    Soloist {
        enabled: bool,
        key: Option<String>,
        prefs: crate::soloist::quality::Prefs,
    },
    SoloistDevice(Option<Device>),
    SoloistUpdate {
        generation: u64,
        update: crate::soloist::Update,
    },
    OpenThemesFolder,
    Autostart(AutostartRequest),
    ListOutputDevices,
    ProxyRestored {
        lease: CredentialLease,
        result: Result<crate::credentials::Loaded, crate::credentials::Error>,
    },
    CredentialsRestored {
        slot: CredentialSlot,
        lease: CredentialLease,
        result: Result<crate::credentials::Loaded, crate::credentials::Error>,
    },
    CheckPlaylistCover {
        id: String,
        request: u64,
        cover: crate::playlist_cover::Cover,
        images: Vec<Image>,
    },
    ChoosePlaylistCover {
        id: String,
        request: u64,
        selected:
            std::pin::Pin<Box<dyn std::future::Future<Output = Option<rfd::FileHandle>> + Send>>,
    },
    ChooseLocalFilesFolder {
        selected:
            std::pin::Pin<Box<dyn std::future::Future<Output = Option<rfd::FileHandle>> + Send>>,
    },
    ScanLocalFiles(std::path::PathBuf),
    SignIn {
        request: u64,
        config: ProxyConfig,
        client_id: Option<String>,
    },
    CancelSignIn,
    SignOut,
    AuthorizePlayback,
    RestartEngine(EngineConfig),
    ClearAudioCache,
    ApplyProxy {
        request: u64,
        config: ProxyConfig,
    },
    Player(PlayerCommand),
    Api(ApiRequest),
    Accent {
        url: String,
    },
    Shutdown,
    Reconnect,
    NetworkStatus(bool),
    DiscoverReceivers,
    ActivateReceiver(Box<crate::zeroconf::Receiver>),
    CheckForUpdates {
        manual: bool,
        source: crate::updates::Source,
    },
    DownloadUpdate {
        release: crate::updates::Release,
        source: crate::updates::Source,
    },
    InstallUpdate {
        prepared: Box<crate::updates::Prepared>,
        arguments: Vec<String>,
    },
    Lyrics(Box<LyricsRequest>),
    Rootlist,
    ConfigurePersonalWebApp(Option<String>),
    LoadPlaylistCache {
        id: String,
        generation: u64,
    },
    StorePlaylistCache {
        id: String,
        generation: u64,
        snapshot: String,
        rows: PlaylistCacheRows,
        total: u32,
        next_offset: Option<u32>,
    },
    UserNames(Vec<String>),
    PlayCounts {
        uri: String,
        generation: u64,
    },
    FriendActivity(u64),
    LoadLikedSongsCache {
        generation: u64,
    },
    StoreLikedSongsCache(crate::liked::Cache),
    LoadAccountCaches {
        generation: u64,
    },
    StoreLibraryCache(crate::account_cache::Cache<Vec<Playlist>>),
    StoreHomeCache(crate::account_cache::Cache<crate::model::HomeSnapshot>),
    AlbumTypes(Vec<String>),
    AudiobookShows(Vec<String>),
    PlaylistHeaders(Vec<String>),
    Radio {
        seed: String,
        generation: u64,
    },
    SetPrereleaseSaved {
        uri: String,
        saved: bool,
        generation: u64,
    },
    RemovePlaylistRows {
        playlist_id: String,
        rows: Vec<session_reads::RemovedRow>,
    },
    Prerelease {
        uri: String,
        generation: u64,
    },
    #[allow(dead_code)]
    ApiFinished {
        generation: u64,
        home_account: Option<AccountId>,
        response: Box<ApiResponse>,
        expired: Vec<ApiSource>,
        shared_lease: CredentialLease,
        personal_lease: CredentialLease,
    },
}

pub struct LyricsRequest {
    pub uri: String,
    pub query: crate::lyrics::Query,
    pub local_file: Option<std::path::PathBuf>,
}

pub enum Event {
    Soloist(crate::soloist::Update),
    AudioCacheCleared(Result<crate::storage::AudioCleared, crate::storage::ClearAudioError>),
    LocalFilesFolderChosen(Option<std::path::PathBuf>),
    LocalFiles {
        folder: std::path::PathBuf,
        uris: Arc<std::collections::HashMap<String, std::path::PathBuf>>,
    },
    ProxyRestored {
        config: ProxyConfig,
        password: Option<crate::credentials::ProxyPassword>,
    },
    ProxyPasswordStored,
    ProxyStorageFailed(crate::credentials::Error),
    ProxyApplied {
        request: u64,
        config: ProxyConfig,
        result: Result<bool, String>,
    },
    UpdateSupport(crate::updates::Support),
    UpdateProgress {
        received: u64,
        total: u64,
    },
    UpdateDownloaded(Result<Box<crate::updates::Prepared>, String>),
    UpdateInstalling(Result<(), String>),
    PlaylistCoverChecked {
        id: String,
        request: u64,
        images: Vec<Image>,
        result: Result<bool, String>,
    },
    PlaylistCoverChosen {
        id: String,
        request: u64,
        result: Result<Option<crate::playlist_cover::Cover>, String>,
    },
    Auth(AuthStatus),
    Playback(LocalPlayback),
    Receivers(Vec<crate::zeroconf::Receiver>),
    OutputDevices(Result<Vec<OutputDeviceInfo>, String>),
    AudioDeviceFound {
        name: String,
        id: String,
    },
    ReceiversProgress(crate::zeroconf::ReceiverUpdates),
    Autostart {
        request: AutostartRequest,
        result: Result<fastframe_autostart::State, String>,
    },
    ReceiverActivated {
        name: String,
        result: Result<(), String>,
    },
    Local(Box<LocalState>),
    RemoteChanged,
    RemoteVolume {
        device_id: String,
        volume: u16,
    },
    Api(Box<ApiResponse>),
    Accent {
        url: String,
        palette: Result<Vec<[u8; 3]>, String>,
    },
    Error(String),
    UpdateChecked {
        manual: bool,
        result: Result<Option<crate::updates::Release>, String>,
    },
    Lyrics {
        uri: String,
        result: Result<Option<crate::lyrics::Lyrics>, String>,
    },
    Rootlist {
        result: Result<crate::player::Rootlist, String>,
    },
    PlaylistCache {
        account_id: String,
        id: String,
        generation: u64,
        cache: Option<PlaylistCache>,
    },
    PlaylistCacheStored {
        account_id: String,
        id: String,
        generation: u64,
        snapshot: String,
        success: bool,
    },
    FriendActivity {
        generation: u64,
        result: Result<Vec<session_reads::FriendActivity>, String>,
    },
    UserName {
        id: String,
        name: Option<String>,
        image: Option<String>,
    },
    UserNameFailed {
        id: String,
    },
    PlayCounts {
        uri: String,
        generation: u64,
        result: Result<session_reads::PageMetadata, String>,
    },
    AudiobookShows(Vec<String>),
    PlaylistHeader(Box<Playlist>),
    Radio {
        seed: String,
        generation: u64,
        result: Result<Vec<Track>, String>,
    },
    Prerelease {
        uri: String,
        generation: u64,
        result: Result<Box<crate::prerelease::Prerelease>, String>,
    },
    PrereleaseSaved {
        uri: String,
        saved: bool,
        generation: u64,
        result: Result<(), String>,
    },
    AlbumType {
        uri: String,
        result: Result<bool, String>,
    },
    WebApp {
        client_id: Option<String>,
    },
    SharedGrant(bool),
    LikedSongsCache {
        account_id: String,
        generation: u64,
        cache: Option<crate::liked::Cache>,
    },
    NetworkStatus(bool),
    AccountCaches {
        account_id: String,
        generation: u64,
        playlists: Option<Vec<Playlist>>,
        home: Option<crate::model::HomeSnapshot>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum LocalPlayback {
    Unavailable,
    Authorizing,
    Connecting,
    WaitingForNetwork,
    Ready { device_id: String },
    Failed(String),
}

pub use fastframe_shell::Waker;

/// Handle connecting Spotifast's UI thread to the `smoothied` IPC bridge worker.
pub struct Backend {
    pub soloist_output_volume: crate::soloist::OutputVolume,
    commands: mpsc::UnboundedSender<Command>,
    events: std::sync::mpsc::Receiver<Event>,
    art: ArtLoader,
    activity: Arc<NetActivity>,
    thread: Option<std::thread::JoinHandle<()>>,
    offline: bool,
}

impl Backend {
    pub fn spawn(
        dirs: AppDirs,
        engine_config: EngineConfig,
        _web_client_id: Option<String>,
        waker: Waker,
        restore_sign_in: bool,
    ) -> Self {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("smoothie-ui-ipc")
            .enable_all()
            .build()
            .expect("unable to start the async runtime");
        let http = Http::from_proxy(&engine_config.proxy).unwrap_or_else(|error| {
            let _ = event_tx.send(Event::Error(format!(
                "Network configuration failed: {error}"
            )));
            Http::unavailable(error)
        });
        let art = ArtLoader::new(http, runtime.handle().clone(), dirs.art_cache_dir());
        let activity = Arc::new(NetActivity::default());
        let soloist_output_volume = crate::soloist::OutputVolume::default();

        let worker_activity = Arc::clone(&activity);
        let worker_art = art.clone();
        let thread = std::thread::Builder::new()
            .name("smoothie-ui-bridge".to_owned())
            .spawn(move || {
                runtime.block_on(async move {
                    let mut worker = SmoothieWorker::new(
                        dirs,
                        worker_art,
                        worker_activity,
                        event_tx,
                        waker,
                    );
                    worker.run(command_rx, restore_sign_in).await;
                });
                runtime.shutdown_timeout(Duration::from_secs(1));
            })
            .expect("unable to start the bridge thread");

        Self {
            soloist_output_volume,
            commands: command_tx,
            events: event_rx,
            art,
            activity,
            thread: Some(thread),
            offline: false,
        }
    }

    pub fn activity(&self) -> &NetActivity {
        &self.activity
    }

    #[cfg_attr(not(any(test, feature = "demo")), allow(dead_code))]
    pub fn set_offline(&mut self, offline: bool) {
        self.offline = offline;
    }

    pub fn send(&self, command: Command) {
        if self.offline && !matches!(command, Command::Shutdown | Command::ClearAudioCache) {
            return;
        }
        let _ = self.commands.send(command);
    }

    pub fn choose_playlist_cover(&self, id: String, request: u64) {
        if self.offline {
            return;
        }
        let selected = rfd::AsyncFileDialog::new()
            .set_title("Choose playlist cover")
            .add_filter("JPEG or PNG image", &["jpg", "jpeg", "png"])
            .pick_file();
        self.send(Command::ChoosePlaylistCover {
            id,
            request,
            selected: Box::pin(selected),
        });
    }

    pub fn choose_local_files_folder(&self) {
        if self.offline {
            return;
        }
        let selected = rfd::AsyncFileDialog::new()
            .set_title("Choose the local files folder")
            .pick_folder();
        self.send(Command::ChooseLocalFilesFolder {
            selected: Box::pin(selected),
        });
    }

    pub fn api(&self, request: ApiRequest) {
        self.send(Command::Api(request));
    }

    pub fn player(&self, command: PlayerCommand) {
        self.send(Command::Player(command));
    }

    pub fn network_status(&self, reachable: bool) {
        self.send(Command::NetworkStatus(reachable));
    }

    pub(crate) fn album_types(&self, uris: Vec<String>) {
        self.send(Command::AlbumTypes(uris));
    }

    pub fn poll(&self) -> Vec<Event> {
        self.events.try_iter().collect()
    }

    pub fn art(&self) -> &ArtLoader {
        &self.art
    }

    pub fn shutdown(&mut self) {
        self.send(Command::Shutdown);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
