//! Syncthing Folder Event Daemon

use std::{
    collections::{
        hash_map::{Entry, HashMap},
        HashSet,
    },
    io,
    path::{Path, PathBuf},
    process::Child,
    rc::Rc,
    sync::{mpsc, Arc, LazyLock, Mutex},
    thread,
    time::Duration,
};

use anyhow::Context as _;
use config::NormalizedPath;

mod config;
mod hook;
mod syncthing;
mod syncthing_rest;

/// Delay to wait for before trying to reconnect to Synthing server
const RECONNECT_DELAY: Duration = Duration::from_secs(5);

/// Glob matcher for a conflict file
static CONFLICT_MATCHER: LazyLock<globset::GlobMatcher> = LazyLock::new(|| {
    #[expect(clippy::unwrap_used)]
    globset::Glob::new("*.sync-conflict-*")
        .unwrap()
        .compile_matcher()
});

/// Map from event kind + folder to the hooks to run
type HookMap = HashMap<(config::FolderEvent, Rc<NormalizedPath>), Vec<config::FolderHook>>;

/// Run a hook, logging errors instead of propagating them, so that a failing hook
/// (typo in command path, resource exhaustion...) can not crash the daemon
fn run_hook(
    hook: &config::FolderHook,
    path: Option<&Path>,
    folder: &NormalizedPath,
    reaper_tx: &mpsc::Sender<(hook::FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<hook::FolderHookId>>>,
) {
    if let Err(err) = hook::run(hook, path, folder, reaper_tx, running_hooks) {
        log::error!("Failed to run hook command {:?}: {:#}", hook.command, err);
    }
}

/// Resolve an event's folder path, or `None` if it does not resolve locally.
/// Such a folder can never match a hook, because hook folders are resolved when
/// parsing the configuration; this is normal when the local Syncthing instance
/// has folders we have no hooks for, so only warn once per folder.
fn normalize_event_folder(
    folder: &Path,
    unresolved_folders: &mut HashSet<PathBuf>,
) -> Option<Rc<NormalizedPath>> {
    match folder.try_into() {
        Ok(normalized) => Some(Rc::new(normalized)),
        Err(err) => {
            if unresolved_folders.insert(folder.to_path_buf()) {
                log::warn!(
                    "Ignoring events for folder {:?}, its path does not resolve locally: {}",
                    folder,
                    err
                );
            }
            None
        }
    }
}

/// Run all hooks registered for an event kind and folder, whose configuration
/// matches the `hook_matches` predicate
fn run_hooks_for<F: Fn(&config::FolderHook) -> bool>(
    hooks_map: &HookMap,
    event: config::FolderEvent,
    folder: &Rc<NormalizedPath>,
    path: Option<&Path>,
    hook_matches: F,
    reaper_tx: &mpsc::Sender<(hook::FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<hook::FolderHookId>>>,
) {
    for hook in hooks_map
        .get(&(event, Rc::clone(folder)))
        .into_iter()
        .flatten()
    {
        if hook_matches(hook) {
            run_hook(hook, path, folder, reaper_tx, running_hooks);
        }
    }
}

/// Dispatch a single event to its matching hooks.
/// Individual hook run errors are logged and do not interrupt dispatching.
fn dispatch_event(
    event: &syncthing::Event,
    hooks_map: &HookMap,
    unresolved_folders: &mut HashSet<PathBuf>,
    reaper_tx: &mpsc::Sender<(hook::FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<hook::FolderHookId>>>,
) {
    match event {
        syncthing::Event::FileDownSyncDone { path, folder } => {
            let Some(folder) = normalize_event_folder(folder, unresolved_folders) else {
                return;
            };
            run_hooks_for(
                hooks_map,
                config::FolderEvent::FileDownSyncDone,
                &folder,
                Some(path),
                |hook| hook.filter.as_ref().is_none_or(|g| g.is_match(path)),
                reaper_tx,
                running_hooks,
            );
            run_hooks_for(
                hooks_map,
                config::FolderEvent::RemoteFileConflict,
                &folder,
                Some(path),
                |_| CONFLICT_MATCHER.is_match(path),
                reaper_tx,
                running_hooks,
            );
        }
        syncthing::Event::FolderDownSyncDone { folder } => {
            let Some(folder) = normalize_event_folder(folder, unresolved_folders) else {
                return;
            };
            run_hooks_for(
                hooks_map,
                config::FolderEvent::FolderDownSyncDone,
                &folder,
                None,
                |_| true,
                reaper_tx,
                running_hooks,
            );
        }
        syncthing::Event::FileConflict { path, folder } => {
            let Some(folder) = normalize_event_folder(folder, unresolved_folders) else {
                return;
            };
            run_hooks_for(
                hooks_map,
                config::FolderEvent::FileConflict,
                &folder,
                Some(path),
                |_| true,
                reaper_tx,
                running_hooks,
            );
        }
    }
}

fn main() -> anyhow::Result<()> {
    // Init logger
    simple_logger::SimpleLogger::new()
        .env()
        .init()
        .context("Failed to init logger")?;

    // Parse config
    let (cfg, hooks) = config::parse().context("Failed to read local config")?;

    // Build hook map for fast matching
    let mut hooks_map: HookMap = HashMap::new();
    for hook in &hooks.hooks {
        match hooks_map.entry((hook.event.clone(), Rc::new(hook.folder.clone()))) {
            Entry::Occupied(mut e) => {
                e.get_mut().push(hook.clone());
            }
            Entry::Vacant(e) => {
                e.insert(vec![hook.clone()]);
            }
        }
    }

    // Setup running hooks state
    let running_hooks: Arc<Mutex<HashSet<hook::FolderHookId>>> =
        Arc::new(Mutex::new(HashSet::new()));
    let running_hooks_reaper = Arc::clone(&running_hooks);

    // Create reaper thread and channel
    let (reaper_tx, reaper_rx) = mpsc::channel();
    thread::Builder::new()
        .name("reaper".to_owned())
        .spawn(move || -> anyhow::Result<()> { hook::reaper(&reaper_rx, &running_hooks_reaper) })?;

    // Event cursor, persisted across reconnections so that events occurring while
    // disconnected are not lost
    let mut cursor: Option<u64> = None;

    // Folders whose unresolvable path has already been warned about
    let mut unresolved_folders: HashSet<PathBuf> = HashSet::new();

    loop {
        // Setup client
        let client_res = syncthing::Client::new(&cfg);
        match client_res {
            Ok(client) => {
                // Event loop
                let mut events = client.iter_events(cursor);
                for event in events.by_ref() {
                    // Handle event stream errors: reconnecting is always safer than
                    // exiting, whatever the error (server gone or restarting, transient
                    // transport failure, invalid server data...)
                    let event = match &event {
                        Err(err) => {
                            if err.downcast_ref::<syncthing::ServerGone>().is_some() {
                                log::warn!(
                                    "Syncthing server is gone, will restart main loop. {:?}",
                                    err
                                );
                            } else if err
                                .downcast_ref::<syncthing::ServerConfigChanged>()
                                .is_some()
                            {
                                log::warn!(
                                    "Syncthing server configuration changed, will restart main loop. {:?}",
                                    err
                                );
                            } else {
                                log::error!(
                                    "Event stream error, will restart main loop. {:?}",
                                    err
                                );
                            }
                            break;
                        }
                        Ok(event) => event,
                    };
                    log::info!("New event: {:?}", event);

                    // Dispatch event, errors (unresolvable folder path, failing hook...)
                    // are logged and do not stop the event loop
                    dispatch_event(
                        event,
                        &hooks_map,
                        &mut unresolved_folders,
                        &reaper_tx,
                        &running_hooks,
                    );
                }
                cursor = events.cursor();
            }
            #[expect(clippy::ref_patterns)]
            Err(ref err) => match err.root_cause().downcast_ref::<io::Error>() {
                Some(err2) if err2.kind() == io::ErrorKind::ConnectionRefused => {
                    log::warn!(
                        "Syncthing server connection failed, will restart main loop. {:?}",
                        err
                    );
                }
                _ => {
                    client_res?;
                }
            },
        }

        log::info!("Will reconnect in {:?}", RECONNECT_DELAY);
        thread::sleep(RECONNECT_DELAY);
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// Build a `file_down_sync_done` hook running the given command for the folder
    fn test_hook(
        folder: &NormalizedPath,
        command: Vec<String>,
        index: usize,
    ) -> config::FolderHook {
        config::FolderHook {
            folder: folder.clone(),
            event: config::FolderEvent::FileDownSyncDone,
            filter: None,
            command,
            allow_concurrent: None,
            index,
        }
    }

    /// A hook that fails to run must not interrupt event dispatching:
    /// following hooks still run, and the failed hook is not marked as running forever
    #[test]
    fn failing_hook_does_not_interrupt_dispatch() {
        let folder_path = std::env::temp_dir();
        let folder: NormalizedPath = folder_path.as_path().try_into().unwrap();
        let marker_filepath =
            std::env::temp_dir().join(format!("stfed-test-dispatch-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker_filepath);

        let hooks = vec![
            test_hook(&folder, vec!["/nonexistent/hook/command".to_owned()], 0),
            test_hook(
                &folder,
                vec![
                    "touch".to_owned(),
                    marker_filepath.to_str().unwrap().to_owned(),
                ],
                1,
            ),
        ];
        let mut hooks_map: HookMap = HashMap::new();
        hooks_map.insert(
            (config::FolderEvent::FileDownSyncDone, Rc::new(folder)),
            hooks,
        );
        let running_hooks = Arc::new(Mutex::new(HashSet::new()));
        let (reaper_tx, reaper_rx) = mpsc::channel();

        let event = syncthing::Event::FileDownSyncDone {
            path: PathBuf::from("file.txt"),
            folder: folder_path,
        };
        dispatch_event(
            &event,
            &hooks_map,
            &mut HashSet::new(),
            &reaper_tx,
            &running_hooks,
        );

        // Only the second hook spawned a process
        let (_hook_id, mut child) = reaper_rx.try_recv().unwrap();
        child.wait().unwrap();
        assert!(reaper_rx.try_recv().is_err());
        assert!(marker_filepath.is_file());
        std::fs::remove_file(&marker_filepath).unwrap();
        // The failed hook has been unmarked as running
        assert_eq!(running_hooks.lock().unwrap().len(), 1);
    }

    /// An event folder path that does not resolve locally is skipped (it can never
    /// match a hook), remembering the folder so it is only warned about once
    #[test]
    fn unresolvable_folder_path_is_skipped() {
        let hooks_map = HookMap::new();
        let running_hooks = Arc::new(Mutex::new(HashSet::new()));
        let (reaper_tx, _reaper_rx) = mpsc::channel();
        let event = syncthing::Event::FileDownSyncDone {
            path: PathBuf::from("file.txt"),
            folder: PathBuf::from("/nonexistent/stfed/folder"),
        };
        let mut unresolved_folders = HashSet::new();

        dispatch_event(
            &event,
            &hooks_map,
            &mut unresolved_folders,
            &reaper_tx,
            &running_hooks,
        );
        dispatch_event(
            &event,
            &hooks_map,
            &mut unresolved_folders,
            &reaper_tx,
            &running_hooks,
        );

        assert_eq!(unresolved_folders.len(), 1);
        assert!(unresolved_folders.contains(&PathBuf::from("/nonexistent/stfed/folder")));
    }
}
