//! Syncthing Folder Event Daemon

use std::{
    collections::{
        hash_map::{Entry, HashMap},
        HashSet,
    },
    io,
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
    path: Option<&std::path::Path>,
    folder: &NormalizedPath,
    reaper_tx: &mpsc::Sender<(hook::FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<hook::FolderHookId>>>,
) {
    if let Err(err) = hook::run(hook, path, folder, reaper_tx, running_hooks) {
        log::error!("Failed to run hook command {:?}: {:#}", hook.command, err);
    }
}

/// Dispatch a single event to its matching hooks.
/// Individual hook run errors are logged and do not interrupt dispatching.
fn dispatch_event(
    event: &syncthing::Event,
    hooks_map: &HookMap,
    reaper_tx: &mpsc::Sender<(hook::FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<hook::FolderHookId>>>,
) -> anyhow::Result<()> {
    match event {
        syncthing::Event::FileDownSyncDone { path, folder } => {
            let folder: Rc<NormalizedPath> = Rc::new(folder.as_path().try_into()?);
            for hook in hooks_map
                .get(&(config::FolderEvent::FileDownSyncDone, Rc::clone(&folder)))
                .unwrap_or(&vec![])
            {
                if hook.filter.as_ref().is_none_or(|g| g.is_match(path)) {
                    run_hook(hook, Some(path), &folder, reaper_tx, running_hooks);
                }
            }
            for hook in hooks_map
                .get(&(config::FolderEvent::RemoteFileConflict, Rc::clone(&folder)))
                .unwrap_or(&vec![])
            {
                if CONFLICT_MATCHER.is_match(path) {
                    run_hook(hook, Some(path), &folder, reaper_tx, running_hooks);
                }
            }
        }
        syncthing::Event::FolderDownSyncDone { folder } => {
            let folder: Rc<NormalizedPath> = Rc::new(folder.as_path().try_into()?);
            for hook in hooks_map
                .get(&(config::FolderEvent::FolderDownSyncDone, Rc::clone(&folder)))
                .unwrap_or(&vec![])
            {
                run_hook(hook, None, &folder, reaper_tx, running_hooks);
            }
        }
        syncthing::Event::FileConflict { path, folder } => {
            let folder: Rc<NormalizedPath> = Rc::new(folder.as_path().try_into()?);
            for hook in hooks_map
                .get(&(config::FolderEvent::FileConflict, Rc::clone(&folder)))
                .unwrap_or(&vec![])
            {
                run_hook(hook, Some(path), &folder, reaper_tx, running_hooks);
            }
        }
    }
    Ok(())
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
                    if let Err(err) = dispatch_event(event, &hooks_map, &reaper_tx, &running_hooks)
                    {
                        log::error!("Failed to dispatch event {:?}: {:#}", event, err);
                    }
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
        dispatch_event(&event, &hooks_map, &reaper_tx, &running_hooks).unwrap();

        // Only the second hook spawned a process
        let (_hook_id, mut child) = reaper_rx.try_recv().unwrap();
        child.wait().unwrap();
        assert!(reaper_rx.try_recv().is_err());
        assert!(marker_filepath.is_file());
        std::fs::remove_file(&marker_filepath).unwrap();
        // The failed hook has been unmarked as running
        assert_eq!(running_hooks.lock().unwrap().len(), 1);
    }

    /// An event folder path that does not resolve locally is an error, not a panic,
    /// so the caller can log it and keep the event loop running
    #[test]
    fn unresolvable_folder_path_is_an_error() {
        let hooks_map = HookMap::new();
        let running_hooks = Arc::new(Mutex::new(HashSet::new()));
        let (reaper_tx, _reaper_rx) = mpsc::channel();
        let event = syncthing::Event::FileDownSyncDone {
            path: PathBuf::from("file.txt"),
            folder: PathBuf::from("/nonexistent/stfed/folder"),
        };
        assert!(dispatch_event(&event, &hooks_map, &reaper_tx, &running_hooks).is_err());
    }
}
