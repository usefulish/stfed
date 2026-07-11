//! Code to run hooks commands

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};

use crate::config;

/// Unique identifier for a folder hook
#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct FolderHookId(usize);

impl FolderHookId {
    /// Create unique identifier for hook, from its parse time index
    pub(crate) fn from_hook(hook: &config::FolderHook) -> Self {
        Self(hook.index)
    }
}

/// Run a given hook for a given path/folder
pub(crate) fn run(
    hook: &config::FolderHook,
    path: Option<&Path>,
    folder: &Path,
    reaper_tx: &mpsc::Sender<(FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<FolderHookId>>>,
) -> anyhow::Result<()> {
    let allow_concurrent = hook.allow_concurrent.unwrap_or(false);
    let hook_id = FolderHookId::from_hook(hook);
    let mut running_hooks_locked = running_hooks
        .lock()
        .map_err(|_| anyhow::anyhow!("Failed to take lock"))?;
    if allow_concurrent || !running_hooks_locked.contains(&hook_id) {
        running_hooks_locked.insert(hook_id.clone());
        drop(running_hooks_locked);

        log::info!(
            "Running hook: {:?} with path {:?} and folder {:?}",
            hook,
            path,
            folder
        );

        let spawn_res = Command::new(&hook.command[0])
            .args(&hook.command[1..])
            .env("STFED_PATH", path.unwrap_or(&PathBuf::from("")))
            .env("STFED_FOLDER", folder)
            .stdin(Stdio::null())
            .spawn();
        match spawn_res {
            Ok(child) => {
                reaper_tx.send((hook_id, child))?;
            }
            Err(err) => {
                // No process to reap, unmark the hook as running or it could never run again
                running_hooks
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Failed to take lock"))?
                    .remove(&hook_id);
                return Err(err.into());
            }
        }
    } else {
        log::warn!("A process is already running for this hook, and allow_concurrent is set for false, ignoring");
    }

    Ok(())
}

/// Reaper thread function, that waits for started processes
pub(crate) fn reaper(
    rx: &mpsc::Receiver<(FolderHookId, Child)>,
    running_hooks: &Arc<Mutex<HashSet<FolderHookId>>>,
) -> anyhow::Result<()> {
    let mut watched = Vec::new();
    loop {
        /// Wait delay for channel recv, only effective if having at least 1 process to watch
        const REAPER_WAIT_DELAY: Duration = Duration::from_millis(500);
        if watched.is_empty() {
            let new = rx.recv()?;
            watched.push(new);
        } else if let Ok(new) = rx.recv_timeout(REAPER_WAIT_DELAY) {
            watched.push(new);
        }
        loop {
            let mut do_loop = false;
            for (i, (hook_id, child)) in watched.iter_mut().enumerate() {
                if let Some(rc) = child.try_wait()? {
                    log::info!("Process exited with code {:?}", rc.code());
                    {
                        let mut running_hooks_locked = running_hooks
                            .lock()
                            .map_err(|_| anyhow::anyhow!("Failed to take lock"))?;
                        running_hooks_locked.remove(hook_id);
                    }
                    watched.swap_remove(i);
                    do_loop = true;
                    break;
                }
            }
            if !do_loop {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hook identity must be identical for clones of the same hook
    /// (the hook map stores clones), and unique across different hooks
    #[test]
    fn hook_id_is_stable_and_unique() {
        let folder: config::NormalizedPath = Path::new("/").try_into().unwrap();
        let hook0 = config::FolderHook {
            folder: folder.clone(),
            event: config::FolderEvent::FileDownSyncDone,
            filter: None,
            command: vec!["cmd".to_owned()],
            allow_concurrent: None,
            index: 0,
        };
        let hook1 = config::FolderHook {
            index: 1,
            ..hook0.clone()
        };
        assert!(FolderHookId::from_hook(&hook0) == FolderHookId::from_hook(&hook0.clone()));
        assert!(FolderHookId::from_hook(&hook0) != FolderHookId::from_hook(&hook1));
    }
}
