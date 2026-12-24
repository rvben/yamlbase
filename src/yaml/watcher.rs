use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;
use tracing::info;

const POLL_INTERVAL: Duration = Duration::from_millis(300);

/// Reports when the contents of a file have changed.
///
/// The file is polled rather than watched for events. Events belong to the
/// directory they happen in, and a path can lead through any number of
/// symlinks, each of which can be switched to another file from a directory of
/// its own. Network and container mounts often deliver no events at all.
pub struct FileWatcher {
    path: PathBuf,
    tx: mpsc::Sender<()>,
    reported: Option<FileState>,
}

impl FileWatcher {
    /// Changes made after this returns are reported once the watcher is started,
    /// so create it before reading the file.
    pub fn new(path: PathBuf) -> (Self, mpsc::Receiver<()>) {
        let (tx, rx) = mpsc::channel(10);

        let reported = file_state(&path);
        let watcher = Self { path, tx, reported };
        (watcher, rx)
    }

    /// Starts reporting changes, until the receiver is dropped.
    pub fn start(self) -> anyhow::Result<()> {
        let Self {
            path,
            tx,
            mut reported,
        } = self;
        info!("Watching for changes to: {}", path.display());

        std::thread::Builder::new()
            .name("file-watcher".to_string())
            .spawn(move || {
                let mut previous = None;
                while !tx.is_closed() {
                    // A state seen twice in a row is taken as a finished save. The
                    // file can be missing for a moment while it is replaced.
                    let state = file_state(&path);
                    if state.is_some() && state == previous && state != reported {
                        info!("File changed, triggering reload");
                        reported = state.clone();
                        if tx.blocking_send(()).is_err() {
                            break;
                        }
                    }
                    previous = state;
                    std::thread::sleep(POLL_INTERVAL);
                }
            })?;

        Ok(())
    }
}

/// What tells one version of a file from the next. The resolved path is part of
/// it because a symlink can switch between files of equal size and age.
#[derive(Clone, PartialEq)]
struct FileState {
    target: PathBuf,
    modified: SystemTime,
    len: u64,
}

/// The current state of the file, or `None` if it cannot be read.
fn file_state(path: &Path) -> Option<FileState> {
    let target = path.canonicalize().ok()?;
    let metadata = std::fs::metadata(&target).ok()?;
    Some(FileState {
        modified: metadata.modified().ok()?,
        len: metadata.len(),
        target,
    })
}
