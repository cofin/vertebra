//! HMR (Hot Module Replacement) file watcher implementation

use crate::errors::{BundlerError, Result};
use crossbeam_channel::{Receiver, Sender, bounded};
use notify::{RecommendedWatcher, WatchMode};
use notify_debouncer_mini::{DebouncedEvent, Debouncer, new_debouncer};
use pyo3::prelude::*;
use rustc_hash::FxHashSet;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// HMR event types sent to connected clients
#[derive(Clone, Debug)]
pub enum HmrEvent {
    /// File was updated
    Update { path: String, timestamp: u64 },
    /// Type definitions changed
    Types { version: String },
    /// Full page reload required
    Reload,
}

impl HmrEvent {
    pub fn update(path: impl Into<String>) -> Self {
        Self::Update {
            path: path.into(),
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
        }
    }

    pub fn types(version: impl Into<String>) -> Self {
        Self::Types {
            version: version.into(),
        }
    }

    pub fn reload() -> Self {
        Self::Reload
    }
}

/// File watcher for HMR
pub struct SourceWatcher {
    debouncer: Debouncer<RecommendedWatcher>,
    event_tx: Sender<HmrEvent>,
    event_rx: Receiver<HmrEvent>,
    watch_dirs: Vec<PathBuf>,
}

impl SourceWatcher {
    /// Create a new HMR watcher
    pub fn new(
        watch_dirs: Vec<PathBuf>,
        extensions: Vec<String>,
        debounce_ms: u64,
    ) -> Result<(Self, Receiver<HmrEvent>)> {
        let (event_tx, event_rx) = bounded(256);
        let event_tx_clone = event_tx.clone();

        let normalized_exts: Vec<String> = extensions
            .into_iter()
            .map(|e| e.trim_start_matches('.').to_ascii_lowercase())
            .filter(|e| !e.is_empty())
            .collect();

        let debouncer = new_debouncer(
            Duration::from_millis(debounce_ms),
            move |result: std::result::Result<Vec<DebouncedEvent>, _>| {
                if let Ok(events) = result {
                    for event in events {
                        let path = &event.path;

                        // Check extension filter
                        if let Some(ext) = path.extension() {
                            let ext_str = ext.to_string_lossy();
                            if normalized_exts
                                .iter()
                                .any(|e| e.eq_ignore_ascii_case(ext_str.as_ref()))
                            {
                                let path_str = path.to_string_lossy().to_string();
                                let _ = event_tx_clone.try_send(HmrEvent::update(path_str));
                            }
                        }
                    }
                }
            },
        )
        .map_err(|e| BundlerError::Watcher(e.to_string()))?;

        let rx_for_caller = event_rx.clone();
        Ok((
            Self {
                debouncer,
                event_tx,
                event_rx,
                watch_dirs,
            },
            rx_for_caller,
        ))
    }

    /// Start watching directories
    pub fn start(&mut self) -> Result<Receiver<HmrEvent>> {
        for dir in &self.watch_dirs {
            self.debouncer
                .watcher()
                .watch(dir, WatchMode::recursive())
                .map_err(|e| BundlerError::Watcher(e.to_string()))?;
        }
        Ok(self.event_rx.clone())
    }

    /// Stop watching
    pub fn stop(&mut self) -> Result<()> {
        for dir in &self.watch_dirs {
            let _ = self.debouncer.watcher().unwatch(dir);
        }
        Ok(())
    }

    /// Send a type change notification
    pub fn notify_type_change(&self, version: &str) {
        let _ = self.event_tx.try_send(HmrEvent::types(version));
    }

    /// Send a reload signal
    pub fn notify_reload(&self) {
        let _ = self.event_tx.try_send(HmrEvent::reload());
    }
}

/// Drain deduplicated updated file paths from `rx`, optionally blocking up to `timeout_ms`
/// for the first `HmrEvent::Update`.
///
/// `HmrEvent::Types` and `HmrEvent::Reload` events are ignored because the path-only
/// `poll_events` API only returns changed file paths.
pub(crate) fn drain_hmr_events(rx: &Receiver<HmrEvent>, timeout_ms: Option<u64>) -> Vec<String> {
    let mut paths = Vec::new();
    let mut seen = FxHashSet::default();
    if let Some(ms) = timeout_ms
        && ms > 0
        && let Some(deadline) = Instant::now().checked_add(Duration::from_millis(ms))
    {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match rx.recv_timeout(remaining) {
                Ok(HmrEvent::Update { path, .. }) => {
                    if seen.insert(path.clone()) {
                        paths.push(path);
                    }
                    break;
                }
                Ok(HmrEvent::Types { .. } | HmrEvent::Reload) => continue,
                Err(_) => break,
            }
        }
    }
    while let Ok(evt) = rx.try_recv() {
        if let HmrEvent::Update { path, .. } = evt
            && seen.insert(path.clone())
        {
            paths.push(path);
        }
    }
    paths
}

#[derive(Default)]
pub(crate) struct WatcherState {
    watcher: Option<SourceWatcher>,
    rx: Option<Receiver<HmrEvent>>,
    watch_dirs: Vec<PathBuf>,
    extensions: Vec<String>,
    debounce_ms: u64,
    hmr_port: Option<u16>,
    is_dev_mode: bool,
}

impl WatcherState {
    pub(crate) fn new(
        watch_dirs: Vec<PathBuf>,
        extensions: Vec<String>,
        debounce_ms: u64,
    ) -> Result<Self> {
        let (watcher, rx) =
            SourceWatcher::new(watch_dirs.clone(), extensions.clone(), debounce_ms)?;
        Ok(Self {
            watcher: Some(watcher),
            rx: Some(rx),
            watch_dirs,
            extensions,
            debounce_ms,
            hmr_port: None,
            is_dev_mode: false,
        })
    }

    pub(crate) fn start_saved(&mut self) -> Result<()> {
        if self.watcher.is_none() {
            let (watcher, rx) = SourceWatcher::new(
                self.watch_dirs.clone(),
                self.extensions.clone(),
                self.debounce_ms,
            )?;
            self.watcher = Some(watcher);
            self.rx = Some(rx);
        }
        if let Some(ref mut w) = self.watcher {
            self.rx = Some(w.start()?);
        }
        self.is_dev_mode = true;
        Ok(())
    }

    pub(crate) fn start_dev(
        &mut self,
        watch_dirs: Vec<PathBuf>,
        extensions: Vec<String>,
        debounce_ms: u64,
        hmr_port: u16,
    ) -> Result<()> {
        if self.is_dev_mode {
            return Err(BundlerError::Watcher(
                "Dev mode already started".to_string(),
            ));
        }
        let (mut watcher, rx) =
            SourceWatcher::new(watch_dirs.clone(), extensions.clone(), debounce_ms)?;
        watcher.start()?;
        self.watcher = Some(watcher);
        self.rx = Some(rx);
        self.watch_dirs = watch_dirs;
        self.extensions = extensions;
        self.debounce_ms = debounce_ms;
        self.hmr_port = Some(hmr_port);
        self.is_dev_mode = true;
        Ok(())
    }

    pub(crate) fn stop(&mut self) -> Result<()> {
        if let Some(ref mut w) = self.watcher {
            w.stop()?;
        }
        self.watcher = None;
        self.rx = None;
        self.hmr_port = None;
        self.is_dev_mode = false;
        Ok(())
    }

    pub(crate) fn receiver(&self) -> Option<Receiver<HmrEvent>> {
        self.rx.clone()
    }

    pub(crate) fn notify_type_change(&self, version: &str) {
        if let Some(ref w) = self.watcher {
            w.notify_type_change(version);
        }
    }

    pub(crate) fn notify_reload(&self) {
        if let Some(ref w) = self.watcher {
            w.notify_reload();
        }
    }

    pub(crate) fn hmr_url(&self) -> Option<String> {
        self.hmr_port
            .map(|port| format!("ws://localhost:{port}/hmr"))
    }

    pub(crate) const fn is_dev_mode(&self) -> bool {
        self.is_dev_mode
    }
}

/// Python-visible wrapper around `SourceWatcher` with non-blocking event polling.
#[pyclass(name = "SourceWatcher", frozen, immutable_type)]
pub struct SourceWatcherHandle {
    state: Mutex<WatcherState>,
}

#[pymethods]
impl SourceWatcherHandle {
    #[new]
    #[pyo3(signature = (watch_dirs, extensions=None, debounce_ms=100))]
    pub fn py_new(
        py: Python<'_>,
        watch_dirs: Vec<String>,
        extensions: Option<Vec<String>>,
        debounce_ms: u64,
    ) -> PyResult<Self> {
        let paths: Vec<PathBuf> = watch_dirs.into_iter().map(PathBuf::from).collect();
        let exts = extensions.unwrap_or_else(|| vec!["py".to_string(), "ts".to_string()]);
        let state = py.detach(|| WatcherState::new(paths, exts, debounce_ms))?;
        Ok(Self {
            state: Mutex::new(state),
        })
    }

    pub fn start(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let mut state = self
                .state
                .lock()
                .map_err(|_| BundlerError::Poisoned("watcher"))?;
            state.start_saved()
        })?;
        Ok(())
    }

    pub fn stop(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let mut state = self
                .state
                .lock()
                .map_err(|_| BundlerError::Poisoned("watcher"))?;
            state.stop()
        })?;
        Ok(())
    }

    /// Drain updated file paths from the receiver, optionally blocking up to `timeout_ms`.
    #[pyo3(signature = (timeout_ms=None))]
    pub fn poll_events(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Vec<String>> {
        let rx = {
            let state = self
                .state
                .lock()
                .map_err(|_| BundlerError::Poisoned("watcher"))?;
            match state.receiver() {
                Some(rx) => rx,
                None => return Ok(Vec::new()),
            }
        };

        Ok(py.detach(|| drain_hmr_events(&rx, timeout_ms)))
    }

    pub fn notify_type_change(&self, py: Python<'_>, version: &str) -> PyResult<()> {
        py.detach(|| {
            let state = self
                .state
                .lock()
                .map_err(|_| BundlerError::Poisoned("watcher"))?;
            state.notify_type_change(version);
            Ok::<_, BundlerError>(())
        })?;
        Ok(())
    }

    pub fn notify_reload(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let state = self
                .state
                .lock()
                .map_err(|_| BundlerError::Poisoned("watcher"))?;
            state.notify_reload();
            Ok::<_, BundlerError>(())
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hmr_events() {
        let event = HmrEvent::update("/src/App.tsx");
        if let HmrEvent::Update { path, .. } = event {
            assert_eq!(path, "/src/App.tsx");
        } else {
            panic!("Expected Update event");
        }

        let types_event = HmrEvent::types("abc123");
        if let HmrEvent::Types { version } = types_event {
            assert_eq!(version, "abc123");
        } else {
            panic!("Expected Types event");
        }

        let reload_event = HmrEvent::reload();
        assert!(matches!(reload_event, HmrEvent::Reload));
    }

    #[test]
    fn test_hmr_watcher_creation() {
        let watch_dirs = vec![PathBuf::from(".")];
        let extensions = vec!["ts".to_string(), "tsx".to_string()];

        let result = SourceWatcher::new(watch_dirs, extensions, 100);
        assert!(result.is_ok());
    }

    #[test]
    fn test_drain_hmr_events_deduplicates_burst_paths() {
        let (tx, rx) = bounded(16);
        tx.send(HmrEvent::update("/src/app.ts")).unwrap();
        tx.send(HmrEvent::update("/src/mod.wasm")).unwrap();
        tx.send(HmrEvent::update("/src/app.ts")).unwrap();
        tx.send(HmrEvent::reload()).unwrap();
        tx.send(HmrEvent::update("/src/mod.wasm")).unwrap();

        let paths = drain_hmr_events(&rx, None);
        assert_eq!(paths, vec!["/src/app.ts", "/src/mod.wasm"]);
    }

    #[test]
    fn test_drain_hmr_events_waits_past_ignored_events() {
        let (tx, rx) = bounded(16);
        let handle = std::thread::spawn(move || {
            tx.send(HmrEvent::reload()).unwrap();
            tx.send(HmrEvent::types("v1")).unwrap();
            std::thread::sleep(Duration::from_millis(15));
            tx.send(HmrEvent::update("/src/after.ts")).unwrap();
        });

        let paths = drain_hmr_events(&rx, Some(200));
        handle.join().unwrap();
        assert_eq!(paths, vec!["/src/after.ts"]);
    }

    #[test]
    fn test_drain_hmr_events_returns_empty_on_deadline_or_disconnect() {
        let (tx, rx) = bounded(16);
        tx.send(HmrEvent::types("v1")).unwrap();
        let start = Instant::now();
        let timed_out = drain_hmr_events(&rx, Some(30));
        assert!(timed_out.is_empty());
        assert!(start.elapsed() < Duration::from_millis(500));

        tx.send(HmrEvent::reload()).unwrap();
        drop(tx);
        let start = Instant::now();
        let disconnected = drain_hmr_events(&rx, Some(500));
        assert!(disconnected.is_empty());
        assert!(start.elapsed() < Duration::from_millis(200));
    }

    #[test]
    fn test_hmr_watcher_matches_wasm_extension_case_insensitively() {
        let dir = tempfile::tempdir().unwrap();
        let wasm_file = dir.path().join("module.WASM");
        let (mut watcher, rx) = SourceWatcher::new(
            vec![dir.path().to_path_buf()],
            vec![".wasm".to_string()],
            25,
        )
        .unwrap();
        watcher.start().unwrap();
        std::fs::write(&wasm_file, b"\0asm\x01\0\0\0").unwrap();
        let events = drain_hmr_events(&rx, Some(2000));
        watcher.stop().unwrap();
        assert!(
            events.iter().any(|p| p.ends_with("module.WASM")),
            "expected case-insensitive .WASM event, got {events:?}"
        );
    }
}
