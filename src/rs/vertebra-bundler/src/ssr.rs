//! QuickJS SSR pool for server-side rendering with per-slot runtimes and atomic generation reload.
//!
//! Each `SsrSlot` owns an independent QuickJS `(Runtime, Context)` pair so concurrent
//! worker threads never contend on a shared `Runtime` lock and stale slots are rebuilt
//! in-place when `invalidate()` increments the pool generation counter.

use crate::errors::{BundlerError, Result};
use pyo3::prelude::*;
use rquickjs::function::Rest;
use rquickjs::{
    CatchResultExt, CaughtError, Context, Function, Module, Object, Runtime, String as JsString,
    Value,
};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

/// Result of an SSR render call.
#[pyclass(name = "SSRResult", frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct SSRResult {
    /// Head tags emitted by the component (e.g. `<title>`, `<meta>`).
    #[pyo3(get)]
    pub head: Vec<String>,
    /// Rendered HTML body string.
    #[pyo3(get)]
    pub body: String,
}

#[pymethods]
impl SSRResult {
    #[new]
    pub fn new(head: Vec<String>, body: String) -> Self {
        Self { head, body }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RenderCacheKey {
    component: Arc<str>,
    page_json: Arc<str>,
}

impl RenderCacheKey {
    fn new(component: &str, page_json: &str) -> Self {
        Self {
            component: Arc::from(component),
            page_json: Arc::from(page_json),
        }
    }
}

/// Cached render entry with TTL tracking.
#[derive(Clone)]
struct CachedRender {
    result: SSRResult,
    created_at: Instant,
    generation: u64,
}

enum CacheLookup {
    Hit(SSRResult),
    Expired,
    Miss,
}

struct BoundedRenderCache {
    entries: HashMap<RenderCacheKey, CachedRender>,
    order: VecDeque<RenderCacheKey>,
    capacity: usize,
    ttl: Duration,
}

impl BoundedRenderCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
            capacity,
            ttl,
        }
    }

    fn get_fresh(&self, key: &RenderCacheKey, generation: u64) -> CacheLookup {
        if let Some(entry) = self.entries.get(key) {
            if entry.generation == generation && entry.created_at.elapsed() < self.ttl {
                return CacheLookup::Hit(entry.result.clone());
            }
            return CacheLookup::Expired;
        }
        CacheLookup::Miss
    }

    fn remove_if_stale(&mut self, key: &RenderCacheKey, generation: u64) {
        let is_stale = self
            .entries
            .get(key)
            .is_some_and(|e| e.generation != generation || e.created_at.elapsed() >= self.ttl);
        if is_stale {
            self.entries.remove(key);
            self.order.retain(|existing| existing != key);
        }
    }

    fn insert(&mut self, key: RenderCacheKey, result: SSRResult, generation: u64) {
        if self.capacity == 0 {
            return;
        }

        if self.entries.contains_key(&key) {
            self.order.retain(|existing| existing != &key);
            self.entries.insert(
                key.clone(),
                CachedRender {
                    result,
                    created_at: Instant::now(),
                    generation,
                },
            );
            self.order.push_back(key);
            return;
        }

        if self.entries.len() >= self.capacity {
            let ttl = self.ttl;
            self.entries
                .retain(|_, v| v.generation == generation && v.created_at.elapsed() < ttl);
            self.order
                .retain(|existing| self.entries.contains_key(existing));

            while self.entries.len() >= self.capacity {
                if let Some(oldest_key) = self.order.pop_front() {
                    self.entries.remove(&oldest_key);
                } else {
                    self.entries.clear();
                    break;
                }
            }
        }

        self.entries.insert(
            key.clone(),
            CachedRender {
                result,
                created_at: Instant::now(),
                generation,
            },
        );
        self.order.push_back(key);
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Independent QuickJS runtime + context pair owned by a single pool slot.
struct SlotEngine {
    runtime: Runtime,
    ctx: Context,
    generation: u64,
}

// Safety: Each `SsrSlot` is checked out exclusively via `Condvar` before
// locking its internal `Mutex<Option<SlotEngine>>`, so a `Runtime`/`Context` is
// never accessed concurrently by two threads at the same time.
unsafe impl Send for SlotEngine {}

struct SsrSlot {
    engine: Mutex<Option<SlotEngine>>,
}

/// Pool of independent QuickJS runtimes and contexts for SSR rendering.
#[pyclass(name = "SSRPool", frozen, immutable_type)]
pub struct SSRPool {
    bundle_path: PathBuf,
    bundle_source: RwLock<Arc<str>>,
    generation: AtomicU64,
    slots: Vec<SsrSlot>,
    available: Mutex<VecDeque<usize>>,
    condvar: Condvar,
    acquire_timeout: Duration,
    render_timeout: Duration,
    cache: RwLock<BoundedRenderCache>,
}

struct SlotLease<'a> {
    pool: &'a SSRPool,
    idx: usize,
}

impl Drop for SlotLease<'_> {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.pool.available.lock() {
            guard.push_back(self.idx);
            self.pool.condvar.notify_one();
        }
    }
}

impl SSRPool {
    /// Create a new SSR pool with `pool_size` independent QuickJS runtime slots.
    pub fn new(bundle_path: &str, pool_size: usize) -> Result<Self> {
        Self::new_with_timeout(bundle_path, pool_size, 1000)
    }

    /// Create a new SSR pool with explicit per-render timeout in milliseconds.
    pub fn new_with_timeout(bundle_path: &str, pool_size: usize, timeout_ms: u64) -> Result<Self> {
        let resolved_size = pool_size.max(1);
        let path_buf = PathBuf::from(bundle_path);
        let source_raw = std::fs::read_to_string(&path_buf).map_err(BundlerError::Io)?;
        let bundle_source: Arc<str> = Arc::from(source_raw);

        let mut slots = Vec::with_capacity(resolved_size);
        let mut available = VecDeque::with_capacity(resolved_size);

        for i in 0..resolved_size {
            let engine = Self::create_slot_engine(&bundle_source, 0)?;
            slots.push(SsrSlot {
                engine: Mutex::new(Some(engine)),
            });
            available.push_back(i);
        }

        Ok(Self {
            bundle_path: path_buf,
            bundle_source: RwLock::new(bundle_source),
            generation: AtomicU64::new(0),
            slots,
            available: Mutex::new(available),
            condvar: Condvar::new(),
            acquire_timeout: Duration::from_millis(500),
            render_timeout: Duration::from_millis(timeout_ms.max(1)),
            cache: RwLock::new(BoundedRenderCache::new(256, Duration::from_secs(60))),
        })
    }

    fn create_slot_engine(source: &str, generation: u64) -> Result<SlotEngine> {
        let runtime = Runtime::new()
            .map_err(|e| BundlerError::Ssr(format!("Failed to create QuickJS runtime: {e}")))?;
        runtime.set_memory_limit(256 * 1024 * 1024);

        let ctx = Context::full(&runtime)
            .map_err(|e| BundlerError::Ssr(format!("Failed to create context: {e}")))?;

        ctx.with(|ctx| {
            let globals = ctx.globals();

            let console = Object::new(ctx.clone())
                .map_err(|e| BundlerError::Ssr(format!("Failed to create console object: {e}")))?;

            let log_fn: Function = Function::new(ctx.clone(), |args: Rest<Value<'_>>| {
                let parts: Vec<std::string::String> = args
                    .0
                    .iter()
                    .map(|v: &Value<'_>| {
                        v.as_string()
                            .and_then(|s: &JsString<'_>| s.to_string().ok())
                            .unwrap_or_else(|| format!("{v:?}"))
                    })
                    .collect();
                eprintln!("[ssr] {}", parts.join(" "));
            })
            .map_err(|e| BundlerError::Ssr(format!("Failed to create console.log: {e}")))?;

            console
                .set("log", log_fn)
                .map_err(|e| BundlerError::Ssr(format!("Failed to set console.log: {e}")))?;

            globals
                .set("console", console)
                .map_err(|e| BundlerError::Ssr(format!("Failed to set console global: {e}")))?;

            let is_esm = source.contains("export default")
                || source.contains("export function")
                || source.contains("export const")
                || source.contains("export {");

            if is_esm {
                let (module, promise) = Module::declare(ctx.clone(), "ssr.mjs", source.as_bytes())
                    .catch(&ctx)
                    .map_err(|e| BundlerError::Ssr(format!("ESM module declare failed: {e}")))?
                    .eval()
                    .catch(&ctx)
                    .map_err(|e| BundlerError::Ssr(format!("ESM module eval failed: {e}")))?;
                let _ = promise.finish::<Value<'_>>().catch(&ctx);
                let has_global = globals
                    .get::<_, Value<'_>>("__ssr_render")
                    .map(|v| v.is_function())
                    .unwrap_or(false);
                if !has_global {
                    if let Ok(render_fn) = module.get::<_, Function<'_>>("render") {
                        let _ = globals.set("__ssr_render", render_fn);
                    } else if let Ok(default_fn) = module.get::<_, Function<'_>>("default") {
                        let _ = globals.set("__ssr_render", default_fn);
                    }
                }
            } else {
                ctx.eval::<(), _>(source.as_bytes())
                    .catch(&ctx)
                    .map_err(|e| BundlerError::Ssr(format!("Bundle eval failed: {e}")))?;
            }

            Ok::<_, BundlerError>(())
        })?;

        Ok(SlotEngine {
            runtime,
            ctx,
            generation,
        })
    }

    /// Render a component to HTML, rebuilding the checked-out slot if its generation is stale.
    pub fn render(&self, component: &str, page_json: &str) -> Result<SSRResult> {
        let current_gen = self.generation.load(Ordering::Acquire);
        let cache_key = self.cache_key(component, page_json);

        let expired = if let Ok(cache_guard) = self.cache.read() {
            match cache_guard.get_fresh(&cache_key, current_gen) {
                CacheLookup::Hit(res) => return Ok(res),
                CacheLookup::Expired => true,
                CacheLookup::Miss => false,
            }
        } else {
            false
        };
        if expired && let Ok(mut cache_guard) = self.cache.write() {
            cache_guard.remove_if_stale(&cache_key, current_gen);
        }

        let slot_idx = {
            let mut guard = self
                .available
                .lock()
                .map_err(|_| BundlerError::Poisoned("ssr available"))?;
            let start = Instant::now();
            while guard.is_empty() {
                let elapsed = start.elapsed();
                if elapsed >= self.acquire_timeout {
                    return Err(BundlerError::PoolExhausted);
                }
                let remaining = self.acquire_timeout.saturating_sub(elapsed);
                let (next_guard, timeout_res) = self
                    .condvar
                    .wait_timeout(guard, remaining)
                    .map_err(|_| BundlerError::Poisoned("ssr condvar"))?;
                guard = next_guard;
                if timeout_res.timed_out() && guard.is_empty() {
                    return Err(BundlerError::PoolExhausted);
                }
            }
            guard.pop_front().ok_or(BundlerError::PoolExhausted)?
        };

        let lease = SlotLease {
            pool: self,
            idx: slot_idx,
        };

        let mut slot_guard = self.slots[lease.idx]
            .engine
            .lock()
            .map_err(|_| BundlerError::Ssr("SSR slot mutex poisoned".to_string()))?;

        let needs_rebuild = match slot_guard.as_ref() {
            Some(eng) => eng.generation != current_gen,
            None => true,
        };
        if needs_rebuild {
            let latest_source = self
                .bundle_source
                .read()
                .map_err(|_| BundlerError::Ssr("SSR bundle_source lock poisoned".to_string()))?
                .clone();
            let fresh_engine = Self::create_slot_engine(&latest_source, current_gen)?;
            *slot_guard = Some(fresh_engine);
        }

        let eng = slot_guard
            .as_ref()
            .ok_or_else(|| BundlerError::Ssr("SSR slot unavailable".to_string()))?;

        let deadline = Instant::now() + self.render_timeout;
        eng.runtime
            .set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));

        let render_outcome = eng.ctx.with(|ctx| {
            let globals = ctx.globals();

            let render_fn: Function = globals.get("__ssr_render").catch(&ctx).map_err(|e| {
                BundlerError::Ssr(format!(
                    "__ssr_render not found in SSR bundle. \
                         The bundle must set globalThis.__ssr_render = \
                         function(component, props) {{ ... }}. Error: {e}"
                ))
            })?;

            let json_obj: Object = globals
                .get("JSON")
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("JSON global not available: {e}")))?;

            let parse_fn: Function = json_obj
                .get("parse")
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("JSON.parse not available: {e}")))?;

            let parsed_props: Value = parse_fn
                .call((page_json,))
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("JSON.parse failed: {e}")))?;

            let raw_result: Value<'_> = render_fn
                .call((component, parsed_props))
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("__ssr_render failed: {e}")))?;

            let resolved_val: Value<'_> = if raw_result.is_promise() {
                let promise = raw_result.into_promise().ok_or_else(|| {
                    BundlerError::Ssr("SSR render returned an invalid Promise".to_string())
                })?;
                match promise.finish::<Value<'_>>().catch(&ctx) {
                    Ok(resolved) => resolved,
                    Err(CaughtError::Error(rquickjs::Error::WouldBlock)) => {
                        return Err(BundlerError::Ssr(
                            "SSR render returned an unsettled Promise".to_string(),
                        ));
                    }
                    Err(err) => {
                        return Err(BundlerError::Ssr(format!("__ssr_render failed: {err}")));
                    }
                }
            } else {
                raw_result
            };

            let result: Object = resolved_val.into_object().ok_or_else(|| {
                BundlerError::Ssr(
                    "__ssr_render must return an object with { head, body }".to_string(),
                )
            })?;

            let head_val: Value = result
                .get("head")
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("result.head missing: {e}")))?;

            let mut head = Vec::new();
            if let Some(arr) = head_val.as_array() {
                for i in 0..arr.len() {
                    if let Ok(val) = arr.get::<Value>(i)
                        && let Some(s) = val.as_string()
                        && let Ok(s) = s.to_string()
                    {
                        head.push(s);
                    }
                }
            }

            let body: String = result
                .get("body")
                .catch(&ctx)
                .map_err(|e| BundlerError::Ssr(format!("result.body missing: {e}")))?;

            Ok::<_, BundlerError>(SSRResult { head, body })
        });

        eng.runtime.set_interrupt_handler(None);
        let has_pending_jobs = eng.runtime.is_job_pending();

        if render_outcome.is_err() || has_pending_jobs {
            *slot_guard = None;
        }

        let render_result = match render_outcome {
            Ok(res) => res,
            Err(err) => {
                if Instant::now() >= deadline {
                    return Err(BundlerError::Ssr(format!(
                        "SSR render timed out after {}ms (slot rebuilt): {err}",
                        self.render_timeout.as_millis()
                    )));
                }
                return Err(err);
            }
        };

        drop(slot_guard);
        drop(lease);

        if let Ok(mut cache_guard) = self.cache.write() {
            cache_guard.insert(cache_key, render_result.clone(), current_gen);
        }

        Ok(render_result)
    }

    /// Invalidate the SSR cache and mark all slot contexts as stale.
    pub fn invalidate(&self) {
        if let Ok(new_source) = std::fs::read_to_string(&self.bundle_path)
            && let Ok(mut src_guard) = self.bundle_source.write()
        {
            *src_guard = Arc::from(new_source);
        }

        self.generation.fetch_add(1, Ordering::Release);

        if let Ok(mut cache_guard) = self.cache.write() {
            cache_guard.clear();
        }
    }

    /// Release all QuickJS runtimes and contexts.
    pub fn shutdown(&self) {
        for slot in &self.slots {
            if let Ok(mut guard) = slot.engine.lock() {
                *guard = None;
            }
        }
        if let Ok(mut cache_guard) = self.cache.write() {
            cache_guard.clear();
        }
    }

    /// Return the current generation counter.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Return the number of cached render entries.
    pub fn cache_len(&self) -> usize {
        self.cache.read().map(|c| c.len()).unwrap_or(0)
    }

    fn cache_key(&self, component: &str, page_json: &str) -> RenderCacheKey {
        RenderCacheKey::new(component, page_json)
    }
}

#[pymethods]
impl SSRPool {
    #[new]
    #[pyo3(signature = (bundle_path, pool_size=4, timeout_ms=1000))]
    fn py_new(
        py: Python<'_>,
        bundle_path: &str,
        pool_size: usize,
        timeout_ms: u64,
    ) -> PyResult<Self> {
        Ok(py.detach(|| Self::new_with_timeout(bundle_path, pool_size, timeout_ms))?)
    }

    #[pyo3(name = "render")]
    fn py_render(&self, py: Python<'_>, component: &str, page_json: &str) -> PyResult<SSRResult> {
        let result = py.detach(|| self.render(component, page_json))?;
        Ok(result)
    }

    #[pyo3(name = "invalidate")]
    fn py_invalidate(&self, py: Python<'_>) {
        py.detach(|| self.invalidate());
    }

    #[pyo3(name = "shutdown")]
    fn py_shutdown(&self, py: Python<'_>) {
        py.detach(|| self.shutdown());
    }

    #[getter]
    #[pyo3(name = "generation")]
    fn py_generation(&self) -> u64 {
        self.generation()
    }

    #[getter]
    #[pyo3(name = "cache_len")]
    fn py_cache_len(&self) -> usize {
        self.cache_len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    const MOCK_BUNDLE: &str = r#"
        globalThis.__ssr_render = function(component, props) {
            return {
                head: ["<title>" + (props.title || "Default") + "</title>"],
                body: "<div id='app'><h1>" + component + "</h1><p>" + (props.msg || "") + "</p></div>"
            };
        };
    "#;

    fn create_bundle_file(content: &str) -> NamedTempFile {
        let mut file = NamedTempFile::new().expect("Failed to create temp file");
        file.write_all(content.as_bytes())
            .expect("Failed to write bundle");
        file.flush().expect("Failed to flush bundle");
        file
    }

    #[test]
    fn test_ssr_pool_creation() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 2);
        assert!(pool.is_ok(), "Pool creation failed: {:?}", pool.err());
        let pool = pool.unwrap();
        assert_eq!(pool.generation(), 0);
        assert_eq!(pool.slots.len(), 2);
    }

    #[test]
    fn test_ssr_render_basic() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 2).unwrap();

        let result = pool.render("Home", r#"{"title":"My Page","msg":"Welcome"}"#);
        assert!(result.is_ok(), "Render failed: {:?}", result.err());
        let result = result.unwrap();

        assert_eq!(result.head, vec!["<title>My Page</title>"]);
        assert!(result.body.contains("<h1>Home</h1>"));
        assert!(result.body.contains("<p>Welcome</p>"));
    }

    #[test]
    fn test_ssr_render_cached() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 2).unwrap();

        let props = r#"{"title":"Cached","msg":"First"}"#;
        let res1 = pool.render("App", props).unwrap();
        let res2 = pool.render("App", props).unwrap();

        assert_eq!(res1.head, res2.head);
        assert_eq!(res1.body, res2.body);
        assert_eq!(pool.cache_len(), 1);
    }

    #[test]
    fn test_ssr_cache_key_different_for_different_input() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let key1 = pool.cache_key("Home", r#"{"a":1}"#);
        let key2 = pool.cache_key("About", r#"{"a":1}"#);
        let key3 = pool.cache_key("Home", r#"{"a":2}"#);

        assert_ne!(key1, key2);
        assert_ne!(key1, key3);
        assert_ne!(key2, key3);
    }

    #[test]
    fn test_ssr_missing_render_function() {
        let bundle = create_bundle_file("const x = 42;");
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let result = pool.render("Home", "{}");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err, BundlerError::Ssr(_)),
            "Expected Ssr error, got: {err:?}"
        );
    }

    #[test]
    fn test_ssr_pool_multiple_contexts() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 4).unwrap();

        for i in 0..8 {
            let props = format!(r#"{{"title":"Page {i}","msg":"{i}"}}"#);
            let result = pool.render("Test", &props);
            assert!(result.is_ok(), "Render {i} failed: {:?}", result.err());
        }
    }

    #[test]
    fn test_ssr_invalidate_rebuilds_slot_from_updated_bundle() {
        let mut bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let res1 = pool.render("App", r#"{"title":"v1"}"#).unwrap();
        assert_eq!(res1.head, vec!["<title>v1</title>"]);

        const UPDATED_BUNDLE: &str = r#"
            globalThis.__ssr_render = function(component, props) {
                return {
                    head: ["<title>UPDATED: " + props.title + "</title>"],
                    body: "<div>updated</div>"
                };
            };
        "#;
        bundle.write_all(UPDATED_BUNDLE.as_bytes()).unwrap();
        bundle.flush().unwrap();

        pool.invalidate();
        assert_eq!(pool.generation(), 1);
        assert_eq!(pool.cache_len(), 0);

        let res2 = pool.render("App", r#"{"title":"v2"}"#).unwrap();
        assert_eq!(res2.head, vec!["<title>UPDATED: v2</title>"]);
    }

    #[test]
    fn test_ssr_shutdown_clears_state() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 2).unwrap();

        let _ = pool.render("App", r#"{"title":"test"}"#);
        assert_eq!(pool.cache_len(), 1);

        pool.shutdown();
        assert_eq!(pool.cache_len(), 0);
        for slot in &pool.slots {
            assert!(slot.engine.lock().unwrap().is_none());
        }
    }

    #[test]
    fn test_ssr_pool_concurrent_checkout_waits_for_slot() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = Arc::new(SSRPool::new(bundle.path().to_str().unwrap(), 2).unwrap());

        let mut handles = Vec::new();
        for i in 0..8 {
            let pool_clone = pool.clone();
            handles.push(std::thread::spawn(move || {
                let props = format!(r#"{{"title":"Concurrent {i}","msg":"{i}"}}"#);
                pool_clone.render("App", &props)
            }));
        }

        for h in handles {
            let res = h.join().expect("Thread panicked");
            assert!(res.is_ok(), "Concurrent render failed: {:?}", res.err());
        }
    }

    #[test]
    fn test_ssr_pool_cache_bounded_eviction() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 2).unwrap();

        for i in 0..300 {
            let props = format!(r#"{{"title":"Page {i}","id":{i}}}"#);
            let _ = pool.render("App", &props).unwrap();
        }

        assert!(
            pool.cache_len() <= 256,
            "Cache length {} exceeded bound of 256",
            pool.cache_len()
        );
    }

    #[test]
    fn test_ssr_unsettled_promise_resets_slot_and_recovers() {
        const UNSETTLED_BUNDLE: &str = r#"
            globalThis.__ssr_render = function(component, props) {
                if (component === "Hang") {
                    return new Promise(() => {});
                }
                return {
                    head: ["<title>" + component + "</title>"],
                    body: "<div>" + (props.msg || "ok") + "</div>"
                };
            };
        "#;
        let bundle = create_bundle_file(UNSETTLED_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let err = pool
            .render("Hang", "{}")
            .expect_err("Expected unsettled Promise to fail");
        match &err {
            BundlerError::Ssr(msg) => assert!(
                msg.to_ascii_lowercase().contains("unsettled promise"),
                "Expected unsettled promise error, got: {msg}"
            ),
            other => panic!("Expected BundlerError::Ssr, got: {other:?}"),
        }
        assert!(
            pool.slots[0].engine.lock().unwrap().is_none(),
            "Slot engine should be reset to None after unsettled Promise"
        );
        assert_eq!(pool.cache_len(), 0);

        let recovered = pool
            .render("Home", r#"{"msg":"recovered"}"#)
            .expect("Subsequent render should rebuild slot and succeed");
        assert_eq!(recovered.head, vec!["<title>Home</title>"]);
        assert_eq!(recovered.body, "<div>recovered</div>");
        assert!(pool.slots[0].engine.lock().unwrap().is_some());
    }

    #[test]
    fn test_ssr_runtime_exception_resets_dirty_global_state() {
        const POISON_BUNDLE: &str = r#"
            globalThis.__ssr_render = function(component, props) {
                if (component === "Poison") {
                    globalThis.__poisoned = true;
                    throw new Error("boom after mutating global");
                }
                return {
                    head: [],
                    body: "poisoned=" + (typeof globalThis.__poisoned)
                };
            };
        "#;
        let bundle = create_bundle_file(POISON_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let err = pool
            .render("Poison", "{}")
            .expect_err("Expected runtime exception to fail");
        assert!(
            matches!(err, BundlerError::Ssr(_)),
            "Expected BundlerError::Ssr, got: {err:?}"
        );
        assert!(
            pool.slots[0].engine.lock().unwrap().is_none(),
            "Slot engine should be reset to None after runtime exception"
        );
        assert_eq!(pool.cache_len(), 0);

        let clean = pool
            .render("Clean", "{}")
            .expect("Subsequent render should rebuild a clean slot");
        assert_eq!(clean.body, "poisoned=undefined");
    }

    #[test]
    fn test_ssr_resolved_and_rejected_promises() {
        const ASYNC_BUNDLE: &str = r#"
            globalThis.__ssr_render = async function(component, props) {
                await Promise.resolve();
                if (component === "Reject") {
                    globalThis.__leaked = true;
                    throw new Error("async failure");
                }
                return {
                    head: [],
                    body: "ok:" + (typeof globalThis.__leaked)
                };
            };
        "#;
        let bundle = create_bundle_file(ASYNC_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let ok = pool
            .render("Resolve", "{}")
            .expect("Resolved async render should succeed");
        assert!(ok.head.is_empty());
        assert_eq!(ok.body, "ok:undefined");
        assert!(pool.slots[0].engine.lock().unwrap().is_some());

        let err = pool
            .render("Reject", "{}")
            .expect_err("Rejected promise should fail");
        match &err {
            BundlerError::Ssr(msg) => assert!(
                msg.contains("async failure"),
                "Expected rejected promise message, got: {msg}"
            ),
            other => panic!("Expected BundlerError::Ssr, got: {other:?}"),
        }
        assert!(
            pool.slots[0].engine.lock().unwrap().is_none(),
            "Slot engine should be reset to None after rejected Promise"
        );

        let recovered = pool
            .render("AfterReject", "{}")
            .expect("Render after rejected promise should rebuild slot and succeed");
        assert!(recovered.head.is_empty());
        assert_eq!(recovered.body, "ok:undefined");
    }

    #[test]
    fn test_ssr_dangling_pending_jobs_resets_slot() {
        const ORPHAN_JOB_BUNDLE: &str = r#"
            globalThis.__ssr_render = function(component, props) {
                if (component === "Orphan") {
                    Promise.resolve().then(() => {
                        globalThis.__orphanRan = true;
                    });
                    return { head: [], body: "sync-with-orphan" };
                }
                return {
                    head: [],
                    body: "orphan=" + (typeof globalThis.__orphanRan)
                };
            };
        "#;
        let bundle = create_bundle_file(ORPHAN_JOB_BUNDLE);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();

        let res = pool
            .render("Orphan", "{}")
            .expect("Sync render with orphan microtask should still return its result");
        assert_eq!(res.body, "sync-with-orphan");
        assert!(
            pool.slots[0].engine.lock().unwrap().is_none(),
            "Slot engine should be reset when pending jobs remain after render"
        );

        let next = pool
            .render("Clean", "{}")
            .expect("Next render should rebuild a clean slot");
        assert_eq!(next.body, "orphan=undefined");
    }

    #[test]
    fn test_bounded_render_cache_full_key_equality_and_bounded_order() {
        let mut cache = BoundedRenderCache::new(4, Duration::from_secs(60));
        let k1 = RenderCacheKey::new("a:b", "c");
        let k2 = RenderCacheKey::new("a", "b:c");
        assert_ne!(k1, k2);

        cache.insert(k1.clone(), SSRResult::new(vec![], "first".to_string()), 0);
        cache.insert(k2.clone(), SSRResult::new(vec![], "second".to_string()), 0);
        assert!(matches!(cache.get_fresh(&k1, 0), CacheLookup::Hit(ref r) if r.body == "first"));
        assert!(matches!(cache.get_fresh(&k2, 0), CacheLookup::Hit(ref r) if r.body == "second"));
        assert_eq!(cache.order.len(), 2);

        for i in 0..50 {
            cache.insert(
                k1.clone(),
                SSRResult::new(vec![], format!("overwrite-{i}")),
                0,
            );
            assert!(cache.order.len() <= cache.capacity);
            assert_eq!(cache.order.len(), cache.entries.len());
        }
        assert!(
            matches!(cache.get_fresh(&k1, 0), CacheLookup::Hit(ref r) if r.body == "overwrite-49")
        );

        // Generation mismatch reports Expired and remove_if_stale() removes from both entries and order.
        assert!(matches!(cache.get_fresh(&k1, 1), CacheLookup::Expired));
        cache.remove_if_stale(&k1, 1);
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.order.len(), 1);

        // Stale-generation churn during insert() prunes order alongside entries.
        for i in 0..32 {
            let key = RenderCacheKey::new("Comp", &format!(r#"{{"i":{i}}}"#));
            cache.insert(key, SSRResult::new(vec![], format!("body-{i}")), i as u64);
            assert!(cache.order.len() <= cache.capacity);
            assert_eq!(cache.order.len(), cache.entries.len());
        }

        // TTL expiry reports Expired and remove_if_stale() removes from both entries and order.
        let mut zero_ttl = BoundedRenderCache::new(2, Duration::ZERO);
        let ek = RenderCacheKey::new("Expired", "{}");
        zero_ttl.insert(ek.clone(), SSRResult::new(vec![], "gone".to_string()), 0);
        assert!(matches!(zero_ttl.get_fresh(&ek, 0), CacheLookup::Expired));
        zero_ttl.remove_if_stale(&ek, 0);
        assert!(zero_ttl.entries.is_empty());
        assert!(zero_ttl.order.is_empty());
    }

    #[test]
    fn test_ssr_pool_concurrent_rwlock_cache_hits_and_invalidate() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = Arc::new(SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap());
        let props = r#"{"title":"Shared","msg":"Cached"}"#;

        let initial = pool.render("App", props).unwrap();
        assert_eq!(pool.cache_len(), 1);

        // Hold a shared read guard while concurrent threads also read from cache via render().
        let _read_guard = pool.cache.read().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let pool_clone = Arc::clone(&pool);
            let barrier_clone = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_clone.wait();
                pool_clone.render("App", props).unwrap()
            }));
        }
        for handle in handles {
            let res = handle.join().expect("reader thread panicked");
            assert_eq!(res.head, initial.head);
            assert_eq!(res.body, initial.body);
        }
        drop(_read_guard);

        pool.invalidate();
        assert_eq!(pool.generation(), 1);
        assert_eq!(pool.cache_len(), 0);
    }
}
