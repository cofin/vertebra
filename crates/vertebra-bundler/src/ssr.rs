//! QuickJS SSR pool for server-side rendering with per-slot runtimes and atomic generation reload.
//!
//! Each `SsrSlot` owns an independent QuickJS `(Runtime, Context)` pair so concurrent
//! worker threads never contend on a shared `Runtime` lock and stale slots are rebuilt
//! in-place when `invalidate()` increments the pool generation counter.

use crate::errors::{BundlerError, Result};
use pyo3::prelude::*;
use rquickjs::function::Rest;
use rquickjs::{
    CatchResultExt, CaughtError, Context, Function, Module, Object, Persistent, Runtime,
    String as JsString, Value,
};
use rustc_hash::FxHashMap;
use std::borrow::Borrow;
use std::collections::VecDeque;
use std::hash::{Hash, Hasher};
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

const DEFAULT_SSR_CACHE_CAPACITY: usize = 256;
const DEFAULT_SSR_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_SSR_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_SSR_POOL_SIZE: usize = 64;
const MAX_SSR_TIMEOUT_MS: u64 = 86_400_000;
const MAX_SSR_STACK_SIZE: usize = 1024 * 1024;
const MAX_SSR_CONSOLE_LOG_BYTES: usize = 4096;

fn sanitize_ssr_console_line(raw: &str) -> String {
    let mut sanitized = String::with_capacity(raw.len().min(MAX_SSR_CONSOLE_LOG_BYTES));
    for ch in raw.chars() {
        if ch.is_control() {
            continue;
        }
        if sanitized.len() + ch.len_utf8() > MAX_SSR_CONSOLE_LOG_BYTES {
            sanitized.push_str("...");
            break;
        }
        sanitized.push(ch);
    }
    sanitized
}

trait RenderCacheKeyRef {
    fn parts(&self) -> (&str, &str);
}

#[derive(Clone, Debug)]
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

impl RenderCacheKeyRef for RenderCacheKey {
    fn parts(&self) -> (&str, &str) {
        (&self.component, &self.page_json)
    }
}

impl RenderCacheKeyRef for (&str, &str) {
    fn parts(&self) -> (&str, &str) {
        *self
    }
}

impl PartialEq for RenderCacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for RenderCacheKey {}

impl Hash for RenderCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn RenderCacheKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn RenderCacheKeyRef + '_ {}

impl Hash for dyn RenderCacheKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl<'a> Borrow<dyn RenderCacheKeyRef + 'a> for RenderCacheKey {
    fn borrow(&self) -> &(dyn RenderCacheKeyRef + 'a) {
        self
    }
}

fn render_entry_bytes(component: &str, page_json: &str, result: &SSRResult) -> usize {
    let head_bytes = result
        .head
        .iter()
        .fold(0usize, |acc, tag| acc.saturating_add(tag.len()));
    component
        .len()
        .saturating_add(page_json.len())
        .saturating_add(result.body.len())
        .saturating_add(head_bytes)
}

/// Cached render entry with TTL, byte-size, and queue sequence tracking.
#[derive(Clone)]
struct CachedRender {
    result: SSRResult,
    created_at: Instant,
    generation: u64,
    byte_size: usize,
    seq: u64,
}

enum CacheLookup {
    Hit(SSRResult),
    Expired,
    Miss,
}

struct BoundedRenderCache {
    entries: FxHashMap<RenderCacheKey, CachedRender>,
    order: VecDeque<(u64, RenderCacheKey)>,
    next_seq: u64,
    capacity: usize,
    max_bytes: usize,
    total_bytes: usize,
    highest_generation: u64,
    ttl: Duration,
}

impl BoundedRenderCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self::with_max_bytes(capacity, DEFAULT_SSR_CACHE_MAX_BYTES, ttl)
    }

    fn with_max_bytes(capacity: usize, max_bytes: usize, ttl: Duration) -> Self {
        Self {
            entries: FxHashMap::with_capacity_and_hasher(capacity, Default::default()),
            order: VecDeque::with_capacity(capacity),
            next_seq: 0,
            capacity,
            max_bytes,
            total_bytes: 0,
            highest_generation: 0,
            ttl,
        }
    }

    fn get_fresh(&self, component: &str, page_json: &str, generation: u64) -> CacheLookup {
        let lookup = (component, page_json);
        if let Some(entry) = self.entries.get(&lookup as &dyn RenderCacheKeyRef) {
            if entry.created_at.elapsed() >= self.ttl || entry.generation < generation {
                return CacheLookup::Expired;
            }
            if entry.generation == generation {
                return CacheLookup::Hit(entry.result.clone());
            }
            return CacheLookup::Miss;
        }
        CacheLookup::Miss
    }

    fn maybe_compact_order(&mut self) {
        if self.order.len() > self.capacity.saturating_mul(4) {
            self.order
                .retain(|(seq, key)| self.entries.get(key).is_some_and(|entry| entry.seq == *seq));
        }
    }

    fn remove_if_stale(&mut self, component: &str, page_json: &str, generation: u64) {
        let lookup = (component, page_json);
        let key_ref: &dyn RenderCacheKeyRef = &lookup;
        let is_stale = self
            .entries
            .get(key_ref)
            .is_some_and(|e| e.generation < generation || e.created_at.elapsed() >= self.ttl);
        if is_stale && let Some(removed) = self.entries.remove(key_ref) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.byte_size);
            self.maybe_compact_order();
        }
    }

    fn insert(&mut self, component: &str, page_json: &str, result: &SSRResult, generation: u64) {
        if self.capacity == 0 || self.max_bytes == 0 || generation < self.highest_generation {
            return;
        }

        let lookup = (component, page_json);
        let key_ref: &dyn RenderCacheKeyRef = &lookup;
        if let Some(existing) = self.entries.get(key_ref) {
            if existing.generation > generation {
                return;
            }
            if let Some(removed) = self.entries.remove(key_ref) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.byte_size);
            }
        }

        let entry_bytes = render_entry_bytes(component, page_json, result);
        if entry_bytes > self.max_bytes {
            self.maybe_compact_order();
            return;
        }

        self.highest_generation = self.highest_generation.max(generation);

        if self.entries.len() >= self.capacity
            || self.total_bytes.saturating_add(entry_bytes) > self.max_bytes
        {
            let ttl = self.ttl;
            let total_bytes = &mut self.total_bytes;
            self.entries.retain(|_, v| {
                let keep = v.generation >= generation && v.created_at.elapsed() < ttl;
                if !keep {
                    *total_bytes = total_bytes.saturating_sub(v.byte_size);
                }
                keep
            });

            while self.entries.len() >= self.capacity
                || self.total_bytes.saturating_add(entry_bytes) > self.max_bytes
            {
                if let Some((seq, oldest_key)) = self.order.pop_front() {
                    let is_live = self
                        .entries
                        .get(&oldest_key)
                        .is_some_and(|entry| entry.seq == seq);
                    if is_live && let Some(removed) = self.entries.remove(&oldest_key) {
                        self.total_bytes = self.total_bytes.saturating_sub(removed.byte_size);
                    }
                } else {
                    self.entries.clear();
                    self.total_bytes = 0;
                    break;
                }
            }
        }

        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        let key = RenderCacheKey::new(component, page_json);
        self.entries.insert(
            key.clone(),
            CachedRender {
                result: result.clone(),
                created_at: Instant::now(),
                generation,
                byte_size: entry_bytes,
                seq,
            },
        );
        self.total_bytes = self.total_bytes.saturating_add(entry_bytes);
        self.order.push_back((seq, key));
        self.maybe_compact_order();
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.total_bytes = 0;
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Independent QuickJS runtime + context pair owned by a single pool slot.
struct SlotEngine {
    // Declared before `ctx` and `runtime` so persistent handles drop first.
    render_fn: Option<Persistent<Function<'static>>>,
    custom_json_parse: Option<Persistent<Function<'static>>>,
    ctx: Context,
    runtime: Runtime,
    generation: u64,
}

// SAFETY: `rquickjs` is compiled with the `parallel` feature so `Runtime` and
// `Context` are `Send`, and `Context::with` locks the runtime mutex and calls
// `update_stack_top()` on entry. Each `SsrSlot` is checked out exclusively via
// `Condvar` before locking its internal `Mutex<Option<SlotEngine>>`, so neither
// the runtime/context nor `render_fn` (dropped before `ctx` and `runtime`) is
// ever accessed concurrently by two threads.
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
        let resolved_size = pool_size.clamp(1, MAX_SSR_POOL_SIZE);
        let render_timeout = Duration::from_millis(timeout_ms.clamp(1, MAX_SSR_TIMEOUT_MS));
        let path_buf = PathBuf::from(bundle_path);
        let source_raw = std::fs::read_to_string(&path_buf).map_err(BundlerError::Io)?;
        let bundle_source: Arc<str> = Arc::from(source_raw);

        let mut slots = Vec::with_capacity(resolved_size);
        let mut available = VecDeque::with_capacity(resolved_size);

        for i in 0..resolved_size {
            let engine = Self::create_slot_engine(&bundle_source, 0, render_timeout)?;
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
            render_timeout,
            cache: RwLock::new(BoundedRenderCache::new(
                DEFAULT_SSR_CACHE_CAPACITY,
                DEFAULT_SSR_CACHE_TTL,
            )),
        })
    }

    fn create_slot_engine(
        source: &str,
        generation: u64,
        eval_timeout: Duration,
    ) -> Result<SlotEngine> {
        let runtime = Runtime::new()
            .map_err(|e| BundlerError::Ssr(format!("Failed to create QuickJS runtime: {e}")))?;
        runtime.set_memory_limit(256 * 1024 * 1024);
        runtime.set_max_stack_size(MAX_SSR_STACK_SIZE);

        let ctx = Context::full(&runtime)
            .map_err(|e| BundlerError::Ssr(format!("Failed to create context: {e}")))?;

        let deadline = Instant::now().checked_add(eval_timeout).ok_or_else(|| {
            BundlerError::Ssr(format!(
                "SSR bundle evaluation timeout ({}ms) overflows monotonic clock",
                eval_timeout.as_millis()
            ))
        })?;
        runtime.set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));

        let eval_outcome = ctx.with(|ctx| {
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
                let line = sanitize_ssr_console_line(&parts.join(" "));
                eprintln!("[ssr] {line}");
            })
            .map_err(|e| BundlerError::Ssr(format!("Failed to create console.log: {e}")))?;

            console
                .set("log", log_fn)
                .map_err(|e| BundlerError::Ssr(format!("Failed to set console.log: {e}")))?;

            globals
                .set("console", console)
                .map_err(|e| BundlerError::Ssr(format!("Failed to set console global: {e}")))?;

            let orig_json_parse: Option<Value<'_>> = globals
                .get::<_, Object<'_>>("JSON")
                .ok()
                .and_then(|json| json.get::<_, Value<'_>>("parse").ok());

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
                match promise.finish::<Value<'_>>().catch(&ctx) {
                    Ok(_) => {}
                    Err(CaughtError::Error(rquickjs::Error::WouldBlock)) => {
                        return Err(BundlerError::Ssr(
                            "ESM module top-level evaluation returned an unsettled Promise"
                                .to_string(),
                        ));
                    }
                    Err(err) => {
                        return Err(BundlerError::Ssr(format!("ESM module eval failed: {err}")));
                    }
                }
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

            let render_fn = globals
                .get::<_, Function<'_>>("__ssr_render")
                .ok()
                .map(|f| Persistent::save(&ctx, f));

            let curr_json_parse: Option<Function<'_>> = globals
                .get::<_, Object<'_>>("JSON")
                .ok()
                .and_then(|json| json.get::<_, Function<'_>>("parse").ok());
            let custom_json_parse = match (orig_json_parse, curr_json_parse) {
                (Some(orig), Some(curr)) if &orig != curr.as_value() => {
                    Some(Persistent::save(&ctx, curr))
                }
                _ => None,
            };

            Ok::<_, BundlerError>((render_fn, custom_json_parse))
        });

        runtime.set_interrupt_handler(None);
        let (render_fn, custom_json_parse) = match eval_outcome {
            Ok(handles) => handles,
            Err(err) => {
                if Instant::now() >= deadline {
                    return Err(BundlerError::Ssr(format!(
                        "SSR bundle evaluation timed out after {}ms: {err}",
                        eval_timeout.as_millis()
                    )));
                }
                return Err(err);
            }
        };

        Ok(SlotEngine {
            render_fn,
            custom_json_parse,
            ctx,
            runtime,
            generation,
        })
    }

    /// Render a component to HTML, rebuilding the checked-out slot if its generation is stale.
    pub fn render(&self, component: &str, page_json: &str) -> Result<SSRResult> {
        let current_gen = self.generation.load(Ordering::Acquire);

        let expired = if let Ok(cache_guard) = self.cache.read() {
            match cache_guard.get_fresh(component, page_json, current_gen) {
                CacheLookup::Hit(res) => return Ok(res),
                CacheLookup::Expired => true,
                CacheLookup::Miss => false,
            }
        } else {
            false
        };
        if expired && let Ok(mut cache_guard) = self.cache.write() {
            cache_guard.remove_if_stale(component, page_json, current_gen);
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
            let fresh_engine =
                Self::create_slot_engine(&latest_source, current_gen, self.render_timeout)?;
            *slot_guard = Some(fresh_engine);
        }

        let eng = slot_guard
            .as_ref()
            .ok_or_else(|| BundlerError::Ssr("SSR slot unavailable".to_string()))?;

        let deadline = Instant::now()
            .checked_add(self.render_timeout)
            .ok_or_else(|| {
                BundlerError::Ssr(format!(
                    "SSR render timeout ({}ms) overflows monotonic clock",
                    self.render_timeout.as_millis()
                ))
            })?;
        eng.runtime
            .set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));

        let render_outcome = eng.ctx.with(|ctx| {
            let render_fn: Function<'_> = match eng.render_fn.clone() {
                Some(saved) => saved.restore(&ctx).map_err(|e| {
                    BundlerError::Ssr(format!("Failed to restore __ssr_render: {e}"))
                })?,
                None => {
                    let globals = ctx.globals();
                    globals.get("__ssr_render").catch(&ctx).map_err(|e| {
                        BundlerError::Ssr(format!(
                            "__ssr_render not found in SSR bundle. \
                                 The bundle must set globalThis.__ssr_render = \
                                 function(component, props) {{ ... }}. Error: {e}"
                        ))
                    })?
                }
            };

            let parsed_props: Value<'_> = match eng.custom_json_parse.clone() {
                Some(saved) => {
                    let parse_fn = saved.restore(&ctx).map_err(|e| {
                        BundlerError::Ssr(format!("Failed to restore JSON.parse: {e}"))
                    })?;
                    parse_fn
                        .call((page_json,))
                        .catch(&ctx)
                        .map_err(|e| BundlerError::Ssr(format!("JSON.parse failed: {e}")))?
                }
                None => ctx
                    .json_parse(page_json)
                    .catch(&ctx)
                    .map_err(|e| BundlerError::Ssr(format!("JSON.parse failed: {e}")))?,
            };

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

        if let Ok(mut cache_guard) = self.cache.write()
            && self.generation.load(Ordering::Acquire) == current_gen
        {
            cache_guard.insert(component, page_json, &render_result, current_gen);
        }

        Ok(render_result)
    }

    /// Invalidate the SSR cache and mark all slot contexts as stale.
    pub fn invalidate(&self) {
        let Ok(new_source) = std::fs::read_to_string(&self.bundle_path) else {
            return;
        };
        let Ok(mut src_guard) = self.bundle_source.write() else {
            return;
        };
        *src_guard = Arc::from(new_source);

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
        let key1 = RenderCacheKey::new("Home", r#"{"a":1}"#);
        let key2 = RenderCacheKey::new("About", r#"{"a":1}"#);
        let key3 = RenderCacheKey::new("Home", r#"{"a":2}"#);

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

        cache.insert("a:b", "c", &SSRResult::new(vec![], "first".to_string()), 0);
        cache.insert("a", "b:c", &SSRResult::new(vec![], "second".to_string()), 0);
        assert!(
            matches!(cache.get_fresh("a:b", "c", 0), CacheLookup::Hit(ref r) if r.body == "first")
        );
        assert!(
            matches!(cache.get_fresh("a", "b:c", 0), CacheLookup::Hit(ref r) if r.body == "second")
        );
        assert_eq!(cache.order.len(), 2);

        for i in 0..50 {
            cache.insert(
                "a:b",
                "c",
                &SSRResult::new(vec![], format!("overwrite-{i}")),
                0,
            );
            assert!(cache.order.len() <= cache.capacity * 4);
            assert!(cache.entries.len() <= cache.capacity);
        }
        assert!(
            matches!(cache.get_fresh("a:b", "c", 0), CacheLookup::Hit(ref r) if r.body == "overwrite-49")
        );

        // Generation mismatch reports Expired and remove_if_stale() removes the entry
        // while keeping lazy queue growth bounded.
        assert!(matches!(
            cache.get_fresh("a:b", "c", 1),
            CacheLookup::Expired
        ));
        cache.remove_if_stale("a:b", "c", 1);
        assert_eq!(cache.entries.len(), 1);
        assert!(cache.order.len() <= cache.capacity * 4);

        // Stale-generation churn during insert() keeps lazy queue growth bounded.
        for i in 0..32 {
            let props = format!(r#"{{"i":{i}}}"#);
            cache.insert(
                "Comp",
                &props,
                &SSRResult::new(vec![], format!("body-{i}")),
                i as u64,
            );
            assert!(cache.order.len() <= cache.capacity * 4);
            assert!(cache.entries.len() <= cache.capacity);
        }

        // TTL expiry reports Expired and remove_if_stale() removes the live entry
        // while stale queue entries are skipped lazily on future pops or compaction.
        let mut zero_ttl = BoundedRenderCache::new(2, Duration::ZERO);
        zero_ttl.insert(
            "Expired",
            "{}",
            &SSRResult::new(vec![], "gone".to_string()),
            0,
        );
        assert!(matches!(
            zero_ttl.get_fresh("Expired", "{}", 0),
            CacheLookup::Expired
        ));
        zero_ttl.remove_if_stale("Expired", "{}", 0);
        assert!(zero_ttl.entries.is_empty());
        assert_eq!(zero_ttl.total_bytes, 0);
        assert!(zero_ttl.order.len() <= zero_ttl.capacity * 4);

        // Overwriting a key leaves an old seq tag at the front of `order`; eviction must skip it
        // without removing the newer live value for that same key.
        let mut evict_cache = BoundedRenderCache::new(3, Duration::from_secs(60));
        evict_cache.insert("A", "{}", &SSRResult::new(vec![], "old-a".to_string()), 0);
        evict_cache.insert("B", "{}", &SSRResult::new(vec![], "b".to_string()), 0);
        evict_cache.insert("A", "{}", &SSRResult::new(vec![], "new-a".to_string()), 0);
        evict_cache.insert("C", "{}", &SSRResult::new(vec![], "c".to_string()), 0);
        evict_cache.insert("D", "{}", &SSRResult::new(vec![], "d".to_string()), 0);
        assert_eq!(evict_cache.len(), 3);
        assert!(
            matches!(evict_cache.get_fresh("A", "{}", 0), CacheLookup::Hit(ref r) if r.body == "new-a")
        );
        assert!(matches!(
            evict_cache.get_fresh("B", "{}", 0),
            CacheLookup::Miss
        ));
    }

    #[test]
    fn test_bounded_render_cache_rejects_stale_generation_and_enforces_byte_cap() {
        let mut cache = BoundedRenderCache::new(2, Duration::from_secs(60));
        cache.insert("A", "{}", &SSRResult::new(vec![], "fresh-a".to_string()), 1);
        cache.insert("B", "{}", &SSRResult::new(vec![], "fresh-b".to_string()), 1);

        // A lagging gen=0 reader must not mark or evict a fresh gen=1 entry.
        assert!(matches!(cache.get_fresh("A", "{}", 0), CacheLookup::Miss));
        cache.remove_if_stale("A", "{}", 0);
        assert!(
            matches!(cache.get_fresh("A", "{}", 1), CacheLookup::Hit(ref r) if r.body == "fresh-a")
        );

        // A lagging gen=0 insert must neither overwrite an existing key nor wipe/evict gen=1 entries.
        cache.insert("A", "{}", &SSRResult::new(vec![], "stale-a".to_string()), 0);
        cache.insert("C", "{}", &SSRResult::new(vec![], "stale-c".to_string()), 0);
        assert_eq!(cache.len(), 2);
        assert!(
            matches!(cache.get_fresh("A", "{}", 1), CacheLookup::Hit(ref r) if r.body == "fresh-a")
        );
        assert!(
            matches!(cache.get_fresh("B", "{}", 1), CacheLookup::Hit(ref r) if r.body == "fresh-b")
        );
        assert!(matches!(cache.get_fresh("C", "{}", 0), CacheLookup::Miss));

        // Byte cap evicts oldest entries and skips oversized items without clearing unrelated entries.
        let mut byte_cache = BoundedRenderCache::with_max_bytes(16, 20, Duration::from_secs(60));
        let res_6 = SSRResult::new(vec!["h".to_string()], "12345".to_string());
        // Entry size: "k1"(2) + "{}"(2) + head(1) + body(5) = 10 bytes.
        byte_cache.insert("k1", "{}", &res_6, 0);
        byte_cache.insert("k2", "{}", &res_6, 0);
        assert_eq!(byte_cache.total_bytes, 20);
        assert_eq!(byte_cache.len(), 2);

        byte_cache.insert("k3", "{}", &res_6, 0);
        assert_eq!(byte_cache.total_bytes, 20);
        assert!(matches!(
            byte_cache.get_fresh("k1", "{}", 0),
            CacheLookup::Miss
        ));
        assert!(matches!(
            byte_cache.get_fresh("k2", "{}", 0),
            CacheLookup::Hit(_)
        ));
        assert!(matches!(
            byte_cache.get_fresh("k3", "{}", 0),
            CacheLookup::Hit(_)
        ));

        let huge = SSRResult::new(vec![], "x".repeat(32));
        byte_cache.insert("huge", "{}", &huge, 0);
        assert_eq!(byte_cache.len(), 2);
        assert_eq!(byte_cache.total_bytes, 20);

        // Overwriting an existing key with an oversized render drops the stale value.
        byte_cache.insert("k2", "{}", &huge, 0);
        assert_eq!(byte_cache.len(), 1);
        assert_eq!(byte_cache.total_bytes, 10);
        assert!(matches!(
            byte_cache.get_fresh("k2", "{}", 0),
            CacheLookup::Miss
        ));

        byte_cache.clear();
        assert_eq!(byte_cache.total_bytes, 0);
        assert_eq!(byte_cache.len(), 0);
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

    #[test]
    fn test_ssr_pool_in_flight_render_does_not_cache_after_invalidate() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = Arc::new(SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap());

        // Hold slot 0's engine lock so the worker records generation 0, misses the cache,
        // pops slot 0, and pauses before finishing the render.
        let slot_guard = pool.slots[0].engine.lock().unwrap();
        let worker_pool = Arc::clone(&pool);
        let handle = std::thread::spawn(move || worker_pool.render("App", r#"{"msg":"old"}"#));

        let deadline = Instant::now() + Duration::from_secs(5);
        while !pool.available.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "worker did not acquire slot 0 before deadline"
            );
            std::thread::yield_now();
        }

        pool.invalidate();
        assert_eq!(pool.generation(), 1);
        drop(slot_guard);

        let res = handle.join().expect("worker panicked").expect("render ok");
        assert!(res.body.contains("old"));
        assert_eq!(pool.cache_len(), 0);
    }

    #[test]
    fn test_ssr_invalidate_preserves_generation_when_bundle_unreadable() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let bundle_path = bundle.path().to_path_buf();
        let pool = SSRPool::new(bundle_path.to_str().unwrap(), 1).unwrap();
        let _ = pool.render("App", r#"{"title":"v1"}"#).unwrap();
        assert_eq!(pool.generation(), 0);
        assert_eq!(pool.cache_len(), 1);

        drop(bundle);
        assert!(!bundle_path.exists());
        pool.invalidate();
        assert_eq!(pool.generation(), 0);
        assert_eq!(pool.cache_len(), 1);
    }

    #[test]
    fn test_ssr_pool_huge_timeout_ms_clamps_without_panicking() {
        let bundle = create_bundle_file(MOCK_BUNDLE);
        let pool = SSRPool::new_with_timeout(bundle.path().to_str().unwrap(), 1, u64::MAX)
            .expect("u64::MAX timeout_ms must not panic");
        assert_eq!(
            pool.render_timeout,
            Duration::from_millis(MAX_SSR_TIMEOUT_MS)
        );
        let res = pool
            .render("App", r#"{"title":"MaxTimeout","msg":"ok"}"#)
            .expect("render with clamped timeout succeeds");
        assert!(res.body.contains("ok"));

        let err = SSRPool::create_slot_engine(MOCK_BUNDLE, 0, Duration::MAX)
            .err()
            .expect("Duration::MAX must fail with BundlerError::Ssr instead of panicking");
        assert!(matches!(err, BundlerError::Ssr(_)));
    }

    #[test]
    fn test_ssr_pool_honors_custom_global_json_parse_override() {
        let bundle_src = r#"
            const origParse = globalThis.JSON.parse;
            globalThis.JSON.parse = function(text) {
                const parsed = origParse(text);
                parsed.__custom_parsed = true;
                return parsed;
            };
            globalThis.__ssr_render = function(component, props) {
                return { head: [], body: props.__custom_parsed ? "custom-ok" : "native-only" };
            };
        "#;
        let bundle = create_bundle_file(bundle_src);
        let pool = SSRPool::new(bundle.path().to_str().unwrap(), 1).unwrap();
        let res = pool.render("App", r#"{"x":1}"#).unwrap();
        assert_eq!(res.body, "custom-ok");
    }
}
