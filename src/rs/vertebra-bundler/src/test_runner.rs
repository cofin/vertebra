//! Embedded Oxc + QuickJS JavaScript/TypeScript test runner.
//!
//! Strips TypeScript and JSX in-memory via Oxc, resolves relative imports,
//! configured path aliases, and `node_modules` ESM packages via a custom
//! QuickJS module loader, injects a zero-dependency BDD test harness
//! (`describe`, `it`, `test`, lifecycle hooks, `expect`, `mock.fn`), drains
//! async Promises with per-test interrupt timeouts, and executes test files
//! in parallel across isolated QuickJS runtimes inside `py.detach(...)`.

use crate::errors::{BundlerError, Result};
use oxc_allocator::Allocator;
use oxc_codegen::Codegen;
use oxc_parser::Parser;
use oxc_semantic::SemanticBuilder;
use oxc_span::SourceType;
use oxc_transformer::{JsxOptions, JsxRuntime, TransformOptions, Transformer};
use pyo3::prelude::*;
use rquickjs::loader::{ImportAttributes, Loader, Resolver};
use rquickjs::{
    CatchResultExt, CaughtError, Context, Ctx, Error as QjsError, Function, Module, Object,
    Runtime, Value,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const TEST_HARNESS_JS: &str = r#"
(function () {
  const formatError = (err) => {
    if (err instanceof Error) {
      const header = `${err.name || "Error"}: ${err.message || ""}`;
      if (!err.stack) return header;
      return err.message && err.stack.includes(err.message)
        ? err.stack
        : `${header}\n${err.stack}`;
    }
    return String(err);
  };

  const safeStringify = (value) => {
    if (typeof value === "string") return value;
    if (typeof value === "symbol") return value.toString();
    if (typeof value === "function") return `[Function ${value.name || "anonymous"}]`;
    if (value instanceof Error) return formatError(value);
    if (value instanceof RegExp) return value.toString();
    if (value instanceof Date) return value.toISOString();
    try {
      const seen = new WeakSet();
      return JSON.stringify(value, (_k, v) => {
        if (typeof v === "bigint") return `${v}n`;
        if (typeof v === "object" && v !== null) {
          if (seen.has(v)) return "[Circular]";
          seen.add(v);
        }
        return v;
      });
    } catch (_e) {
      return String(value);
    }
  };

  globalThis.__vertebra_jsx = {
    Fragment: Symbol.for("vertebra.fragment"),
    createElement(type, props, ...children) {
      if (globalThis.React && typeof globalThis.React.createElement === "function") {
        return globalThis.React.createElement(type, props, ...children);
      }
      const flat = [];
      const pushChild = (c) => {
        if (Array.isArray(c)) {
          for (const item of c) pushChild(item);
        } else if (c !== null && c !== undefined && typeof c !== "boolean") {
          flat.push(c);
        }
      };
      for (const child of children) pushChild(child);
      if (typeof type === "function") {
        return type({ ...(props || {}), children: flat });
      }
      return { type, props: props || {}, children: flat };
    },
  };

  let capturedLogs = [];
  const capture = (level) => (...args) => {
    const line = args.map((a) => (typeof a === "string" ? a : safeStringify(a))).join(" ");
    capturedLogs.push(level === "log" ? line : `[${level}] ${line}`);
  };
  globalThis.console = {
    log: capture("log"),
    info: capture("info"),
    warn: capture("warn"),
    error: capture("error"),
    debug: capture("debug"),
  };

  const makeSuite = (name, parent, only, skip) => ({
    name,
    parent,
    only: Boolean(only),
    skip: Boolean(skip),
    suites: [],
    tests: [],
    beforeAll: [],
    afterAll: [],
    beforeEach: [],
    afterEach: [],
  });

  const rootSuite = makeSuite("", null, false, false);
  let currentSuite = rootSuite;

  const describeImpl = (name, fn, opts = {}) => {
    const child = makeSuite(
      String(name),
      currentSuite,
      opts.only || currentSuite.only,
      opts.skip || currentSuite.skip,
    );
    currentSuite.suites.push(child);
    const prev = currentSuite;
    currentSuite = child;
    try {
      fn();
    } finally {
      currentSuite = prev;
    }
  };
  const describe = (name, fn) => describeImpl(name, fn);
  describe.skip = (name, fn) => describeImpl(name, fn, { skip: true });
  describe.only = (name, fn) => describeImpl(name, fn, { only: true });

  const testImpl = (name, fn, opts = {}) => {
    currentSuite.tests.push({
      name: String(name),
      fn: typeof fn === "function" ? fn : () => {},
      skip: Boolean(opts.skip || currentSuite.skip || typeof fn !== "function"),
      only: Boolean(opts.only || currentSuite.only),
    });
  };
  const test = (name, fn) => testImpl(name, fn);
  test.skip = (name, fn) => testImpl(name, fn, { skip: true });
  test.only = (name, fn) => testImpl(name, fn, { only: true });

  const it = (name, fn) => testImpl(name, fn);
  it.skip = test.skip;
  it.only = test.only;

  const beforeAll = (fn) => currentSuite.beforeAll.push(fn);
  const afterAll = (fn) => currentSuite.afterAll.push(fn);
  const beforeEach = (fn) => currentSuite.beforeEach.push(fn);
  const afterEach = (fn) => currentSuite.afterEach.push(fn);

  globalThis.describe = describe;
  globalThis.it = it;
  globalThis.test = test;
  globalThis.beforeAll = beforeAll;
  globalThis.afterAll = afterAll;
  globalThis.beforeEach = beforeEach;
  globalThis.afterEach = afterEach;

  const deepEqual = (a, b, strict) => {
    if (Object.is(a, b)) return true;
    if (a === null || b === null || typeof a !== "object" || typeof b !== "object") {
      return false;
    }
    if (strict && Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) {
      return false;
    }
    if (a instanceof Date && b instanceof Date) {
      return Object.is(a.getTime(), b.getTime());
    }
    if (a instanceof RegExp && b instanceof RegExp) {
      return a.source === b.source && a.flags === b.flags;
    }
    if (a instanceof Map && b instanceof Map) {
      if (a.size !== b.size) return false;
      for (const [k, v] of a.entries()) {
        if (!b.has(k) || !deepEqual(v, b.get(k), strict)) return false;
      }
      return true;
    }
    if (a instanceof Set && b instanceof Set) {
      if (a.size !== b.size) return false;
      for (const v of a.values()) {
        if (!b.has(v)) return false;
      }
      return true;
    }
    if (Array.isArray(a) || Array.isArray(b)) {
      if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
      for (let i = 0; i < a.length; i++) {
        if (strict && ((i in a) !== (i in b))) return false;
        if (!deepEqual(a[i], b[i], strict)) return false;
      }
      return true;
    }
    const keysA = Object.keys(a).filter((k) => strict || a[k] !== undefined);
    const keysB = Object.keys(b).filter((k) => strict || b[k] !== undefined);
    if (keysA.length !== keysB.length) return false;
    for (const k of keysA) {
      if (!Object.prototype.hasOwnProperty.call(b, k)) return false;
      if (!deepEqual(a[k], b[k], strict)) return false;
    }
    return true;
  };

  const matchError = (err, expected) => {
    if (expected === undefined) return true;
    const msg = err instanceof Error ? err.message : String(err);
    if (typeof expected === "string") return msg.includes(expected);
    if (expected instanceof RegExp) return expected.test(msg);
    if (typeof expected === "function") return err instanceof expected;
    return deepEqual(err, expected, false);
  };

  const buildMatchers = (actual, negated, isRejectedValue) => {
    const assertCond = (pass, message) => {
      const ok = negated ? !pass : pass;
      if (!ok) {
        throw new Error(negated ? `Expected NOT: ${message}` : message);
      }
    };

    const matchers = {
      toBe(expected) {
        assertCond(
          Object.is(actual, expected),
          `Expected ${safeStringify(actual)} to be ${safeStringify(expected)}`,
        );
      },
      toEqual(expected) {
        assertCond(
          deepEqual(actual, expected, false),
          `Expected ${safeStringify(actual)} to equal ${safeStringify(expected)}`,
        );
      },
      toStrictEqual(expected) {
        assertCond(
          deepEqual(actual, expected, true),
          `Expected ${safeStringify(actual)} to strictly equal ${safeStringify(expected)}`,
        );
      },
      toBeTruthy() {
        assertCond(Boolean(actual), `Expected ${safeStringify(actual)} to be truthy`);
      },
      toBeFalsy() {
        assertCond(!actual, `Expected ${safeStringify(actual)} to be falsy`);
      },
      toBeNull() {
        assertCond(actual === null, `Expected ${safeStringify(actual)} to be null`);
      },
      toBeUndefined() {
        assertCond(actual === undefined, `Expected ${safeStringify(actual)} to be undefined`);
      },
      toBeDefined() {
        assertCond(actual !== undefined, `Expected ${safeStringify(actual)} to be defined`);
      },
      toContain(item) {
        let pass = false;
        if (typeof actual === "string") {
          pass = actual.includes(String(item));
        } else if (Array.isArray(actual)) {
          pass = actual.includes(item);
        } else if (actual instanceof Set) {
          pass = actual.has(item);
        }
        assertCond(
          pass,
          `Expected ${safeStringify(actual)} to contain ${safeStringify(item)}`,
        );
      },
      toHaveLength(expected) {
        const len = actual != null ? actual.length : undefined;
        assertCond(
          len === expected,
          `Expected length ${safeStringify(expected)}, received ${safeStringify(len)}`,
        );
      },
      toThrow(expected) {
        if (isRejectedValue) {
          assertCond(
            matchError(actual, expected),
            `Expected rejected value ${safeStringify(actual)} to match ${safeStringify(expected)}`,
          );
          return;
        }
        if (typeof actual !== "function") {
          throw new Error("toThrow() expects a function");
        }
        let threw = false;
        let caught;
        try {
          actual();
        } catch (err) {
          threw = true;
          caught = err;
        }
        const pass = threw && matchError(caught, expected);
        assertCond(
          pass,
          threw
            ? `Expected function to throw ${safeStringify(expected)}, got ${safeStringify(caught)}`
            : `Expected function to throw${expected !== undefined ? ` ${safeStringify(expected)}` : ""}`,
        );
      },
      toMatch(expected) {
        const str = String(actual);
        const pass = expected instanceof RegExp ? expected.test(str) : str.includes(String(expected));
        assertCond(
          pass,
          `Expected ${safeStringify(str)} to match ${safeStringify(expected)}`,
        );
      },
      toBeGreaterThan(expected) {
        assertCond(
          actual > expected,
          `Expected ${safeStringify(actual)} to be greater than ${safeStringify(expected)}`,
        );
      },
      toBeGreaterThanOrEqual(expected) {
        assertCond(
          actual >= expected,
          `Expected ${safeStringify(actual)} to be >= ${safeStringify(expected)}`,
        );
      },
      toBeLessThan(expected) {
        assertCond(
          actual < expected,
          `Expected ${safeStringify(actual)} to be less than ${safeStringify(expected)}`,
        );
      },
      toBeLessThanOrEqual(expected) {
        assertCond(
          actual <= expected,
          `Expected ${safeStringify(actual)} to be <= ${safeStringify(expected)}`,
        );
      },
      toBeCloseTo(expected, numDigits = 2) {
        const tolerance = Math.pow(10, -numDigits) / 2;
        const pass = typeof actual === "number" && Math.abs(actual - expected) < tolerance;
        assertCond(
          pass,
          `Expected ${safeStringify(actual)} to be close to ${safeStringify(expected)} (precision ${numDigits})`,
        );
      },
      toHaveBeenCalled() {
        const calls = actual && actual.mock ? actual.mock.calls.length : 0;
        assertCond(calls > 0, `Expected mock function to have been called`);
      },
      toHaveBeenCalledTimes(n) {
        const calls = actual && actual.mock ? actual.mock.calls.length : 0;
        assertCond(calls === n, `Expected mock function to be called ${n} times, got ${calls}`);
      },
      toHaveBeenCalledWith(...expectedArgs) {
        const calls = actual && actual.mock ? actual.mock.calls : [];
        const pass = calls.some((c) => deepEqual(c, expectedArgs, false));
        assertCond(
          pass,
          `Expected mock function to have been called with ${safeStringify(expectedArgs)}`,
        );
      },
    };
    return matchers;
  };

  const buildPromiseMatchers = (promise, expectReject, negated) => {
    const names = Object.keys(buildMatchers(undefined, false, false));
    const api = {};
    for (const name of names) {
      api[name] = async (...args) => {
        if (expectReject) {
          let rejected = false;
          let reason;
          try {
            const val = await promise;
            throw new Error(`Expected promise to reject, but it resolved with ${safeStringify(val)}`);
          } catch (err) {
            if (err && typeof err.message === "string" && err.message.startsWith("Expected promise to reject,")) {
              throw err;
            }
            rejected = true;
            reason = err;
          }
          if (rejected) {
            buildMatchers(reason, negated, true)[name](...args);
          }
        } else {
          const val = await promise;
          buildMatchers(val, negated, false)[name](...args);
        }
      };
    }
    if (!negated) {
      Object.defineProperty(api, "not", {
        get() {
          return buildPromiseMatchers(promise, expectReject, true);
        },
      });
    }
    return api;
  };

  const expect = (actual) => {
    const base = buildMatchers(actual, false, false);
    Object.defineProperty(base, "not", {
      get() {
        return buildMatchers(actual, true, false);
      },
    });
    Object.defineProperty(base, "resolves", {
      get() {
        return buildPromiseMatchers(actual, false, false);
      },
    });
    Object.defineProperty(base, "rejects", {
      get() {
        return buildPromiseMatchers(actual, true, false);
      },
    });
    return base;
  };
  globalThis.expect = expect;

  const mock = {
    fn(defaultImpl) {
      let impl = typeof defaultImpl === "function" ? defaultImpl : undefined;
      const onceQueue = [];
      const spy = function (...args) {
        spy.mock.calls.push(args);
        spy.mock.lastCall = args;
        const active = onceQueue.length > 0 ? onceQueue.shift() : impl;
        try {
          const value = typeof active === "function" ? active.apply(this, args) : undefined;
          spy.mock.results.push({ type: "return", value });
          return value;
        } catch (err) {
          spy.mock.results.push({ type: "throw", value: err });
          throw err;
        }
      };
      spy.mock = { calls: [], results: [], lastCall: undefined };
      spy.mockImplementation = (fn) => {
        impl = fn;
        return spy;
      };
      spy.mockImplementationOnce = (fn) => {
        onceQueue.push(fn);
        return spy;
      };
      spy.mockReturnValue = (val) => {
        impl = () => val;
        return spy;
      };
      spy.mockReturnValueOnce = (val) => {
        onceQueue.push(() => val);
        return spy;
      };
      spy.mockResolvedValue = (val) => {
        impl = () => Promise.resolve(val);
        return spy;
      };
      spy.mockRejectedValue = (err) => {
        impl = () => Promise.reject(err);
        return spy;
      };
      spy.mockClear = () => {
        spy.mock.calls.length = 0;
        spy.mock.results.length = 0;
        spy.mock.lastCall = undefined;
        return spy;
      };
      spy.mockReset = () => {
        spy.mockClear();
        impl = undefined;
        onceQueue.length = 0;
        return spy;
      };
      return spy;
    },
  };
  globalThis.mock = mock;

  let plannedTests = [];
  const suiteEntered = new WeakSet();
  const suiteFailed = new WeakMap();

  const detectOnly = (suite) => {
    if (suite.only) return true;
    for (const t of suite.tests) {
      if (t.only) return true;
    }
    for (const child of suite.suites) {
      if (detectOnly(child)) return true;
    }
    return false;
  };

  globalThis.__vertebra_plan = (filterStr) => {
    const filterLower = filterStr ? String(filterStr).toLowerCase() : "";
    const hasOnly = detectOnly(rootSuite);
    const items = [];

    const collect = (suite, chain) => {
      const nextChain = chain.concat([suite]);
      const suiteLabel = nextChain
        .map((s) => s.name)
        .filter((n) => n.length > 0)
        .join(" > ");

      for (const t of suite.tests) {
        const fullName = suiteLabel ? `${suiteLabel} > ${t.name}` : t.name;
        if (filterLower && !fullName.toLowerCase().includes(filterLower)) {
          continue;
        }
        const skipped = Boolean(t.skip || (hasOnly && !t.only));
        items.push({
          name: t.name,
          suite: suiteLabel,
          fn: t.fn,
          skipped,
          chain: nextChain,
          exitSuites: [],
        });
      }
      for (const child of suite.suites) {
        collect(child, nextChain);
      }
    };

    collect(rootSuite, []);

    const lastActiveIndexForSuite = new Map();
    for (let i = 0; i < items.length; i++) {
      if (items[i].skipped) continue;
      for (const s of items[i].chain) {
        lastActiveIndexForSuite.set(s, i);
      }
    }
    for (let i = 0; i < items.length; i++) {
      if (items[i].skipped) continue;
      const chain = items[i].chain;
      for (let j = chain.length - 1; j >= 0; j--) {
        if (lastActiveIndexForSuite.get(chain[j]) === i) {
          items[i].exitSuites.push(chain[j]);
        }
      }
    }

    plannedTests = items;
    return JSON.stringify(
      items.map((itItem) => ({
        name: itItem.name,
        suite: itItem.suite,
        skipped: itItem.skipped,
      })),
    );
  };

  globalThis.__vertebra_run_one = async (index) => {
    capturedLogs = [];
    const item = plannedTests[index];
    if (!item) {
      return JSON.stringify({
        passed: false,
        skipped: false,
        error: `Internal test runner error: invalid test index ${index}`,
        logs: [],
      });
    }
    if (item.skipped) {
      return JSON.stringify({
        passed: true,
        skipped: true,
        error: null,
        logs: [],
      });
    }

    let failure = null;
    try {
      for (const s of item.chain) {
        if (!suiteEntered.has(s)) {
          suiteEntered.add(s);
          try {
            for (const hook of s.beforeAll) {
              await hook();
            }
          } catch (hookErr) {
            const msg = formatError(hookErr);
            suiteFailed.set(s, msg);
            throw hookErr;
          }
        } else if (suiteFailed.has(s)) {
          throw new Error(`beforeAll failed: ${suiteFailed.get(s)}`);
        }
      }

      for (const s of item.chain) {
        for (const hook of s.beforeEach) {
          await hook();
        }
      }

      try {
        await item.fn();
      } finally {
        for (let j = item.chain.length - 1; j >= 0; j--) {
          for (const hook of item.chain[j].afterEach) {
            await hook();
          }
        }
      }
    } catch (err) {
      failure = formatError(err);
    } finally {
      for (const s of item.exitSuites) {
        for (const hook of s.afterAll) {
          try {
            await hook();
          } catch (afterErr) {
            if (failure === null) {
              failure = formatError(afterErr);
            }
          }
        }
      }
    }

    return JSON.stringify({
      passed: failure === null,
      skipped: false,
      error: failure,
      logs: capturedLogs.slice(),
    });
  };
})();
"#;

/// Outcome of a single JavaScript/TypeScript test case.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct JsTestCaseResult {
    /// Test case name.
    #[pyo3(get)]
    pub name: String,

    /// Enclosing `describe(...)` suite chain (empty string for top-level tests).
    #[pyo3(get)]
    pub suite: String,

    /// Whether the test case passed (or was skipped without error).
    #[pyo3(get)]
    pub passed: bool,

    /// Whether the test case was skipped via `.skip` or `.only` filtering.
    #[pyo3(get)]
    pub skipped: bool,

    /// Execution time for this test case in milliseconds.
    #[pyo3(get)]
    pub duration_ms: f64,

    /// Failure message and stack trace, if the test failed.
    #[pyo3(get)]
    pub error: Option<String>,

    /// Captured `console.*` output lines emitted during this test case.
    #[pyo3(get)]
    pub logs: Vec<String>,
}

#[pymethods]
impl JsTestCaseResult {
    #[new]
    #[pyo3(signature = (name, suite, passed, skipped, duration_ms, error=None, logs=vec![]))]
    pub fn new(
        name: String,
        suite: String,
        passed: bool,
        skipped: bool,
        duration_ms: f64,
        error: Option<String>,
        logs: Vec<String>,
    ) -> Self {
        Self {
            name,
            suite,
            passed,
            skipped,
            duration_ms,
            error,
            logs,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "JsTestCaseResult(name='{}', suite='{}', passed={}, skipped={})",
            self.name, self.suite, self.passed, self.skipped
        )
    }
}

/// Aggregated execution result for a single test file.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct JsTestFileResult {
    /// Test file path.
    #[pyo3(get)]
    pub file: String,

    /// Individual test case outcomes discovered in this file.
    #[pyo3(get)]
    pub cases: Vec<JsTestCaseResult>,

    /// Number of passed test cases.
    #[pyo3(get)]
    pub passed: usize,

    /// Number of failed test cases.
    #[pyo3(get)]
    pub failed: usize,

    /// Number of skipped test cases.
    #[pyo3(get)]
    pub skipped: usize,

    /// Total execution time for this file in milliseconds.
    #[pyo3(get)]
    pub duration_ms: f64,

    /// Module load, syntax, or top-level evaluation error, if any.
    #[pyo3(get)]
    pub file_error: Option<String>,
}

#[pymethods]
impl JsTestFileResult {
    #[new]
    #[pyo3(signature = (file, cases, passed, failed, skipped, duration_ms, file_error=None))]
    pub fn new(
        file: String,
        cases: Vec<JsTestCaseResult>,
        passed: usize,
        failed: usize,
        skipped: usize,
        duration_ms: f64,
        file_error: Option<String>,
    ) -> Self {
        Self {
            file,
            cases,
            passed,
            failed,
            skipped,
            duration_ms,
            file_error,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "JsTestFileResult(file='{}', passed={}, failed={}, skipped={}, file_error={:?})",
            self.file, self.passed, self.failed, self.skipped, self.file_error
        )
    }
}

/// Aggregated report across all executed JS/TS test files.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct JsTestReport {
    /// Per-file test results in input order.
    #[pyo3(get)]
    pub files: Vec<JsTestFileResult>,

    /// Total number of test cases executed or skipped.
    #[pyo3(get)]
    pub total: usize,

    /// Total number of passed test cases.
    #[pyo3(get)]
    pub passed: usize,

    /// Total number of failed test cases.
    #[pyo3(get)]
    pub failed: usize,

    /// Total number of skipped test cases.
    #[pyo3(get)]
    pub skipped: usize,

    /// Total wall-clock test run duration in milliseconds.
    #[pyo3(get)]
    pub duration_ms: f64,
}

#[pymethods]
impl JsTestReport {
    #[new]
    pub fn new(
        files: Vec<JsTestFileResult>,
        total: usize,
        passed: usize,
        failed: usize,
        skipped: usize,
        duration_ms: f64,
    ) -> Self {
        Self {
            files,
            total,
            passed,
            failed,
            skipped,
            duration_ms,
        }
    }

    /// True when zero test cases failed and zero files had top-level errors.
    #[getter]
    pub fn ok(&self) -> bool {
        self.failed == 0 && self.files.iter().all(|f| f.file_error.is_none())
    }

    pub fn __repr__(&self) -> String {
        format!(
            "JsTestReport(total={}, passed={}, failed={}, skipped={}, duration_ms={:.2})",
            self.total, self.passed, self.failed, self.skipped, self.duration_ms
        )
    }
}

/// Run JS/TS test files in parallel isolated QuickJS runtimes, releasing the Python GIL.
#[pyfunction]
#[pyo3(signature = (
    files,
    project_root,
    aliases=None,
    filter=None,
    timeout_ms=5000,
    bail=false,
    threads=None
))]
pub fn run_js_tests(
    py: Python<'_>,
    files: Vec<String>,
    project_root: String,
    aliases: Option<BTreeMap<String, String>>,
    filter: Option<String>,
    timeout_ms: u64,
    bail: bool,
    threads: Option<usize>,
) -> PyResult<JsTestReport> {
    let aliases_map = aliases.unwrap_or_default();
    let report = py.detach(|| {
        run_js_tests_internal(
            &files,
            Path::new(&project_root),
            &aliases_map,
            filter.as_deref(),
            timeout_ms,
            bail,
            threads,
        )
    })?;
    Ok(report)
}

/// Transpile TypeScript/TSX/JSX module source in memory with Oxc for QuickJS execution.
fn transpile_for_test_runner(path: &Path, source: &str) -> Result<String> {
    if path.extension().and_then(|e| e.to_str()) == Some("json") {
        return Ok(format!("export default {source};"));
    }

    let allocator = Allocator::default();
    let source_type = SourceType::from_path(path).unwrap_or_else(|_| SourceType::ts());

    let mut ret = Parser::new(&allocator, source, source_type).parse();
    if !ret.diagnostics.is_empty() {
        return Err(BundlerError::Parse {
            path: path.to_string_lossy().into_owned(),
            message: ret
                .diagnostics
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join("; "),
        });
    }

    let semantic_ret = SemanticBuilder::new().build(&ret.program);
    let scoping = semantic_ret.semantic.into_scoping();

    let mut transform_options =
        TransformOptions::from_target("es2022").map_err(BundlerError::Transform)?;
    transform_options.jsx = JsxOptions {
        jsx_plugin: true,
        runtime: JsxRuntime::Classic,
        pragma: Some("__vertebra_jsx.createElement".to_string()),
        pragma_frag: Some("__vertebra_jsx.Fragment".to_string()),
        ..JsxOptions::default()
    };

    let transform_result = Transformer::new(&allocator, path, &transform_options)
        .build_with_scoping(scoping, &mut ret.program);
    if !transform_result.diagnostics.is_empty() {
        let msgs: Vec<String> = transform_result
            .diagnostics
            .iter()
            .map(ToString::to_string)
            .collect();
        return Err(BundlerError::Transform(msgs.join("; ")));
    }

    let codegen = Codegen::new().build(&ret.program);
    Ok(codegen.code)
}

fn probe_module_path(candidate: &Path) -> Option<PathBuf> {
    if candidate.is_file() {
        return Some(
            candidate
                .canonicalize()
                .unwrap_or_else(|_| candidate.to_path_buf()),
        );
    }

    // TypeScript ESM convention: `import "./foo.js"` resolves to `foo.ts` / `foo.tsx`.
    if let Some(ext) = candidate.extension().and_then(|e| e.to_str())
        && matches!(ext, "js" | "mjs" | "jsx")
    {
        for ts_ext in ["ts", "tsx", "mts"] {
            let swapped = candidate.with_extension(ts_ext);
            if swapped.is_file() {
                return Some(swapped.canonicalize().unwrap_or(swapped));
            }
        }
    }

    let base_os = candidate.as_os_str().to_string_lossy();
    for ext in [".ts", ".tsx", ".mts", ".js", ".jsx", ".mjs", ".json"] {
        let with_ext = PathBuf::from(format!("{base_os}{ext}"));
        if with_ext.is_file() {
            return Some(with_ext.canonicalize().unwrap_or(with_ext));
        }
    }

    if candidate.is_dir() {
        for idx in [
            "index.ts",
            "index.tsx",
            "index.mts",
            "index.js",
            "index.jsx",
            "index.mjs",
        ] {
            let joined = candidate.join(idx);
            if joined.is_file() {
                return Some(joined.canonicalize().unwrap_or(joined));
            }
        }
    }

    None
}

fn resolve_package_entry(pkg_dir: &Path, subpath: Option<&str>) -> Option<PathBuf> {
    if let Some(sub) = subpath
        && !sub.is_empty()
        && let Some(found) = probe_module_path(&pkg_dir.join(sub))
    {
        return Some(found);
    }

    let pkg_json_path = pkg_dir.join("package.json");
    if let Ok(raw) = fs::read_to_string(&pkg_json_path)
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
    {
        if let Some(exports) = val.get("exports") {
            let key = match subpath {
                Some(s) if !s.is_empty() => format!("./{s}"),
                _ => ".".to_string(),
            };
            let entry_val = match exports {
                serde_json::Value::String(_) if key == "." => Some(exports),
                serde_json::Value::Object(map) => map
                    .get(&key)
                    .or_else(|| if key == "." { Some(exports) } else { None }),
                _ => None,
            };
            if let Some(target_val) = entry_val {
                let target_str = target_val
                    .as_str()
                    .or_else(|| target_val.get("import").and_then(|v| v.as_str()))
                    .or_else(|| target_val.get("default").and_then(|v| v.as_str()))
                    .or_else(|| target_val.get("browser").and_then(|v| v.as_str()));
                if let Some(rel) = target_str
                    && let Some(found) = probe_module_path(&pkg_dir.join(rel))
                {
                    return Some(found);
                }
            }
        }

        if subpath.is_none() {
            for field in ["module", "main"] {
                if let Some(rel) = val.get(field).and_then(|v| v.as_str())
                    && let Some(found) = probe_module_path(&pkg_dir.join(rel))
                {
                    return Some(found);
                }
            }
        }
    }

    if subpath.is_none() {
        return probe_module_path(pkg_dir);
    }
    None
}

fn split_bare_specifier(spec: &str) -> (String, Option<String>) {
    if spec.starts_with('@') {
        let mut parts = spec.splitn(3, '/');
        let scope = parts.next().unwrap_or("");
        let pkg = parts.next().unwrap_or("");
        let rest = parts.next();
        (
            format!("{scope}/{pkg}"),
            rest.filter(|s| !s.is_empty()).map(ToString::to_string),
        )
    } else {
        let mut parts = spec.splitn(2, '/');
        let pkg = parts.next().unwrap_or("");
        let rest = parts.next();
        (
            pkg.to_string(),
            rest.filter(|s| !s.is_empty()).map(ToString::to_string),
        )
    }
}

struct TestModuleResolver {
    project_root: PathBuf,
    aliases: Vec<(String, String)>,
}

impl TestModuleResolver {
    fn new(project_root: PathBuf, aliases: &BTreeMap<String, String>) -> Self {
        let mut pairs: Vec<(String, String)> = aliases
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        // Sort longest prefix first so more specific aliases take precedence.
        pairs.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        Self {
            project_root,
            aliases: pairs,
        }
    }

    fn resolve_alias_target(&self, raw_target: &str) -> PathBuf {
        let target_path = PathBuf::from(raw_target);
        if target_path.is_absolute() {
            target_path
        } else {
            self.project_root.join(target_path)
        }
    }
}

impl Resolver for TestModuleResolver {
    fn resolve<'js>(
        &mut self,
        _ctx: &Ctx<'js>,
        base: &str,
        name: &str,
        _attributes: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<String> {
        // 1. Exact or prefix alias match
        for (alias_key, alias_val) in &self.aliases {
            if name == alias_key {
                let candidate = self.resolve_alias_target(alias_val);
                if let Some(found) = probe_module_path(&candidate) {
                    return Ok(found.to_string_lossy().into_owned());
                }
            } else if let Some(rest) = name.strip_prefix(alias_key) {
                if alias_key.ends_with('/') {
                    let candidate = self.resolve_alias_target(alias_val).join(rest);
                    if let Some(found) = probe_module_path(&candidate) {
                        return Ok(found.to_string_lossy().into_owned());
                    }
                } else if let Some(sub) = rest.strip_prefix('/') {
                    let candidate = self.resolve_alias_target(alias_val).join(sub);
                    if let Some(found) = probe_module_path(&candidate) {
                        return Ok(found.to_string_lossy().into_owned());
                    }
                }
            }
        }

        // 2. Relative path import
        if name.starts_with("./") || name.starts_with("../") || name == "." || name == ".." {
            let base_dir = Path::new(base)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(&self.project_root);
            let candidate = base_dir.join(name);
            if let Some(found) = probe_module_path(&candidate) {
                return Ok(found.to_string_lossy().into_owned());
            }
            return Err(QjsError::new_resolving_message(
                base,
                name,
                format!("Cannot resolve relative module '{name}' from '{base}'"),
            ));
        }

        // 3. Absolute path import
        let as_path = Path::new(name);
        if as_path.is_absolute() {
            if let Some(found) = probe_module_path(as_path) {
                return Ok(found.to_string_lossy().into_owned());
            }
            return Err(QjsError::new_resolving_message(
                base,
                name,
                format!("Cannot resolve absolute module '{name}'"),
            ));
        }

        // 4. Bare specifier lookup in `node_modules` walking up toward `project_root`
        let (pkg_name, subpath) = split_bare_specifier(name);
        let start_dir = Path::new(base)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(&self.project_root);

        let mut cursor = Some(start_dir);
        while let Some(dir) = cursor {
            let pkg_dir = dir.join("node_modules").join(&pkg_name);
            if pkg_dir.is_dir()
                && let Some(found) = resolve_package_entry(&pkg_dir, subpath.as_deref())
            {
                return Ok(found.to_string_lossy().into_owned());
            }
            if dir == self.project_root {
                break;
            }
            cursor = dir.parent();
        }

        let root_pkg_dir = self.project_root.join("node_modules").join(&pkg_name);
        if root_pkg_dir.is_dir()
            && let Some(found) = resolve_package_entry(&root_pkg_dir, subpath.as_deref())
        {
            return Ok(found.to_string_lossy().into_owned());
        }

        Err(QjsError::new_resolving_message(
            base,
            name,
            format!("Cannot resolve module '{name}' from '{base}'"),
        ))
    }
}

struct TestModuleLoader;

impl Loader for TestModuleLoader {
    fn load<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        name: &str,
        _attributes: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<Module<'js>> {
        let path = Path::new(name);
        let source = fs::read_to_string(path).map_err(|e| {
            QjsError::new_loading_message(name, format!("Failed to read '{name}': {e}"))
        })?;
        let transpiled = transpile_for_test_runner(path, &source)
            .map_err(|e| QjsError::new_loading_message(name, format!("Transpile failed: {e}")))?;
        Module::declare(ctx.clone(), name, transpiled.as_bytes())
    }
}

#[derive(serde::Deserialize)]
struct PlannedTestMeta {
    name: String,
    suite: String,
    skipped: bool,
}

#[derive(serde::Deserialize)]
struct SingleRunOutcome {
    passed: bool,
    skipped: bool,
    error: Option<String>,
    logs: Vec<String>,
}

fn format_caught_error(err: CaughtError<'_>) -> String {
    match err {
        CaughtError::Exception(ex) => {
            let msg = ex.message().unwrap_or_default();
            let stack = ex.stack().unwrap_or_default();
            if stack.is_empty() {
                if msg.is_empty() {
                    format!("{ex:?}")
                } else {
                    msg
                }
            } else if msg.is_empty() {
                stack
            } else {
                format!("{msg}\n{stack}")
            }
        }
        other => format!("{other}"),
    }
}

fn run_single_test_file(
    file: &str,
    project_root: &Path,
    aliases: &BTreeMap<String, String>,
    filter: Option<&str>,
    timeout_ms: u64,
    bail: bool,
    bailed: &AtomicBool,
) -> JsTestFileResult {
    let file_start = Instant::now();
    let file_path = {
        let p = PathBuf::from(file);
        if p.is_absolute() {
            p
        } else {
            project_root.join(p)
        }
    };
    let canonical_file = file_path.canonicalize().unwrap_or(file_path);
    let module_name = canonical_file.to_string_lossy().into_owned();

    let source = match fs::read_to_string(&canonical_file) {
        Ok(s) => s,
        Err(e) => {
            if bail {
                bailed.store(true, Ordering::Release);
            }
            return JsTestFileResult {
                file: file.to_string(),
                cases: Vec::new(),
                passed: 0,
                failed: 0,
                skipped: 0,
                duration_ms: file_start.elapsed().as_secs_f64() * 1000.0,
                file_error: Some(format!("Failed to read test file '{}': {e}", file)),
            };
        }
    };

    let transpiled = match transpile_for_test_runner(&canonical_file, &source) {
        Ok(code) => code,
        Err(e) => {
            if bail {
                bailed.store(true, Ordering::Release);
            }
            return JsTestFileResult {
                file: file.to_string(),
                cases: Vec::new(),
                passed: 0,
                failed: 0,
                skipped: 0,
                duration_ms: file_start.elapsed().as_secs_f64() * 1000.0,
                file_error: Some(e.to_string()),
            };
        }
    };

    let timeout_duration = Duration::from_millis(timeout_ms.max(1));
    let build_fresh_runtime =
        || -> std::result::Result<(Runtime, Context, Vec<PlannedTestMeta>), String> {
            let rt =
                Runtime::new().map_err(|e| format!("Failed to create QuickJS runtime: {e}"))?;
            rt.set_memory_limit(256 * 1024 * 1024);
            rt.set_loader(
                TestModuleResolver::new(project_root.to_path_buf(), aliases),
                TestModuleLoader,
            );
            let c =
                Context::full(&rt).map_err(|e| format!("Failed to create QuickJS context: {e}"))?;
            let load_deadline = Instant::now() + timeout_duration;
            rt.set_interrupt_handler(Some(Box::new(move || Instant::now() >= load_deadline)));
            let planned_inner: std::result::Result<Vec<PlannedTestMeta>, String> = c.with(|ctx| {
                ctx.eval::<(), _>(TEST_HARNESS_JS.as_bytes())
                    .catch(&ctx)
                    .map_err(|e| {
                        format!(
                            "Failed to initialize test harness: {}",
                            format_caught_error(e)
                        )
                    })?;

                let (_module, promise) =
                    Module::declare(ctx.clone(), module_name.as_str(), transpiled.as_bytes())
                        .catch(&ctx)
                        .map_err(|e| format!("Module declare failed: {}", format_caught_error(e)))?
                        .eval()
                        .catch(&ctx)
                        .map_err(|e| format!("Module eval failed: {}", format_caught_error(e)))?;

                promise.finish::<Value<'_>>().catch(&ctx).map_err(|e| {
                    format!(
                        "Module top-level execution failed: {}",
                        format_caught_error(e)
                    )
                })?;

                let globals: Object<'_> = ctx.globals();
                let plan_fn: Function<'_> = globals
                    .get("__vertebra_plan")
                    .catch(&ctx)
                    .map_err(|e| format!("Missing __vertebra_plan: {}", format_caught_error(e)))?;
                let filter_arg = filter.unwrap_or("");
                let plan_json: String = plan_fn
                    .call((filter_arg,))
                    .catch(&ctx)
                    .map_err(|e| format!("Test planning failed: {}", format_caught_error(e)))?;

                serde_json::from_str::<Vec<PlannedTestMeta>>(&plan_json)
                    .map_err(|e| format!("Invalid test plan JSON: {e}"))
            });
            rt.set_interrupt_handler(None);
            match planned_inner {
                Ok(p) => Ok((rt, c, p)),
                Err(err_msg) => {
                    if Instant::now() >= load_deadline {
                        Err(format!(
                            "Test file evaluation timed out after {timeout_ms}ms: {err_msg}"
                        ))
                    } else {
                        Err(err_msg)
                    }
                }
            }
        };

    let (mut runtime, mut ctx, planned) = match build_fresh_runtime() {
        Ok(triple) => triple,
        Err(message) => {
            if bail {
                bailed.store(true, Ordering::Release);
            }
            return JsTestFileResult {
                file: file.to_string(),
                cases: Vec::new(),
                passed: 0,
                failed: 0,
                skipped: 0,
                duration_ms: file_start.elapsed().as_secs_f64() * 1000.0,
                file_error: Some(message),
            };
        }
    };

    let mut cases = Vec::with_capacity(planned.len());
    let mut passed_count = 0usize;
    let mut failed_count = 0usize;
    let mut skipped_count = 0usize;

    for (idx, meta) in planned.into_iter().enumerate() {
        if bail && bailed.load(Ordering::Acquire) {
            break;
        }

        if meta.skipped {
            skipped_count += 1;
            cases.push(JsTestCaseResult {
                name: meta.name,
                suite: meta.suite,
                passed: true,
                skipped: true,
                duration_ms: 0.0,
                error: None,
                logs: Vec::new(),
            });
            continue;
        }

        let case_start = Instant::now();
        let case_deadline = case_start + timeout_duration;
        runtime.set_interrupt_handler(Some(Box::new(move || Instant::now() >= case_deadline)));

        let run_res: std::result::Result<SingleRunOutcome, (bool, String)> = ctx.with(|ctx| {
            let globals: Object<'_> = ctx.globals();
            let run_fn: Function<'_> =
                globals.get("__vertebra_run_one").catch(&ctx).map_err(|e| {
                    (
                        false,
                        format!("Missing __vertebra_run_one: {}", format_caught_error(e)),
                    )
                })?;

            let raw_val: Value<'_> = run_fn
                .call((idx as u32,))
                .catch(&ctx)
                .map_err(|e| (false, format_caught_error(e)))?;

            let resolved = if raw_val.is_promise() {
                let promise = raw_val.into_promise().ok_or_else(|| {
                    (false, "Test runner returned an invalid Promise".to_string())
                })?;
                match promise.finish::<Value<'_>>().catch(&ctx) {
                    Ok(v) => v,
                    Err(CaughtError::Error(QjsError::WouldBlock)) => {
                        return Err((
                            false,
                            format!(
                                "Test '{}' returned an unsettled Promise that never resolved",
                                meta.name
                            ),
                        ));
                    }
                    Err(err) => {
                        return Err((Instant::now() >= case_deadline, format_caught_error(err)));
                    }
                }
            } else {
                raw_val
            };

            let json_str: String = resolved
                .as_string()
                .and_then(|s| s.to_string().ok())
                .ok_or_else(|| (false, "Test harness returned non-string result".to_string()))?;

            serde_json::from_str::<SingleRunOutcome>(&json_str)
                .map_err(|e| (false, format!("Invalid test result JSON: {e}")))
        });

        runtime.set_interrupt_handler(None);
        let case_duration_ms = case_start.elapsed().as_secs_f64() * 1000.0;

        let mut poisoned = runtime.is_job_pending();
        match run_res {
            Ok(outcome) => {
                if outcome.skipped {
                    skipped_count += 1;
                } else if outcome.passed {
                    passed_count += 1;
                } else {
                    failed_count += 1;
                    if bail {
                        bailed.store(true, Ordering::Release);
                    }
                }
                cases.push(JsTestCaseResult {
                    name: meta.name,
                    suite: meta.suite,
                    passed: outcome.passed,
                    skipped: outcome.skipped,
                    duration_ms: case_duration_ms,
                    error: outcome.error,
                    logs: outcome.logs,
                });
            }
            Err((timed_out, err_msg)) => {
                poisoned = true;
                failed_count += 1;
                if bail {
                    bailed.store(true, Ordering::Release);
                }
                let final_err = if timed_out || Instant::now() >= case_deadline {
                    format!("Test timed out after {timeout_ms}ms")
                } else {
                    err_msg
                };
                cases.push(JsTestCaseResult {
                    name: meta.name,
                    suite: meta.suite,
                    passed: false,
                    skipped: false,
                    duration_ms: case_duration_ms,
                    error: Some(final_err),
                    logs: Vec::new(),
                });
            }
        }
        if poisoned
            && !(bail && bailed.load(Ordering::Acquire))
            && let Ok((fresh_rt, fresh_ctx, _)) = build_fresh_runtime()
        {
            drop(ctx);
            drop(runtime);
            runtime = fresh_rt;
            ctx = fresh_ctx;
        }
    }

    JsTestFileResult {
        file: file.to_string(),
        cases,
        passed: passed_count,
        failed: failed_count,
        skipped: skipped_count,
        duration_ms: file_start.elapsed().as_secs_f64() * 1000.0,
        file_error: None,
    }
}

pub(crate) fn run_js_tests_internal(
    files: &[String],
    project_root: &Path,
    aliases: &BTreeMap<String, String>,
    filter: Option<&str>,
    timeout_ms: u64,
    bail: bool,
    threads: Option<usize>,
) -> Result<JsTestReport> {
    let total_start = Instant::now();
    if files.is_empty() {
        return Ok(JsTestReport {
            files: Vec::new(),
            total: 0,
            passed: 0,
            failed: 0,
            skipped: 0,
            duration_ms: 0.0,
        });
    }

    let resolved_root = project_root
        .canonicalize()
        .unwrap_or_else(|_| project_root.to_path_buf());
    let worker_count = threads
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
        .max(1)
        .min(files.len());

    let next_idx = AtomicUsize::new(0);
    let bailed = AtomicBool::new(false);
    let results_slot: Mutex<Vec<Option<JsTestFileResult>>> = Mutex::new(vec![None; files.len()]);

    std::thread::scope(|scope| {
        for _ in 0..worker_count {
            let next_ref = &next_idx;
            let bailed_ref = &bailed;
            let results_ref = &results_slot;
            let root_ref = &resolved_root;
            scope.spawn(move || {
                loop {
                    if bail && bailed_ref.load(Ordering::Acquire) {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, Ordering::AcqRel);
                    if idx >= files.len() {
                        break;
                    }
                    let file_res = run_single_test_file(
                        &files[idx],
                        root_ref,
                        aliases,
                        filter,
                        timeout_ms,
                        bail,
                        bailed_ref,
                    );
                    if let Ok(mut guard) = results_ref.lock() {
                        guard[idx] = Some(file_res);
                    }
                }
            });
        }
    });

    let ordered_files: Vec<JsTestFileResult> = results_slot
        .into_inner()
        .map_err(|_| BundlerError::Poisoned("js test results"))?
        .into_iter()
        .flatten()
        .collect();

    let mut passed = 0usize;
    let mut failed = 0usize;
    let mut skipped = 0usize;
    for f in &ordered_files {
        passed += f.passed;
        failed += f.failed;
        skipped += f.skipped;
    }
    let total = passed + failed + skipped;

    Ok(JsTestReport {
        files: ordered_files,
        total,
        passed,
        failed,
        skipped,
        duration_ms: total_start.elapsed().as_secs_f64() * 1000.0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_ts_tsx_relative_imports_aliases_hooks_matchers_and_mocks() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        fs::create_dir_all(root.join("src")).unwrap();
        fs::create_dir_all(root.join("vendor/client")).unwrap();

        fs::write(
            root.join("src/math.ts"),
            "export function add(a: number, b: number): number { return a + b; }\n",
        )
        .unwrap();

        fs::write(
            root.join("vendor/client/index.ts"),
            "export const CLIENT_TAG: string = 'vertebra-client';\n",
        )
        .unwrap();

        let ts_test = root.join("src/math.test.ts");
        fs::write(
            &ts_test,
            r#"
import { add } from "./math.js";
import { CLIENT_TAG } from "@vertebra/client";

let events: string[] = [];

describe("math suite", () => {
  beforeAll(() => { events.push("beforeAll"); });
  afterAll(() => { events.push("afterAll"); });
  beforeEach(() => { events.push("beforeEach"); });
  afterEach(() => { events.push("afterEach"); });

  it("adds typed numbers and checks matchers", () => {
    console.log("running math test");
    expect(add(2, 3)).toBe(5);
    expect({ a: 1, b: [2, 3] }).toEqual({ a: 1, b: [2, 3] });
    expect({ a: 1 }).toStrictEqual({ a: 1 });
    expect(true).toBeTruthy();
    expect(false).toBeFalsy();
    expect(null).toBeNull();
    expect(undefined).toBeUndefined();
    expect(CLIENT_TAG).toBeDefined();
    expect(CLIENT_TAG).toContain("vertebra");
    expect([1, 2, 3]).toHaveLength(3);
    expect(() => { throw new Error("boom"); }).toThrow("boom");
    expect("hello-123").toMatch(/hello-\d+/);
    expect(10).toBeGreaterThan(5);
    expect(10).toBeGreaterThanOrEqual(10);
    expect(3).toBeLessThan(4);
    expect(3).toBeLessThanOrEqual(3);
    expect(0.1 + 0.2).toBeCloseTo(0.3, 5);
    expect(42).not.toBe(99);
  });

  test("mock.fn records calls and returns values", () => {
    const fn = mock.fn((x: number) => x * 10);
    expect(fn(4)).toBe(40);
    fn.mockReturnValueOnce(99);
    expect(fn(1)).toBe(99);
    expect(fn.mock.calls.length).toBe(2);
    expect(fn).toHaveBeenCalledTimes(2);
    expect(fn).toHaveBeenCalledWith(4);
    expect(events.filter((e) => e === "beforeEach").length).toBe(2);
  });

  it.skip("skipped test", () => {
    throw new Error("must not run");
  });
});
"#,
        )
        .unwrap();

        let tsx_test = root.join("src/component.test.tsx");
        fs::write(
            &tsx_test,
            r#"
interface Props { label: string }
function Badge({ label }: Props) {
  return <span className="badge">{label}</span>;
}

test("renders TSX component without external react", () => {
  const node = <Badge label="Ready" />;
  expect(node.type).toBe("span");
  expect(node.props.className).toBe("badge");
  expect(node.children).toEqual(["Ready"]);
});
"#,
        )
        .unwrap();

        let mut aliases = BTreeMap::new();
        aliases.insert(
            "@vertebra/client".to_string(),
            "vendor/client/index.ts".to_string(),
        );

        let files = vec![
            ts_test.to_string_lossy().into_owned(),
            tsx_test.to_string_lossy().into_owned(),
        ];
        let report =
            run_js_tests_internal(&files, root, &aliases, None, 5000, false, Some(2)).unwrap();

        assert!(report.ok(), "Report failed: {report:?}");
        assert_eq!(report.passed, 3);
        assert_eq!(report.failed, 0);
        assert_eq!(report.skipped, 1);
        assert_eq!(report.total, 4);
        assert_eq!(report.files[0].cases[0].logs, vec!["running math test"]);
    }

    #[test]
    fn test_async_promises_resolves_rejects_and_failure() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("async.test.ts");
        fs::write(
            &file,
            r#"
test("async pass with resolves and rejects", async () => {
  const val = await Promise.resolve(42);
  expect(val).toBe(42);
  await expect(Promise.resolve("ok")).resolves.toBe("ok");
  await expect(Promise.resolve("ok")).resolves.not.toBe("bad");
  await expect(Promise.reject(new Error("denied"))).rejects.toThrow("denied");
});

test("async failure propagates rejection", async () => {
  await Promise.reject(new Error("async boom"));
});
"#,
        )
        .unwrap();

        let files = vec![file.to_string_lossy().into_owned()];
        let report = run_js_tests_internal(
            &files,
            tmp.path(),
            &BTreeMap::new(),
            None,
            5000,
            false,
            Some(1),
        )
        .unwrap();

        assert!(!report.ok());
        assert_eq!(report.passed, 1);
        assert_eq!(report.failed, 1);
        let err = report.files[0].cases[1].error.as_deref().unwrap_or("");
        assert!(err.contains("async boom"), "Unexpected error: {err}");
    }

    #[test]
    fn test_infinite_loop_timeout_filter_bail_and_parallel_isolation() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();

        // 1. Timeout on infinite loop
        let loop_file = root.join("timeout.test.ts");
        fs::write(
            &loop_file,
            r#"
test("infinite loop times out", () => {
  while (true) {}
});
"#,
        )
        .unwrap();

        let timeout_report = run_js_tests_internal(
            &[loop_file.to_string_lossy().into_owned()],
            root,
            &BTreeMap::new(),
            None,
            100,
            false,
            Some(1),
        )
        .unwrap();
        assert_eq!(timeout_report.failed, 1);
        let timeout_err = timeout_report.files[0].cases[0]
            .error
            .as_deref()
            .unwrap_or("");
        assert!(
            timeout_err.contains("timed out"),
            "Expected timeout error, got: {timeout_err}"
        );

        // 2. -k filter and --bail
        let multi_file = root.join("multi.test.ts");
        fs::write(
            &multi_file,
            r#"
test("alpha fails", () => { expect(1).toBe(2); });
test("alpha second", () => { expect(2).toBe(2); });
test("beta passes", () => { expect(3).toBe(3); });
"#,
        )
        .unwrap();

        let filtered = run_js_tests_internal(
            &[multi_file.to_string_lossy().into_owned()],
            root,
            &BTreeMap::new(),
            Some("beta"),
            2000,
            false,
            Some(1),
        )
        .unwrap();
        assert!(filtered.ok());
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.passed, 1);

        let bailed = run_js_tests_internal(
            &[multi_file.to_string_lossy().into_owned()],
            root,
            &BTreeMap::new(),
            None,
            2000,
            true,
            Some(1),
        )
        .unwrap();
        assert_eq!(bailed.failed, 1);
        assert_eq!(bailed.passed, 0);
        assert_eq!(bailed.total, 1);

        // 3. Parallel runtime isolation
        let iso_a = root.join("iso_a.test.ts");
        let iso_b = root.join("iso_b.test.ts");
        fs::write(
            &iso_a,
            r#"
test("mutates global", () => {
  (globalThis as any).__isolated_probe = "from-a";
  expect((globalThis as any).__isolated_probe).toBe("from-a");
});
"#,
        )
        .unwrap();
        fs::write(
            &iso_b,
            r#"
test("sees clean global", () => {
  expect((globalThis as any).__isolated_probe).toBeUndefined();
});
"#,
        )
        .unwrap();

        let iso_report = run_js_tests_internal(
            &[
                iso_a.to_string_lossy().into_owned(),
                iso_b.to_string_lossy().into_owned(),
            ],
            root,
            &BTreeMap::new(),
            None,
            2000,
            false,
            Some(2),
        )
        .unwrap();
        assert!(iso_report.ok(), "Isolation report failed: {iso_report:?}");
        assert_eq!(iso_report.passed, 2);
    }
}
