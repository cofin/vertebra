import { cpSync, existsSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const pkgRoot = path.resolve(scriptDir, "..");
const distDir = path.join(pkgRoot, "dist");
const pythonBundleDir = path.resolve(pkgRoot, "../../python/vertebra/server/_js/bundle");

const manifest = JSON.parse(readFileSync(path.join(pkgRoot, "package.json"), "utf8"));
const requiredArtifacts = Object.values(manifest.exports).flatMap((entry) =>
  [entry.import, entry.types].map((file) => path.relative(distDir, path.join(pkgRoot, file))),
);

const DTS_IMPORT_RE = /(?:from\s+|import\s*\(\s*|import\s+)["'](\.\.?\/[^"']+)["']/g;

function resolveDtsImport(fromFile, specifier) {
  const base = path.resolve(path.dirname(fromFile), specifier);
  if (existsSync(`${base}.d.ts`)) return `${base}.d.ts`;
  if (existsSync(path.join(base, "index.d.ts"))) return path.join(base, "index.d.ts");
  if (base.endsWith(".js")) {
    const asDts = `${base.slice(0, -3)}.d.ts`;
    if (existsSync(asDts)) return asDts;
  }
  return null;
}

function pruneUnreferencedInternalDts(directory) {
  const internalDir = path.join(directory, "internal");
  if (!existsSync(internalDir)) return;

  const reachable = new Set();
  const queue = [];
  for (const rel of readdirSync(directory, { recursive: true })) {
    const normalized = String(rel).replaceAll("\\", "/");
    if (normalized.endsWith(".d.ts") && !normalized.startsWith("internal/")) {
      const abs = path.join(directory, normalized);
      reachable.add(abs);
      queue.push(abs);
    }
  }

  while (queue.length > 0) {
    const current = queue.pop();
    const content = readFileSync(current, "utf8");
    DTS_IMPORT_RE.lastIndex = 0;
    let match = DTS_IMPORT_RE.exec(content);
    while (match !== null) {
      const target = resolveDtsImport(current, match[1]);
      if (target && !reachable.has(target)) {
        reachable.add(target);
        queue.push(target);
      }
      match = DTS_IMPORT_RE.exec(content);
    }
  }

  for (const entry of readdirSync(internalDir)) {
    if (!entry.endsWith(".d.ts")) continue;
    const abs = path.join(internalDir, entry);
    if (!reachable.has(abs)) {
      rmSync(abs);
    }
  }
}

function verifyBundle(directory) {
  for (const artifact of requiredArtifacts) {
    const file = path.join(directory, artifact);
    if (!existsSync(file)) throw new Error(`Missing client artifact: ${file}`);
  }
  for (const rel of readdirSync(directory, { recursive: true })) {
    const file = path.join(directory, String(rel));
    if (file.endsWith(".js") && statSync(file).size === 0) {
      throw new Error(`Empty JavaScript bundle chunk: ${file}`);
    }
  }
}

pruneUnreferencedInternalDts(distDir);
verifyBundle(distDir);
rmSync(pythonBundleDir, { recursive: true, force: true });
cpSync(distDir, pythonBundleDir, { recursive: true, filter: (src) => !src.endsWith(".map") });
verifyBundle(pythonBundleDir);

for (const file of readdirSync(pythonBundleDir, { recursive: true })) {
  if (String(file).endsWith(".map")) throw new Error(`Unexpected source map in Python bundle: ${file}`);
}
