import { cpSync, existsSync, readdirSync, readFileSync, rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const pkgRoot = path.resolve(scriptDir, "..");
const distDir = path.join(pkgRoot, "dist");
const pythonBundleDir = path.resolve(pkgRoot, "../../py/vertebra/server/_js/bundle");

const manifest = JSON.parse(readFileSync(path.join(pkgRoot, "package.json"), "utf8"));
const requiredArtifacts = Object.values(manifest.exports).flatMap((entry) =>
  [entry.import, entry.types].map((file) => path.relative(distDir, path.join(pkgRoot, file))),
);

function verifyBundle(directory) {
  for (const artifact of requiredArtifacts) {
    const file = path.join(directory, artifact);
    if (!existsSync(file)) throw new Error(`Missing client artifact: ${file}`);
  }
}

verifyBundle(distDir);
rmSync(pythonBundleDir, { recursive: true, force: true });
cpSync(distDir, pythonBundleDir, { recursive: true, filter: (src) => !src.endsWith(".map") });
verifyBundle(pythonBundleDir);

for (const file of readdirSync(pythonBundleDir, { recursive: true })) {
  if (file.endsWith(".map")) throw new Error(`Unexpected source map in Python bundle: ${file}`);
}
