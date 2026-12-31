import { existsSync } from "node:fs";
import { defineConfig } from "tsup";
import manifest from "./package.json";

const entry = Object.values(manifest.exports).map((target) => {
  const source = target.import.replace("./dist/", "src/").replace(/\.js$/, ".ts");
  return existsSync(source) ? source : `${source}x`;
});

export default defineConfig({
  entry,
  format: ["esm"],
  dts: false,
  clean: true,
  splitting: true,
  sourcemap: false,
  minify: true,
  treeshake: { moduleSideEffects: false },
  external: ["react", "vue", "svelte", "@angular/core", "vite"],
});
