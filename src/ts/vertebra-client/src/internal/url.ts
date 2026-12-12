/** Whether `raw` is a path relative to the current origin: one leading `/`, not `//` or `/\`, ignoring tabs and newlines. */
export function isSingleSlashRelative(raw: string): boolean {
  const stripped = raw.replace(/[\t\r\n]/g, "");
  return stripped.startsWith("/") && !stripped.startsWith("//") && !stripped.startsWith("/\\");
}
