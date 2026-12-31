export const PLACEHOLDER_PATTERN =
  /\{\*([^{}:/\s]+)\}|\{([^{}:/\s]+)(?::([^{}\s]+))?\}|(^|\/):([A-Za-z_][A-Za-z0-9_]*)(?=\/|$)/g;

function decodeSegmentSafely(segment: string): string {
  let current = segment;
  for (let i = 0; i < 4; i++) {
    try {
      const next = decodeURIComponent(current);
      if (next === current) {
        return current;
      }
      current = next;
    } catch {
      return current;
    }
  }
  return current;
}

function hasForbiddenSegmentChars(value: string, decoded: string): boolean {
  return value.includes("\\") || value.includes("\0") || decoded.includes("\\") || decoded.includes("\0");
}

export function encodeSingleSegment(name: string, rawValue: string): string {
  if (rawValue.length === 0) {
    throw new Error(`Invalid route parameter "${name}": value must not be empty`);
  }
  const decoded = decodeSegmentSafely(rawValue);
  if (
    rawValue === "." ||
    rawValue === ".." ||
    decoded === "." ||
    decoded === ".." ||
    hasForbiddenSegmentChars(rawValue, decoded)
  ) {
    throw new Error(`Invalid route parameter "${name}": path traversal segment "${rawValue}" is not allowed`);
  }
  return encodeURIComponent(rawValue);
}

export function encodeCatchAllPath(name: string, rawValue: string): string {
  const segments = rawValue.split("/");
  const encoded: string[] = [];
  for (const segment of segments) {
    if (segment.length === 0) {
      throw new Error(`Invalid route parameter "${name}": catch-all path must not contain empty segments`);
    }
    const decoded = decodeSegmentSafely(segment);
    if (
      segment === "." ||
      segment === ".." ||
      decoded === "." ||
      decoded === ".." ||
      decoded.includes("/") ||
      hasForbiddenSegmentChars(segment, decoded)
    ) {
      throw new Error(`Invalid route parameter "${name}": path traversal segment "${segment}" is not allowed`);
    }
    encoded.push(encodeURIComponent(segment));
  }
  return encoded.join("/");
}
