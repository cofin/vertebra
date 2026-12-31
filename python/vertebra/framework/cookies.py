"""HTTP Cookie header parsing and single-cookie lookup helpers."""

__all__ = (
    "find_cookie",
    "parse_cookies",
)


def parse_cookies(cookie_lines: list[str]) -> dict[str, str]:
    """Parse every ``Cookie`` field line into a name-to-value map.

    HTTP/2 and HTTP/3 clients may split cookies across several field lines, so all lines
    are read as one ``;``-separated list. The first pair for a name wins, one pair of
    surrounding double quotes is removed, and pairs without ``=`` are skipped.
    """
    cookies: dict[str, str] = {}
    if not cookie_lines:
        return cookies
    for pair in ";".join(cookie_lines).split(";"):
        key, separator, value = pair.partition("=")
        if separator:
            key = key.strip()
            if key not in cookies:
                value = value.strip()
                if '"' in value and len(value) >= 2 and value[0] == value[-1] == '"':
                    value = value[1:-1]
                cookies[key] = value
    return cookies


def find_cookie(cookie_lines: list[str], name: str) -> str | None:
    """Return ``parse_cookies(cookie_lines).get(name)`` without building the map.

    Security hooks look up one cookie per request, so this stops at the first matching pair
    and applies the same splitting, first-wins, and unquoting rules as ``parse_cookies``.
    """
    if not cookie_lines:
        return None
    for pair in ";".join(cookie_lines).split(";"):
        key, separator, value = pair.partition("=")
        if separator and key.strip() == name:
            value = value.strip()
            if '"' in value and len(value) >= 2 and value[0] == value[-1] == '"':
                return value[1:-1]
            return value
    return None
