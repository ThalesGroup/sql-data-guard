"""
Resources addressed by location (``FROM 's3://bucket/data/x.parquet'``, ``read_csv('...')``).

A location is ``scheme://authority/path``; an absolute local path (``/data/x.csv``) is read as
``file:///data/x.csv``. The guard knows nothing about a scheme beyond its name: the configuration
lists the schemes that may be used (``allowed_schemes``) and the approved ``resources``. An
approved URI ending with ``/`` is a directory: it covers every location below it, on path segment
boundaries (``s3://b/data/`` does not cover ``s3://b/data-secret/x``). Any other URI is one
object, matched exactly.

The syntax accepted is deliberately narrow, as the database (not the guard) interprets the
location: no query string, fragment, user info, port, percent-escapes, ``.``/``..`` segments,
empty segments, or glob characters other than ``*``. A ``*`` in a query is covered only by an
approved directory that contains the literal part of the path before it, cut back to its last
``/``: ``s3://b/data*`` needs ``s3://b/``, which is never approvable (a whole bucket/host).
"""

import re
from typing import List, NamedTuple, Optional

_SCHEME = re.compile(r"^[a-z][a-z0-9+.\-]*$")
_AUTHORITY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-]*$")
# characters of a path segment; anything else (?, #, %, @, :, [, ], {, }, ~, \, quotes,
# whitespace, control characters...) is rejected
_SEGMENT = re.compile(r"^[A-Za-z0-9._\-=+,*]+$")


class LocationError(ValueError):
    """A location the guard does not accept (and that cannot be approved)."""


class Location(NamedTuple):
    scheme: str  # lower case
    authority: str  # lower case; empty for file
    path: str  # starts with "/"; ends with "/" for a directory

    @property
    def uri(self) -> str:
        return f"{self.scheme}://{self.authority}{self.path}"

    @property
    def has_glob(self) -> bool:
        return "*" in self.path

    @property
    def is_directory(self) -> bool:
        return self.path.endswith("/")


def parse_location(text: str) -> Location:
    """Parses a location of a query or of the configuration. Raises LocationError."""
    if not isinstance(text, str) or not text:
        raise LocationError("a location must be a non-empty string")
    if text.startswith("/"):
        if text.startswith("//"):
            raise LocationError("a local path must be absolute and start with a single '/'")
        scheme, authority, path = "file", "", text
    else:
        scheme, sep, rest = text.partition("://")
        if not sep:
            raise LocationError("a location must be absolute (scheme://authority/path)")
        scheme = scheme.lower()
        if not _SCHEME.match(scheme):
            raise LocationError(f"invalid scheme {scheme!r}")
        authority, slash, path_rest = rest.partition("/")
        path = slash + path_rest
        if scheme == "file":
            if authority:
                raise LocationError("a file:// location must not name a host")
        elif not _AUTHORITY.match(authority):
            raise LocationError("invalid authority (bucket, host or stage name)")
        authority = authority.lower()
    if not path.startswith("/") or path == "/":
        raise LocationError("a location must name a path below its root")
    segments = path[1:].split("/")
    if segments[-1] == "":
        segments = segments[:-1]  # trailing "/": a directory
    for segment in segments:
        if segment in ("", ".", ".."):
            raise LocationError("empty, '.' and '..' path segments are not allowed")
        if not _SEGMENT.match(segment):
            raise LocationError("the path has characters that are not allowed")
    return Location(scheme, authority, path)


def parse_approved(text: str) -> Location:
    """Parses a configured resource URI: no wildcard. Raises LocationError."""
    location = parse_location(text)
    if location.has_glob:
        raise LocationError("a configured resource must not contain '*'")
    return location


def _glob_directory(location: Location) -> Location:
    """The directory part of a glob location: its path before the first '*', cut at the last '/'."""
    prefix = location.path[: location.path.index("*")]
    return location._replace(path=prefix[: prefix.rindex("/") + 1])


def covers(approved: Location, location: Location) -> bool:
    """True if the approved resource covers the (query) location."""
    if (approved.scheme, approved.authority) != (location.scheme, location.authority):
        return False
    if location.has_glob:
        location = _glob_directory(location)
        return approved.is_directory and location.path.startswith(approved.path)
    if approved.is_directory:
        return location.path.startswith(approved.path)
    return location.path == approved.path


def approved_resources(config: dict) -> List[Location]:
    """The configured resources whose scheme is allowed (others are not honoured)."""
    schemes = allowed_schemes(config)
    result = []
    for entry in config.get("resources") or []:
        location = parse_approved(entry["uri"])
        if location.scheme in schemes:
            result.append(location)
    return result


def allowed_schemes(config: dict) -> set:
    return {s.lower() for s in config.get("allowed_schemes") or []}


def suggestion_for(location: Location) -> Optional[str]:
    """
    The URI to approve for a location: the location itself, or for a glob its directory. None
    when that would be the root of the authority (a whole bucket, host or file system).
    """
    if location.has_glob:
        location = _glob_directory(location)
    if location.path == "/":
        return None
    return location.uri


def validate_resources(config: dict) -> None:
    """Validates `allowed_schemes` and `resources` of a configuration. Raises ValueError."""
    if "allowed_schemes" in config:
        schemes = config["allowed_schemes"]
        if not isinstance(schemes, list) or not all(
            isinstance(s, str) and _SCHEME.match(s.lower()) for s in schemes
        ):
            raise ValueError("'allowed_schemes' must be a list of URI schemes (e.g. 's3').")
    if "resources" in config:
        validate_resource_list(config["resources"])


def validate_resource_list(resources) -> None:
    if not isinstance(resources, list):
        raise ValueError("'resources' must be a list.")
    for entry in resources:
        if not isinstance(entry, dict) or set(entry) != {"uri"}:
            raise ValueError("Each resource must be an object with only a 'uri' key.")
        try:
            parse_approved(entry["uri"])
        except LocationError as e:
            raise ValueError(f"Invalid resource {entry['uri']!r}: {e}") from None


def merge_resources(existing: List[dict], added: List[dict]) -> List[dict]:
    """The union of two resource lists, without entries covered by a broader one."""
    entries = [(e, parse_approved(e["uri"])) for e in existing + added]
    result = []
    for i, (entry, location) in enumerate(entries):
        covered = any(
            covers(other, location) and (other != location or j < i)
            for j, (_, other) in enumerate(entries)
            if j != i
        )
        if not covered:
            result.append({"uri": entry["uri"]})
    return result
