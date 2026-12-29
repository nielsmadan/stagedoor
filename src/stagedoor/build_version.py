import re
from importlib.resources import files

from stagedoor import __version__

ARCHIVE_METADATA_FILE = "_git_archive.txt"
_COMMIT_RE = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
_EXPECTED_KEYS = frozenset({"commit", "refs"})


def _read_archive_metadata() -> str | None:
    try:
        return files("stagedoor").joinpath(ARCHIVE_METADATA_FILE).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def _parse_archive_metadata(text: str) -> tuple[str, tuple[str, ...]] | None:
    fields: dict[str, str] = {}
    for line in text.splitlines():
        key, sep, value = line.partition("=")
        if not sep or key not in _EXPECTED_KEYS or key in fields:
            return None
        fields[key] = value
    if set(fields) != _EXPECTED_KEYS:
        return None
    commit = fields["commit"]
    refs_raw = fields["refs"]
    if _COMMIT_RE.fullmatch(commit) is None or "$Format:" in refs_raw:
        return None
    refs = tuple(refs_raw.split(", ")) if refs_raw else ()
    return commit, refs


def format_cli_version(package_version: str, archive_text: str | None) -> str:
    if archive_text is None:
        return package_version
    parsed = _parse_archive_metadata(archive_text)
    if parsed is None:
        return package_version
    commit, refs = parsed
    if f"tag: v{package_version}" in refs:
        return package_version
    return f"{package_version}+{commit[:12]}"


def cli_version(package_version: str = __version__) -> str:
    return format_cli_version(package_version, _read_archive_metadata())
