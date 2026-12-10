import argparse
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
VERSION_LINE = re.compile(r"(?m)^[ \t]*version[ \t]*=[ \t]*([\"'])([^\r\n]*?)\1[ \t]*(?:#.*)?$")


class ReleaseError(Exception):
    pass


def check_canonical(version: str) -> None:
    if VERSION.fullmatch(version) is None:
        raise ReleaseError(f"expected a canonical MAJOR.MINOR.PATCH version, not {version!r}")


def project(manifest: Path) -> dict[str, object]:
    found = tomllib.loads(manifest.read_text(encoding="utf-8")).get("project")
    if not isinstance(found, dict):
        raise ReleaseError(f"{manifest} has no [project] table")
    return found


def with_version(source: str, version: str) -> str:
    check_canonical(version)
    matches = tuple(VERSION_LINE.finditer(source))
    current = tomllib.loads(source).get("project", {}).get("version")
    if len(matches) != 1 or matches[0][2] != current:
        raise ReleaseError("expected exactly one manifest version, in [project]")
    start, end = matches[0].span(2)
    return source[:start] + version + source[end:]


def tagged_version(tag: str, manifest: Path) -> str:
    version = tag.removeprefix("v")
    if tag == version:
        raise ReleaseError(f"release tag {tag!r} does not start with v")
    check_canonical(version)
    found = project(manifest).get("version")
    if found != version:
        raise ReleaseError(f"tag version {version!r} does not match project version {found!r}")
    return version


def prepare(args: argparse.Namespace) -> None:
    manifest = ROOT / "pyproject.toml"
    manifest.write_text(
        with_version(manifest.read_text(encoding="utf-8"), args.version), encoding="utf-8"
    )


def project_metadata(args: argparse.Namespace) -> None:
    print(f"version={tagged_version(args.tag, args.manifest)}")


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="Prepare and check a release.")
    commands = root.add_subparsers(dest="command", required=True)
    version = commands.add_parser("prepare", help="set the pyproject version")
    version.add_argument("version")
    version.set_defaults(run=prepare)
    metadata = commands.add_parser("project-metadata", help="check a tag against a manifest")
    metadata.add_argument("tag")
    metadata.add_argument("manifest", type=Path)
    metadata.set_defaults(run=project_metadata)
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        args.run(args)
    except (ReleaseError, OSError, ValueError) as error:
        print(f"release: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
