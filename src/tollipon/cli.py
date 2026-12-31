"""Command-line interface for Tollipon."""

from __future__ import annotations

import argparse

from tollipon import __version__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tollipon",
        description="Migrate rows between databases using structure-aware algorithms.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.parse_args(argv)
    parser.print_help()
    return 0
