#!/usr/bin/env python3
"""Generate the bundled web demo WARC samples into ``samples/files``.

Usage::

    python samples/make_samples.py [output_dir]

The files are uncompressed WARC 1.1 and use fixed record identifiers.
"""

from __future__ import annotations

import os
import sys

# Make the repository root importable when run directly.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from app.sample_data import generate_all  # noqa: E402


def main() -> int:
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        ROOT, "samples", "files"
    )
    paths = generate_all(out_dir)
    for name, path in paths.items():
        print(f"wrote {name} ({os.path.getsize(path)} bytes) -> {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
