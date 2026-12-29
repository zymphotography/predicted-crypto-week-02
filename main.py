"""Sandbox entrypoint for predicted-crypto-week-02.

Copies ``PREDICTED.json`` byte-for-byte from the directory containing this
script (falling back to the current working directory) to
``/output/PREDICTED.json`` with mode ``0644``. The live trading bot runs
outside the sandbox via ``bot.py``.
"""

from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile


DEFAULT_OUTPUT_PATH: Path = Path("/output/PREDICTED.json")
SOURCE_FILENAME: str = "PREDICTED.json"
OUTPUT_MODE: int = 0o644


def find_source_file(
    script_dir: Path | None = None,
    cwd: Path | None = None,
) -> Path | None:
    """Locate PREDICTED.json next to main.py, falling back to CWD."""
    base_dir = Path(__file__).resolve().parent if script_dir is None else script_dir
    work_dir = Path.cwd() if cwd is None else cwd

    for candidate in (base_dir / SOURCE_FILENAME, work_dir / SOURCE_FILENAME):
        if candidate.is_file():
            return candidate
    return None


def main(
    output_path: Path = DEFAULT_OUTPUT_PATH,
    script_dir: Path | None = None,
    cwd: Path | None = None,
) -> int:
    """Copy PREDICTED.json byte-for-byte to /output/PREDICTED.json."""
    src = find_source_file(script_dir=script_dir, cwd=cwd)
    if src is None:
        base_dir = Path(__file__).resolve().parent if script_dir is None else script_dir
        work_dir = Path.cwd() if cwd is None else cwd
        searched = (
            f"{base_dir}"
            if base_dir.resolve() == work_dir.resolve()
            else f"{base_dir} or {work_dir}"
        )
        print(
            f"Error: {SOURCE_FILENAME} not found in {searched}",
            file=sys.stderr,
        )
        return 1

    try:
        payload = src.read_bytes()
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if src.resolve() == output_path.resolve():
            os.chmod(output_path, OUTPUT_MODE)
            print(
                f"Verified {len(payload)} bytes in-place at {output_path} (mode 0644)"
            )
            return 0

        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb",
                dir=output_path.parent,
                prefix=f".{output_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp:
                tmp_path = Path(tmp.name)
                tmp.write(payload)
                tmp.flush()
                os.fsync(tmp.fileno())
            os.chmod(tmp_path, OUTPUT_MODE)
            os.replace(tmp_path, output_path)
            os.chmod(output_path, OUTPUT_MODE)
        except BaseException:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
            raise
    except OSError as exc:
        print(
            f"Error: failed to copy {src} to {output_path}: {exc}",
            file=sys.stderr,
        )
        return 1

    print(f"Wrote {len(payload)} bytes from {src} to {output_path} (mode 0644)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
