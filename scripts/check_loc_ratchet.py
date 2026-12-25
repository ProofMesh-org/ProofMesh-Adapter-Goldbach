#!/usr/bin/env python3
"""Freeze-only per-file Rust LOC ratchet gate (C-060 / DEC-36 Option A).

Enforces `default_max_lines` (1,000 LOC) on every `src/**/*.rs` file while
freezing existing >1,000 LOC files in `loc-ratchet.toml` so they can only
shrink. Stdlib-only (supports Python 3.8+ via `tomllib` when available and a
minimal TOML subset fallback for Python <=3.10).
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_toml(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    try:
        import tomllib  # type: ignore[import-not-found]
    except ModuleNotFoundError:
        return _parse_simple_toml(text, path)
    return tomllib.loads(text)


def _parse_simple_toml(text: str, path: Path) -> dict:
    """Minimal stdlib TOML parser covering top-level int keys and `[ratchet]`."""
    data: dict = {}
    section: dict = data
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            name = line[1:-1].strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
                raise ValueError(f"{path}:{lineno}: unsupported section {line!r}")
            section = data.setdefault(name, {})
            continue
        if "=" not in line:
            raise ValueError(f"{path}:{lineno}: expected key = value, got {line!r}")
        raw_key, raw_val = line.split("=", 1)
        raw_key = raw_key.strip()
        raw_val = raw_val.strip()
        if raw_key.startswith('"') and raw_key.endswith('"'):
            key = ast.literal_eval(raw_key)
        else:
            key = raw_key
        val = ast.literal_eval(raw_val)
        if not isinstance(key, str) or type(val) is not int:
            raise ValueError(f"{path}:{lineno}: expected string key and integer value")
        section[key] = val
    return data


def check_loc_ratchet(root: Path, config_path: Path) -> int:
    cfg = _load_toml(config_path)
    default_max = int(cfg.get("default_max_lines", 1000))
    shrink_margin = int(cfg.get("shrink_hint_margin", 50))
    ratchet_raw = cfg.get("ratchet", {})
    ratchet: dict[str, int] = {
        str(k).replace("\\", "/"): int(v) for k, v in ratchet_raw.items()
    }

    src_dir = root / "src"
    if not src_dir.is_dir():
        sys.stderr.write(f"loc-ratchet error: missing source directory {src_dir}\n")
        return 1

    files = sorted(p for p in src_dir.rglob("*.rs") if p.is_file())
    seen: set[str] = set()
    violations: list[str] = []
    hints: list[str] = []

    for path in files:
        rel_path = str(path.relative_to(root)).replace("\\", "/")
        seen.add(rel_path)
        lines = len(path.read_text(encoding="utf-8").splitlines())
        cap = ratchet.get(rel_path, default_max)
        if lines > cap:
            source = "ratchet cap" if rel_path in ratchet else "default cap"
            violations.append(
                f"  - {rel_path}: {lines} lines exceeds {source} of {cap} (+{lines - cap})"
            )
        elif rel_path in ratchet:
            if lines <= default_max:
                hints.append(
                    f"  - {rel_path}: shrunk to {lines} lines (<= {default_max}); "
                    f"remove from [ratchet] in {config_path.name}"
                )
            elif lines < cap - shrink_margin:
                hints.append(
                    f"  - {rel_path}: shrunk to {lines} lines (cap {cap}); "
                    f"lower [ratchet] cap in {config_path.name}"
                )

    for rel_path in sorted(set(ratchet) - seen):
        hints.append(
            f"  - {rel_path}: file no longer exists; remove stale entry from {config_path.name}"
        )

    if hints:
        print("loc-ratchet shrink hints:")
        print("\n".join(hints))

    if violations:
        sys.stderr.write(
            f"loc-ratchet FAILED ({len(violations)} violation(s); "
            f"default cap {default_max} lines):\n"
            + "\n".join(violations)
            + "\n"
        )
        return 1

    print(
        f"loc-ratchet OK: checked {len(files)} Rust files "
        f"(default <= {default_max} LOC, {len(ratchet)} frozen ratchet file(s))"
    )
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Check Rust per-file LOC ratchet.")
    parser.add_argument("--root", type=Path, default=ROOT, help="Repository root path")
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Path to loc-ratchet.toml (defaults to <root>/loc-ratchet.toml)",
    )
    args = parser.parse_args(argv)
    config_path = args.config if args.config is not None else args.root / "loc-ratchet.toml"
    return check_loc_ratchet(args.root, config_path)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
