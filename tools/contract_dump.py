#!/usr/bin/env python3
"""Dump the adapter's external interface surface as canonical JSON.

The contract is *derived from source*, never hand-maintained: environment
variables come from `env::var("NAME")` reads, outbound HTTP routes from the
`endpoint(&format!(...))` call sites, CLI commands from `src/main.rs`.
`tools/contract_check.py` re-runs this and fails when the committed
`contracts/interface.json` drifts, so documentation cannot rot silently.

Coverage is deliberately conservative: only names, verbs, paths and limits a
consumer can observe. Semantics live in `docs/CONTRACT_POLICY.md`; the state
machines are pinned separately in `contracts/states.json` by
`tests/contract_states.rs`.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Only a literal handed to an environment lookup counts as configuration.
ENV_READ_RE = re.compile(
    r'(?:env::var|env::var_os|[a-z_]*_env|lookup)\s*\(\s*"([A-Z][A-Z0-9_]{3,})"'
)
# A route literal, concrete (`/api/task`) or templated (`/api/v4/projects/{p}`).
ROUTE_RE = re.compile(
    r'"(/(?:api|problems)/[A-Za-z0-9_/\-.]*(?:\{[a-z_]+\}[A-Za-z0-9_/\-.]*)*)"'
)
METHOD_RE = re.compile(r'Method::(GET|POST|PUT|PATCH|DELETE)')
LITERAL_METHOD_RE = re.compile(r'"method"\s*:\s*"(GET|POST|PUT|PATCH|DELETE)"')
BUILDER_METHOD_RE = re.compile(r'\.(get|post|put|patch|delete)\(')
DOC_VERB_RE = re.compile(r'^\s*///.*?\b(GET|POST|PUT|PATCH|DELETE)\s+/api/')


def source_files():
    return sorted(p for p in (ROOT / "src").rglob("*.rs") if p.is_file())


def rel(path):
    return str(path.relative_to(ROOT)).replace("\\", "/")


ENV_PREFIXES = ("PROOFMESH_", "GOLDBACH_")


def collect_env():
    """Only the adapter's own configuration; process environment like PATH is
    not part of the contract surface."""
    out = {}
    for path in source_files():
        text = path.read_text(encoding="utf-8")
        for name in ENV_READ_RE.findall(text):
            if not name.startswith(ENV_PREFIXES):
                continue
            out.setdefault(name, set()).add(rel(path))
    return {k: sorted(v) for k, v in sorted(out.items())}


PATH_CONST_RE = re.compile(r'pub const ([A-Z][A-Z0-9_]*_PATH): &str = "([^"]+)"')


def resolve_path_constants():
    """Map `pub const X_PATH` names to their literal so route uses resolve."""
    consts = {}
    for path in source_files():
        for name, value in PATH_CONST_RE.findall(path.read_text(encoding="utf-8")):
            consts[name] = value
    return consts


def collect_http():
    routes = {}
    consts = resolve_path_constants()
    for path in source_files():
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        # A signed request names its verb as a literal argument, e.g.
        # `sign_headers(secret, "POST", DISTRIBUTIONS_PATH, ...)`.
        referenced = set()
        for line in lines:
            for const_name, literal in consts.items():
                if const_name not in line:
                    continue
                referenced.add(const_name)
                verb = None
                literal_verb = re.search(
                    r'"(GET|POST|PUT|PATCH|DELETE)"\s*,\s*' + re.escape(const_name), line
                )
                if literal_verb:
                    verb = literal_verb.group(1)
                entry = routes.setdefault(
                    literal,
                    {"path": literal, "methods": set(), "module": rel(path),
                     "templated": False},
                )
                if verb:
                    entry["methods"].add(verb)
        for index, line in enumerate(lines):
            found = ROUTE_RE.findall(line)
            if not found or "starts_with(" in line:
                continue
            verb = None
            for ahead in lines[index:index + 16]:
                match = (
                    METHOD_RE.search(ahead)
                    or LITERAL_METHOD_RE.search(ahead)
                    or BUILDER_METHOD_RE.search(ahead)
                )
                if match:
                    verb = match.group(1).upper()
                    break
            if verb is None:
                for behind in reversed(lines[max(0, index - 5):index]):
                    match = DOC_VERB_RE.search(behind)
                    if match:
                        verb = match.group(1)
                        break
            for raw in found:
                entry = routes.setdefault(
                    raw,
                    {"path": raw, "methods": set(), "module": rel(path),
                     "templated": "{" in raw},
                )
                if verb:
                    entry["methods"].add(verb)
    # Constants that no call site uses are declared-but-unused: they are part
    # of the written surface yet nothing exercises them, which is exactly the
    # drift this contract is meant to expose.
    for const_name, literal in consts.items():
        entry = routes.setdefault(
            literal,
            {"path": literal, "methods": set(), "module": None, "templated": False},
        )
        uses = sum(
            1
            for path in source_files()
            if const_name in path.read_text(encoding="utf-8")
        )
        if uses <= 1:
            entry["declared_only"] = True
            entry["declared_as"] = const_name

    out = []
    for key in sorted(routes):
        entry = routes[key]
        entry["methods"] = sorted(entry["methods"])
        entry.setdefault("declared_only", False)
        out.append(entry)
    return out


def collect_cli():
    main = (ROOT / "src" / "main.rs").read_text(encoding="utf-8")

    advertised = []
    usage = re.search(r'"Usage: pm-goldbach-adapter \[(.+)\]"', main)
    if usage:
        for chunk in usage.group(1).split("|"):
            name = chunk.strip().split(" ")[0].strip("[]")
            if re.fullmatch(r"[a-z][a-z-]*", name):
                advertised.append(name)

    dispatched = set()
    # Top-level arms: `Some("cmd") =>` and the grouped `cmd @ ("a" | "b")` list.
    for match in re.finditer(r'Some\((?:cmd @ )?\(?"([a-z][a-z-]*)"', main):
        dispatched.add(match.group(1))
    for group in re.finditer(r'cmd @ \(([^)]+)\)', main, re.S):
        for name in re.findall(r'"([a-z][a-z-]*)"', group.group(1)):
            dispatched.add(name)

    stdin_limit = None
    limit = re.search(r"read_limited\((\d[\d_]*)\)", main)
    if limit:
        stdin_limit = int(limit.group(1).replace("_", ""))

    exit_codes = [
        {"code": 0, "meaning": "success: a decision was printed",
         "present": "ExitCode::SUCCESS" in main},
        {"code": 1, "meaning": "rejected input or runtime failure, nothing on stdout",
         "present": "ExitCode::FAILURE" in main},
        {"code": 2, "meaning": "unknown command",
         "present": "ExitCode::from(2)" in main},
    ]

    return {
        "advertised": sorted(set(advertised)),
        "dispatched": sorted(dispatched),
        "stdin_limit_bytes": stdin_limit,
        "exit_codes": exit_codes,
    }


def build():
    return {
        "schema": 1,
        "note": "Generated by tools/contract_dump.py; do not hand-edit.",
        "env": collect_env(),
        "http_outbound": collect_http(),
        "cli": collect_cli(),
    }


def main(argv):
    text = json.dumps(build(), indent=2, ensure_ascii=False, sort_keys=True) + "\n"
    target = ROOT / "contracts" / "interface.json"
    target.parent.mkdir(parents=True, exist_ok=True)

    if "--check" in argv:
        current = target.read_text(encoding="utf-8") if target.exists() else ""
        if current == text:
            print("interface contract up to date")
            return 0
        sys.stderr.write(
            "contract drift: contracts/interface.json does not match the source.\n"
            "regenerate with: python3 tools/contract_dump.py, review the diff, then commit.\n"
        )
        return 1

    target.write_text(text, encoding="utf-8", newline="\n")
    print("wrote " + rel(target))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
