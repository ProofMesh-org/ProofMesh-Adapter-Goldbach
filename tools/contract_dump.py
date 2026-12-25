#!/usr/bin/env python3
"""Dump the adapter's external interface surface as canonical JSON.

The contract is *derived from source*, never hand-maintained: environment
variables come from `env::var("NAME")` reads, outbound HTTP routes from the
`endpoint(&format!(...))` and dynamic sink call sites, CLI commands and stdin
limits from `src/main.rs`, and subprocess / passthrough-env boundaries from
`Command::new(...)` call sites. `python3 tools/contract_dump.py --check`
re-runs this in CI and fails when the committed `contracts/interface.json`
drifts OR when any `declared_only` HTTP path constant has zero production
callers, so documentation cannot rot silently.

Coverage is deliberately conservative: only names, verbs, paths, subprocesses,
passthrough environment keys, and limits a consumer or operator can observe.
Semantics live in `docs/CONTRACT_POLICY.md`; the live state machines
(`SubmissionStatus` and `DispatchGuardPhase`) are pinned separately in
`contracts/states.json` by `tests/contract_states.rs`.
"""

from __future__ import annotations

import ast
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
PATH_CONST_RE = re.compile(r'pub const ([A-Z][A-Z0-9_]*_PATH): &str = "([^"]+)"')
SAFE_CLI_ENV_ARRAY_RE = re.compile(
    r'const\s+SAFE_CLI_ENV_KEYS\s*:[^=]+=\s*\[([^\]]+)\]', re.S
)
COMMAND_NEW_RE = re.compile(r'\bCommand::new\(([^)]+)\)')
ENV_PREFIXES = ("PROOFMESH_", "GOLDBACH_")


def source_files():
    return sorted(p for p in (ROOT / "src").rglob("*.rs") if p.is_file())


def rel(path: Path) -> str:
    return str(path.relative_to(ROOT)).replace("\\", "/")


def _skip_string_or_comment(text: str, i: int) -> int | None:
    """If `text[i:]` starts a Rust string/raw-string/char literal or comment,
    return the index immediately after it; otherwise return None."""
    n = len(text)
    ch = text[i]
    # Line comment
    if ch == "/" and i + 1 < n and text[i + 1] == "/":
        nl = text.find("\n", i + 2)
        return n if nl == -1 else nl + 1
    # Nested block comment
    if ch == "/" and i + 1 < n and text[i + 1] == "*":
        depth = 1
        j = i + 2
        while j < n and depth > 0:
            if text[j] == "/" and j + 1 < n and text[j + 1] == "*":
                depth += 1
                j += 2
            elif text[j] == "*" and j + 1 < n and text[j + 1] == "/":
                depth -= 1
                j += 2
            else:
                j += 1
        return j
    # Raw string literal: r#"..."# or br#"..."#
    if ch in ("r", "b"):
        j = i + 1
        if ch == "b" and j < n and text[j] == "r":
            j += 1
        if ch == "r" or (ch == "b" and j == i + 2):
            hashes = 0
            k = j
            while k < n and text[k] == "#":
                hashes += 1
                k += 1
            if k < n and text[k] == '"':
                end_seq = '"' + ("#" * hashes)
                end_idx = text.find(end_seq, k + 1)
                return n if end_idx == -1 else end_idx + len(end_seq)
        if ch == "b" and i + 1 < n and text[i + 1] == '"':
            j = i + 2
            while j < n:
                if text[j] == "\\":
                    j += 2
                elif text[j] == '"':
                    return j + 1
                else:
                    j += 1
            return n
    # Regular string literal
    if ch == '"':
        j = i + 1
        while j < n:
            if text[j] == "\\":
                j += 2
            elif text[j] == '"':
                return j + 1
            else:
                j += 1
        return n
    # Char literal (avoid lifetimes like `'a`)
    if ch == "'":
        if i + 2 < n and text[i + 1] == "\\":
            end_q = text.find("'", i + 3)
            if end_q != -1 and end_q - i <= 10:
                return end_q + 1
        elif i + 2 < n and text[i + 2] == "'" and text[i + 1] != "'":
            return i + 3
    return None


def _extract_braced_block(text: str, start_idx: int) -> tuple[str, int]:
    """Starting at or before the opening `{` of a Rust item/block, return
    `(block_text, end_index)` with string/comment awareness."""
    n = len(text)
    i = start_idx
    while i < n:
        skipped = _skip_string_or_comment(text, i)
        if skipped is not None:
            i = skipped
            continue
        if text[i] == "{":
            break
        i += 1
    if i >= n or text[i] != "{":
        return ("", n)
    brace_start = i
    depth = 1
    i += 1
    while i < n and depth > 0:
        skipped = _skip_string_or_comment(text, i)
        if skipped is not None:
            i = skipped
            continue
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
        i += 1
    return (text[brace_start:i], i)


def strip_cfg_test(text: str) -> str:
    """Remove `#[cfg(test)]` items/modules so unit-test fixtures never pollute
    production contract extraction."""
    out: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        skipped = _skip_string_or_comment(text, i)
        if skipped is not None:
            out.append(text[i:skipped])
            i = skipped
            continue
        if text.startswith("#[cfg(test)]", i):
            j = i + len("#[cfg(test)]")
            # Skip whitespace and stacked attributes before the item.
            while j < n:
                if text[j].isspace():
                    j += 1
                elif text.startswith("#[", j):
                    close = text.find("]", j + 2)
                    j = n if close == -1 else close + 1
                else:
                    break
            # Scan forward to either `;` (external test mod) or `{ ... }`.
            while j < n:
                s2 = _skip_string_or_comment(text, j)
                if s2 is not None:
                    j = s2
                    continue
                if text[j] == ";":
                    j += 1
                    break
                if text[j] == "{":
                    _, j = _extract_braced_block(text, j)
                    break
                j += 1
            out.append("\n" * text[i:j].count("\n"))
            i = j
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def prod_sources() -> list[tuple[Path, str]]:
    return [
        (path, strip_cfg_test(path.read_text(encoding="utf-8")))
        for path in source_files()
    ]


def collect_env():
    """Only the adapter's own configuration (`PROOFMESH_` / `GOLDBACH_`);
    subprocess passthrough environment keys are tracked separately under
    `passthrough_env`."""
    out = {}
    for path, text in prod_sources():
        for name in ENV_READ_RE.findall(text):
            if not name.startswith(ENV_PREFIXES):
                continue
            out.setdefault(name, set()).add(rel(path))
    return {k: sorted(v) for k, v in sorted(out.items())}


def resolve_path_constants(sources: list[tuple[Path, str]]) -> dict[str, str]:
    """Map `pub const X_PATH` names to their literal so route uses resolve."""
    consts = {}
    for _, text in sources:
        for name, value in PATH_CONST_RE.findall(text):
            consts[name] = value
    return consts


def collect_http():
    sources = prod_sources()
    routes = {}
    consts = resolve_path_constants(sources)
    for path, text in sources:
        lines = text.splitlines()
        # A signed request names its verb as a literal argument, e.g.
        # `sign_headers(secret, "POST", DISTRIBUTIONS_PATH, ...)`.
        for line in lines:
            for const_name, literal in consts.items():
                if const_name not in line:
                    continue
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

        # Dynamic settlement sink URL (`push_settlement_event` posting to
        # `PROOFMESH_SETTLEMENT_SINK_URL`).
        for match in re.finditer(r'\bfn\s+push_settlement_event\b', text):
            body, _ = _extract_braced_block(text, match.end())
            methods = set(METHOD_RE.findall(body))
            methods.update(m.upper() for m in BUILDER_METHOD_RE.findall(body))
            if methods:
                sink_path = "${PROOFMESH_SETTLEMENT_SINK_URL}"
                entry = routes.setdefault(
                    sink_path,
                    {
                        "path": sink_path,
                        "methods": set(),
                        "module": rel(path),
                        "templated": True,
                        "dynamic_url": True,
                    },
                )
                entry["methods"].update(methods)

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

    # Constants with zero production callers (only the `pub const` declaration)
    # are flagged `declared_only: true` and fail `--check`.
    for const_name, literal in consts.items():
        entry = routes.setdefault(
            literal,
            {"path": literal, "methods": set(), "module": None, "templated": False},
        )
        const_word_re = re.compile(r"\b" + re.escape(const_name) + r"\b")
        uses = sum(len(const_word_re.findall(text)) for _, text in sources)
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


def _eval_int_expr(expr: str) -> int:
    """Safely evaluate integer literal / multiplication expressions from
    `read_limited(...)` calls using Python's AST (no `eval`)."""
    cleaned = re.sub(r"(\d)_?(?:u|i)(?:8|16|32|64|128|size)\b", r"\1", expr.strip())
    tree = ast.parse(cleaned, mode="eval")

    def _eval(node: ast.AST) -> int:
        if isinstance(node, ast.Constant) and type(node.value) is int:
            return node.value
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mult):
            return _eval(node.left) * _eval(node.right)
        raise ValueError(f"unsupported read_limited integer expression: {expr!r}")

    return _eval(tree.body)


def collect_cli():
    main = strip_cfg_test((ROOT / "src" / "main.rs").read_text(encoding="utf-8"))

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

    stdin_limits: dict[str, int] = {}
    main_fn = re.search(r'\bfn\s+main\s*\(\s*\)', main)
    main_body = _extract_braced_block(main, main_fn.end())[0] if main_fn else main
    current_cmd: str | None = None
    for line in main_body.splitlines():
        arm = re.search(r'Some\("([a-z][a-z-]*)"\)', line)
        if arm:
            current_cmd = arm.group(1)
        for call in re.finditer(r'(?<!fn\s)\bread_limited\(([^)]+)\)', line):
            if current_cmd is None:
                raise ValueError(f"read_limited call without enclosing subcommand: {line!r}")
            stdin_limits[current_cmd] = _eval_int_expr(call.group(1))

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
        "stdin_limit_bytes": stdin_limits.get("preview"),
        "stdin_limits_bytes": {k: stdin_limits[k] for k in sorted(stdin_limits)},
        "exit_codes": exit_codes,
    }


def collect_passthrough_env():
    """Audit environment variables explicitly forwarded across `.env_clear()`
    to child subprocesses (`git` and `goldbach` CLI)."""
    sources = prod_sources()
    safe_cli_keys: set[str] = set()
    git_envs: set[str] = set()
    cli_envs: set[str] = set()

    for _, text in sources:
        for match in SAFE_CLI_ENV_ARRAY_RE.finditer(text):
            safe_cli_keys.update(re.findall(r'"([^"]+)"', match.group(1)))

        for fn_match in re.finditer(r'\bfn\s+run_git\b', text):
            body, _ = _extract_braced_block(text, fn_match.end())
            git_envs.update(re.findall(r'var_os\(\s*"([A-Za-z_][A-Za-z0-9_]*)"\s*\)', body))
            git_envs.update(re.findall(r'\.env\(\s*"([A-Za-z_][A-Za-z0-9_]*)"\s*,', body))

        for fn_match in re.finditer(r'\bfn\s+run_cli_blocking\b', text):
            body, _ = _extract_braced_block(text, fn_match.end())
            cli_envs.update(re.findall(r'\.env\(\s*"([A-Za-z_][A-Za-z0-9_]*)"\s*,', body))
            if "SAFE_CLI_ENV_KEYS" in body:
                cli_envs.update(safe_cli_keys)

    return {
        "git": sorted(git_envs),
        "goldbach_cli": sorted(cli_envs),
    }


def collect_subprocesses():
    """Audit all production `Command::new(...)` subprocess invocations."""
    found: set[tuple[str, str]] = set()
    for path, text in prod_sources():
        module = rel(path)
        for match in COMMAND_NEW_RE.finditer(text):
            arg = match.group(1).strip()
            lit = re.fullmatch(r'"([^"]+)"', arg)
            if lit:
                binary = lit.group(1)
            elif arg == "&self.cli":
                binary = "${PROOFMESH_RUST_GOLDBACH_CLI}"
            else:
                binary = f"${{{arg}}}"
            found.add((binary, module))
    return [{"binary": binary, "module": module} for binary, module in sorted(found)]


def build():
    return {
        "schema": 1,
        "note": "Generated by tools/contract_dump.py; do not hand-edit.",
        "env": collect_env(),
        "http_outbound": collect_http(),
        "cli": collect_cli(),
        "passthrough_env": collect_passthrough_env(),
        "subprocesses": collect_subprocesses(),
    }


def main(argv):
    contract = build()
    text = json.dumps(contract, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
    target = ROOT / "contracts" / "interface.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    declared_only = [e for e in contract["http_outbound"] if e.get("declared_only")]

    if "--check" in argv:
        if declared_only:
            for entry in declared_only:
                const_name = entry.get("declared_as") or entry["path"]
                module = entry.get("module") or "<unknown>"
                sys.stderr.write(
                    f"contract error: declared_only HTTP path constant {const_name} "
                    f"({entry['path']}) in {module} has zero production callers.\n"
                    "Wire it into a real request or remove the dead constant.\n"
                )
            return 1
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
    if declared_only:
        names = ", ".join(e.get("declared_as") or e["path"] for e in declared_only)
        sys.stderr.write(
            f"warning: wrote contract with declared_only constant(s): {names} "
            "(--check will fail until wired or removed)\n"
        )
    print("wrote " + rel(target))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
