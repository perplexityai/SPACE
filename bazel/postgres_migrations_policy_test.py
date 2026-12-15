"""Hermetic Bazel test enforcing static PostgreSQL migration SQL policies via pglast."""

from __future__ import annotations

import hashlib
import os
import re
import unittest
from pathlib import Path

from pglast import ast, parse_sql, visitors
from pglast.parser import ParseError, scan

try:
    from python.runfiles import runfiles as _runfiles
except ImportError:
    _runfiles = None

# Pinned Git blob SHA-1 hashes for the initial public baseline, which preserves
# inherited indexes and constraints. Subsequent edits lose the exemption and
# must pass the ordinary migration policy rules.
_PINNED_BASELINES = {
    "db/postgres/20261002070625_baseline.up.sql": "7f332552a634ba1894768d1ab5815590d32f49bc",
    "db/postgres/20261002070625_baseline.down.sql": "26174049e4071299749ba668484d4997863b6e82",
}

_FORBIDDEN_UUID_V4_FUNCS = frozenset({"gen_random_uuid", "uuid_generate_v4"})
_UUID_V4_ALLOW_RE = re.compile(r"space-allow-uuid-v4:\s*[A-Za-z0-9]")
_COMMENT_TOKENS = frozenset({"SQL_COMMENT", "C_COMMENT"})


def _git_blob_sha1(raw: bytes) -> str:
    header = f"blob {len(raw)}\0".encode("ascii")
    return hashlib.sha1(header + raw).hexdigest()


def _is_pinned_baseline(rel_path: str, raw: bytes) -> bool:
    expected = _PINNED_BASELINES.get(rel_path)
    return expected is not None and _git_blob_sha1(raw) == expected


def _line_number_at_byte_offset(raw: bytes, byte_offset: int) -> int:
    if byte_offset < 0:
        return 1
    return raw[:byte_offset].count(b"\n") + 1


def _decode_pg_string_literal(raw_literal: str) -> str | None:
    """Decode a PostgreSQL string literal (e.g. '!' or E'!') via pglast."""
    try:
        stmts = parse_sql(f"SELECT {raw_literal}")
    except ParseError:
        return None
    if len(stmts) != 1 or not isinstance(stmts[0].stmt, ast.SelectStmt):
        return None
    targets = stmts[0].stmt.targetList or ()
    if len(targets) != 1 or not isinstance(targets[0], ast.ResTarget):
        return None
    val = targets[0].val
    if isinstance(val, ast.A_Const) and isinstance(val.val, ast.String):
        return val.val.sval
    return None


def _decode_pg_uident(raw_tok: str, escape_char: str = "\\") -> str:
    """Decode a PostgreSQL U&\"...\" Unicode identifier token."""
    inner = raw_tok[3:-1].replace('""', '"')
    out: list[str] = []
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if ch == escape_char and i + 1 < n:
            nxt = inner[i + 1]
            if nxt == escape_char:
                out.append(escape_char)
                i += 2
                continue
            if nxt == "+" and i + 8 <= n:
                hex_part = inner[i + 2 : i + 8]
                try:
                    out.append(chr(int(hex_part, 16)))
                    i += 8
                    continue
                except ValueError:
                    pass
            elif i + 5 <= n:
                hex_part = inner[i + 1 : i + 5]
                try:
                    out.append(chr(int(hex_part, 16)))
                    i += 5
                    continue
                except ValueError:
                    pass
        out.append(ch)
        i += 1
    return "".join(out)


def _scan_plpgsql_uuid_v4_calls(body: str) -> list[tuple[int, str]]:
    """Return (0-based line index, func name) pairs for UUIDv4 calls in a PL/pgSQL body."""
    tokens = [tok for tok in scan(body) if tok.name not in _COMMENT_TOKENS]
    calls: list[tuple[int, str]] = []
    for idx, tok in enumerate(tokens):
        if tok.name == "IDENT":
            raw_ident = body[tok.start : tok.end + 1]
            ident = raw_ident[1:-1].replace('""', '"').lower() if raw_ident.startswith('"') else raw_ident.lower()
            next_idx = idx + 1
        elif tok.name == "UIDENT":
            raw_ident = body[tok.start : tok.end + 1]
            escape_char = "\\"
            next_idx = idx + 1
            if (
                idx + 2 < len(tokens)
                and tokens[idx + 1].name == "UESCAPE"
                and tokens[idx + 2].name == "SCONST"
            ):
                esc_raw = body[tokens[idx + 2].start : tokens[idx + 2].end + 1]
                decoded_escape = _decode_pg_string_literal(esc_raw)
                if decoded_escape is not None and len(decoded_escape) == 1:
                    escape_char = decoded_escape
                next_idx = idx + 3
            ident = _decode_pg_uident(raw_ident, escape_char).lower()
        else:
            continue

        if next_idx >= len(tokens) or tokens[next_idx].name != "ASCII_40":
            continue
        if ident in _FORBIDDEN_UUID_V4_FUNCS:
            line_idx = body[: tok.start].count("\n")
            calls.append((line_idx, ident))
    return calls


def _plpgsql_body_strings(stmts: tuple[ast.RawStmt, ...]) -> list[tuple[str, int]]:
    bodies: list[tuple[str, int]] = []

    class _BodyFinder(visitors.Visitor):
        def visit_DoStmt(self, _ancestors, node: ast.DoStmt):
            for arg in node.args or ():
                if isinstance(arg, ast.DefElem) and arg.defname == "as" and isinstance(arg.arg, ast.String):
                    bodies.append((arg.arg.sval, arg.location if arg.location is not None else -1))

        def visit_CreateFunctionStmt(self, _ancestors, node: ast.CreateFunctionStmt):
            for opt in node.options or ():
                if isinstance(opt, ast.DefElem) and opt.defname == "as" and isinstance(opt.arg, tuple):
                    for item in opt.arg:
                        if isinstance(item, ast.String):
                            bodies.append((item.sval, opt.location if opt.location is not None else -1))

    _BodyFinder()(stmts)
    return bodies


def check_migration_sql(rel_path: str, sql: str, *, check_uuid_v4: bool) -> list[str]:
    """Validate a single PostgreSQL migration file and return policy violations."""
    violations: list[str] = []
    raw = sql.encode("utf-8")
    lines = sql.splitlines()

    try:
        stmts = parse_sql(sql)
    except ParseError as err:
        return [f"{rel_path}: failed to parse PostgreSQL SQL: {err}"]

    for raw_stmt in stmts:
        stmt = raw_stmt.stmt
        if isinstance(stmt, ast.IndexStmt) and stmt.whereClause is not None:
            idx_name = stmt.idxname or "<unnamed>"
            violations.append(
                f"{rel_path}: partial Postgres index {idx_name!r} is not allowed"
            )

    if not check_uuid_v4:
        return violations

    reported_lines: set[int] = set()

    class _UuidV4Finder(visitors.Visitor):
        def visit_FuncCall(self, _ancestors, node: ast.FuncCall):
            parts = [n.sval.lower() for n in (node.funcname or ()) if isinstance(n, ast.String)]
            if parts and parts[-1] in _FORBIDDEN_UUID_V4_FUNCS:
                line_no = _line_number_at_byte_offset(raw, node.location if node.location is not None else -1)
                line_text = lines[line_no - 1] if 1 <= line_no <= len(lines) else ""
                if not _UUID_V4_ALLOW_RE.search(line_text) and line_no not in reported_lines:
                    reported_lines.add(line_no)
                    violations.append(
                        f"{rel_path}:{line_no}: generates UUIDv4 via {parts[-1]}() without "
                        "an inline /* space-allow-uuid-v4: <reason> */ justification"
                    )

    _UuidV4Finder()(stmts)

    for body, def_location in _plpgsql_body_strings(stmts):
        body_lines = body.splitlines()
        base_line = _line_number_at_byte_offset(raw, def_location)
        for line_idx, func_name in _scan_plpgsql_uuid_v4_calls(body):
            raw_body_line = body_lines[line_idx] if line_idx < len(body_lines) else ""
            if not _UUID_V4_ALLOW_RE.search(raw_body_line):
                approx_line = base_line + line_idx
                if approx_line not in reported_lines:
                    reported_lines.add(approx_line)
                    violations.append(
                        f"{rel_path}:{approx_line}: generates UUIDv4 via {func_name}() inside "
                        "PL/pgSQL body without an inline /* space-allow-uuid-v4: <reason> */ justification"
                    )

    return violations


def _resolve_runfile(rloc: str) -> Path:
    if _runfiles is not None:
        rf = _runfiles.Create()
        if rf is not None:
            resolved = rf.Rlocation(rloc)
            if resolved and Path(resolved).is_file():
                return Path(resolved)
    direct = Path(rloc)
    if direct.is_file():
        return direct
    raise FileNotFoundError(f"unable to locate migration runfile: {rloc}")


def _migration_rel_path(rloc: str) -> str:
    if not rloc.startswith("db/") and "/" in rloc:
        return rloc.split("/", 1)[1]
    return rloc


def _discover_migrations() -> list[tuple[str, Path]]:
    raw_paths = os.environ.get("POSTGRES_MIGRATIONS")
    if raw_paths is not None:
        rlocs = sorted(p for p in raw_paths.split() if p)
        return [(_migration_rel_path(rloc), _resolve_runfile(rloc)) for rloc in rlocs]
    repo_root = Path(__file__).resolve().parent.parent
    pg_dir = repo_root / "db" / "postgres"
    return [
        (path.relative_to(repo_root).as_posix(), path)
        for path in sorted(pg_dir.glob("*.sql"))
    ]


class PostgresMigrationsPolicyTest(unittest.TestCase):
    def test_repo_postgres_migrations_comply(self) -> None:
        migrations = _discover_migrations()
        self.assertGreater(len(migrations), 0, "expected db/postgres/*.sql files to validate")

        violations: list[str] = []
        checked_non_baseline = 0
        for rel_path, file_path in migrations:
            raw = file_path.read_bytes()
            if _is_pinned_baseline(rel_path, raw):
                continue
            checked_non_baseline += 1
            violations.extend(
                check_migration_sql(
                    rel_path,
                    raw.decode("utf-8"),
                    check_uuid_v4=rel_path.endswith(".up.sql"),
                )
            )

        self.assertGreater(checked_non_baseline, 0, "expected non-baseline Postgres migrations to validate")
        self.assertEqual(violations, [], "\n".join(violations))

    def test_rejects_unexempted_uuid_v4(self) -> None:
        sql = "CREATE TABLE t (id uuid DEFAULT gen_random_uuid());\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("gen_random_uuid()", violations[0])

    def test_rejects_uuid_v4_in_do_block(self) -> None:
        sql = "DO $$ BEGIN PERFORM uuid_generate_v4(); END $$;\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("PL/pgSQL", violations[0])

    def test_rejects_uuid_v4_after_quoted_comment_marker_in_do_block(self) -> None:
        sql = "DO $$ BEGIN RAISE NOTICE '--'; PERFORM gen_random_uuid(); END $$;\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("gen_random_uuid()", violations[0])

    def test_rejects_uuid_v4_after_non_ascii_prefix_in_do_block(self) -> None:
        sql = "DO $$ BEGIN RAISE NOTICE 'é'; PERFORM gen_random_uuid(); END $$;\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("gen_random_uuid()", violations[0])

    def test_rejects_unicode_escaped_uident_uuid_v4_in_do_block(self) -> None:
        for sql in (
            'DO $$ BEGIN PERFORM U&"gen_random_uuid"(); END $$;\n',
            'DO $$ BEGIN PERFORM U&"gen\\005Frandom_uuid"(); END $$;\n',
            'DO $$ BEGIN PERFORM U&"\\+000067en_random_uuid"(); END $$;\n',
            "DO $$ BEGIN PERFORM U&\"gen!005Frandom_uuid\" UESCAPE '!'(); END $$;\n",
            "DO $$ BEGIN PERFORM U&\"gen!005Frandom_uuid\" UESCAPE E'!'(); END $$;\n",
        ):
            with self.subTest(sql=sql):
                violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
                self.assertEqual(len(violations), 1)
                self.assertIn("gen_random_uuid()", violations[0])

    def test_allows_justified_and_non_call_uuid_v4_in_do_block(self) -> None:
        sql = (
            "DO $$\n"
            "BEGIN\n"
            "  RAISE NOTICE 'gen_random_uuid()'; -- gen_random_uuid()\n"
            "  PERFORM gen_random_uuid(); /* space-allow-uuid-v4: opaque nonce */\n"
            "END $$;\n"
        )
        self.assertEqual(check_migration_sql("test.up.sql", sql, check_uuid_v4=True), [])

    def test_allows_justified_uuid_v4_and_comments(self) -> None:
        sql = (
            "-- Do not call gen_random_uuid() for durable IDs.\n"
            "CREATE TABLE t (token uuid DEFAULT gen_random_uuid() /* space-allow-uuid-v4: opaque token */);\n"
        )
        self.assertEqual(check_migration_sql("test.up.sql", sql, check_uuid_v4=True), [])

    def test_rejects_partial_index(self) -> None:
        sql = "CREATE INDEX idx_active ON items (id) WHERE active;\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("partial Postgres index", violations[0])

    def test_rejects_invalid_sql(self) -> None:
        sql = "CREATE TABL broken (\n"
        violations = check_migration_sql("test.up.sql", sql, check_uuid_v4=True)
        self.assertEqual(len(violations), 1)
        self.assertIn("failed to parse", violations[0])


if __name__ == "__main__":
    unittest.main()
