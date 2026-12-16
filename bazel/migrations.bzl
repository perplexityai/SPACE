"""Load-time Starlark validation for SQLx migration catalogs under db/."""

def _is_utc_timestamp(version):
    """Whether `version` is a `YYYYMMDDHHMMSS` timestamp in the years 2000 to 2199."""
    if len(version) != 14 or not version.isdigit():
        return False
    year, month, day = int(version[0:4]), int(version[4:6]), int(version[6:8])
    hour, minute, second = int(version[8:10]), int(version[10:12]), int(version[12:14])
    return (
        2000 <= year and year <= 2199 and
        1 <= month and month <= 12 and
        1 <= day and day <= 31 and
        hour <= 23 and minute <= 59 and second <= 59
    )

def assert_migration_filenames(files):
    """Fail at Bazel loading time if db/<store>/*.sql files violate naming or pairing rules.

    Enforces the static repo-wide invariants across every migration catalog:
    1. Every SQL file matches `<digits>_<description>.{up,down}.sql`.
    2. Every `.up.sql` has a matching `.down.sql` and vice versa.
    3. No two `.up.sql` migrations in the same catalog share a numeric version.
    4. Every Postgres migration version is a UTC `YYYYMMDDHHMMSS` timestamp.
       The catalog holds no sequential version any more, so this is the rule
       `scripts/check-migration-versions.sh` applies to each newly added file.

    Args:
      files: List of repo-relative migration paths (e.g. `glob(["db/*/*.sql"])`).
    """
    if not files:
        fail("expected at least one migration file under db/*/*.sql")

    ups_by_catalog = {}
    downs_by_catalog = {}
    versions_by_catalog = {}

    for path in sorted(files):
        parts = path.split("/")
        if len(parts) != 3 or parts[0] != "db":
            fail("unexpected migration path outside db/<store>/: {}".format(path))
        catalog = parts[0] + "/" + parts[1]
        filename = parts[2]

        if filename.endswith(".up.sql"):
            kind = "up"
            stem = filename.removesuffix(".up.sql")
        elif filename.endswith(".down.sql"):
            kind = "down"
            stem = filename.removesuffix(".down.sql")
        else:
            fail("migration file must end with .up.sql or .down.sql: {}".format(path))

        version_str, sep, desc = stem.partition("_")
        if not sep or not version_str or not version_str.isdigit() or not desc:
            fail("migration file must match <digits>_<description>.{up,down}.sql: " + path)

        if catalog == "db/postgres" and not _is_utc_timestamp(version_str):
            fail("Postgres migration version must be a UTC YYYYMMDDHHMMSS timestamp: " + path)

        if kind == "up":
            ups_by_catalog.setdefault(catalog, {})[stem] = path
            version_num = int(version_str, 10)
            versions_by_catalog.setdefault(catalog, {}).setdefault(version_num, []).append(path)
        else:
            downs_by_catalog.setdefault(catalog, {})[stem] = path

    catalogs = sorted({c: True for c in list(ups_by_catalog.keys()) + list(downs_by_catalog.keys())})
    for catalog in catalogs:
        ups = ups_by_catalog.get(catalog, {})
        downs = downs_by_catalog.get(catalog, {})

        missing_downs = sorted([ups[stem] for stem in ups if stem not in downs])
        if missing_downs:
            fail("{}: missing matching .down.sql for: {}".format(catalog, ", ".join(missing_downs)))

        orphan_downs = sorted([downs[stem] for stem in downs if stem not in ups])
        if orphan_downs:
            fail("{}: orphan .down.sql without matching .up.sql: {}".format(catalog, ", ".join(orphan_downs)))

        for version_num, paths in sorted(versions_by_catalog.get(catalog, {}).items()):
            if len(paths) > 1:
                fail("{}: duplicate migration version {}: {}".format(catalog, version_num, ", ".join(paths)))
