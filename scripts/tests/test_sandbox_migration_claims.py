"""Schema, uniqueness, non-cascading protection, plain B-tree indexing, and
guarded rollback for sandbox_migration_claims.

Each test migrates a fresh database up to just before this migration, records
the catalog state, and applies the migration. Constraint refusals are checked by
constraint name so an unrelated constraint can't stand in for the new ones.
"""

from __future__ import annotations

import threading
import time
import unittest
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import psycopg
from firewall_rules_postgres import MIGRATIONS_DIR, apply_migrations, fresh_database
from psycopg import errors

VERSION = 20261220233842
UP = MIGRATIONS_DIR / f"{VERSION}_sandbox_migration_claims.up.sql"
DOWN = UP.with_name(UP.name.replace(".up.", ".down."))

TABLE = "sandbox_migration_claims"
LOCAL_ORG = uuid.UUID("00000000-0000-0000-0000-000000000001")
SEED_USER = uuid.UUID(int=0x10)
CLAIMED_AT = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
SUSPEND_CLAIMED_AT = CLAIMED_AT + timedelta(seconds=5)
BOUND_AT = CLAIMED_AT + timedelta(seconds=15)
SETTLED_AT = CLAIMED_AT + timedelta(seconds=45)


def claim(sandbox_id: uuid.UUID, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "claim_nonce": uuid.uuid4(),
        "sandbox_id": sandbox_id,
        "claim_generation": 1,
        "active_sandbox_id": sandbox_id,
        "status": "claimed",
        "campaign_id": "worker-rollout-2026-12",
        "wave_id": "wave-01",
        "owner_id": "cluster-controller-a",
        "source_node_id": uuid.uuid4(),
        "source_execution_id": uuid.uuid4(),
        "source_execution_generation": 3,
        "source_pod_uid": "pod-uid-source-1",
        "source_lifecycle": "started",
        "source_suspend_claimed_at": None,
        "bound_snapshot_id": None,
        "bound_local_artifact_id": None,
        "artifact_bound_at": None,
        "preferred_cohort_key": "space.pplx.net/rollout-cohort",
        "preferred_cohort_value": "green-20261220",
        "destination_node_id": None,
        "destination_execution_id": None,
        "used_fallback": None,
        "claimed_at": CLAIMED_AT,
        "settled_at": None,
    }
    row.update(overrides)
    return row


def insert_claim(conn: psycopg.Connection, row: dict[str, object]) -> None:
    columns = ", ".join(row)
    placeholders = ", ".join(["%s"] * len(row))
    conn.execute(
        f"INSERT INTO {TABLE} ({columns}) VALUES ({placeholders})", tuple(row.values())
    )


class SandboxMigrationClaimsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.url = fresh_database(self, before=VERSION)
        self.conn = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.conn.close)

        present, *self.before = self.catalog()
        self.assertFalse(present)
        apply_migrations(self.url, [UP])
        self.sandbox = self.insert_sandbox()

    def catalog(self) -> tuple[object, ...]:
        return self.conn.execute(
            "SELECT"
            " to_regclass(%s) IS NOT NULL,"
            " (SELECT jsonb_object_agg(conname, pg_get_constraintdef(oid))"
            "  FROM pg_constraint WHERE conrelid = to_regclass(%s)),"
            " (SELECT jsonb_object_agg(c.relname, pg_get_indexdef(i.indexrelid))"
            "  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
            "  WHERE i.indrelid = to_regclass(%s)),"
            " (SELECT jsonb_agg(tgname ORDER BY tgname)"
            "  FROM pg_trigger WHERE tgrelid = to_regclass(%s) AND NOT tgisinternal),"
            " (SELECT jsonb_agg(conname ORDER BY conname)"
            "  FROM pg_constraint WHERE confrelid = 'sandboxes'::regclass),"
            " (SELECT jsonb_agg(column_name ORDER BY ordinal_position)"
            "  FROM information_schema.columns"
            "  WHERE table_schema = 'public' AND table_name = 'sandboxes'),"
            " (SELECT jsonb_agg(column_name ORDER BY ordinal_position)"
            "  FROM information_schema.columns"
            "  WHERE table_schema = 'public' AND table_name = 'snapshots'),"
            " (SELECT jsonb_object_agg(conname, pg_get_constraintdef(oid))"
            "  FROM pg_constraint WHERE conrelid = 'snapshots'::regclass),"
            " (SELECT jsonb_object_agg(c.relname, pg_get_indexdef(i.indexrelid))"
            "  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
            "  WHERE i.indrelid = 'snapshots'::regclass)",
            (TABLE, TABLE, TABLE, TABLE),
        ).fetchone()

    def insert_sandbox(self, lifecycle: str = "started") -> uuid.UUID:
        sandbox = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)"
            " VALUES (%s, %s, %s, %s, 1)",
            (sandbox, SEED_USER, LOCAL_ORG, lifecycle),
        )
        return sandbox

    def assert_refused(self, constraint: str, **overrides: object) -> None:
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.IntegrityError) as caught,
        ):
            insert_claim(self.conn, claim(self.sandbox, **overrides))
        self.assertEqual(caught.exception.diag.constraint_name, constraint, overrides)

    def test_schema_has_exact_columns_plain_btree_indexes_and_no_v1_marker_changes(
        self,
    ) -> None:
        columns = self.conn.execute(
            "SELECT column_name, data_type, is_nullable"
            " FROM information_schema.columns"
            " WHERE table_schema = 'public' AND table_name = %s"
            " ORDER BY ordinal_position",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            columns,
            [
                ("claim_nonce", "uuid", "NO"),
                ("sandbox_id", "uuid", "NO"),
                ("claim_generation", "bigint", "NO"),
                ("active_sandbox_id", "uuid", "YES"),
                ("status", "text", "NO"),
                ("campaign_id", "text", "NO"),
                ("wave_id", "text", "NO"),
                ("owner_id", "text", "NO"),
                ("source_node_id", "uuid", "NO"),
                ("source_execution_id", "uuid", "NO"),
                ("source_execution_generation", "bigint", "NO"),
                ("source_pod_uid", "text", "NO"),
                ("source_lifecycle", "text", "NO"),
                ("source_suspend_claimed_at", "timestamp with time zone", "YES"),
                ("bound_snapshot_id", "uuid", "YES"),
                ("bound_local_artifact_id", "uuid", "YES"),
                ("artifact_bound_at", "timestamp with time zone", "YES"),
                ("preferred_cohort_key", "text", "YES"),
                ("preferred_cohort_value", "text", "YES"),
                ("destination_node_id", "uuid", "YES"),
                ("destination_execution_id", "uuid", "YES"),
                ("used_fallback", "boolean", "YES"),
                ("claimed_at", "timestamp with time zone", "NO"),
                ("updated_at", "timestamp with time zone", "NO"),
                ("settled_at", "timestamp with time zone", "YES"),
            ],
        )

        # Plain B-tree indexes only (no partial indexes anywhere on the table)
        # with exact ordered key columns for every access path.
        indexes = self.conn.execute(
            "SELECT"
            "  c.relname,"
            "  am.amname,"
            "  i.indpred IS NOT NULL,"
            "  (SELECT array_agg(a.attname ORDER BY k.ord)"
            "   FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)"
            "   JOIN pg_attribute a"
            "     ON a.attrelid = i.indrelid AND a.attnum = k.attnum)"
            " FROM pg_index i"
            " JOIN pg_class c ON c.oid = i.indexrelid"
            " JOIN pg_am am ON am.oid = c.relam"
            " WHERE i.indrelid = to_regclass(%s)"
            " ORDER BY c.relname",
            (TABLE,),
        ).fetchall()
        self.assertEqual(
            indexes,
            [
                (
                    f"{TABLE}_active_sandbox_id_key",
                    "btree",
                    False,
                    ["active_sandbox_id"],
                ),
                (
                    f"{TABLE}_campaign_wave_status_idx",
                    "btree",
                    False,
                    ["campaign_id", "wave_id", "status"],
                ),
                (f"{TABLE}_pkey", "btree", False, ["claim_nonce"]),
                (
                    f"{TABLE}_sandbox_generation_key",
                    "btree",
                    False,
                    ["sandbox_id", "claim_generation"],
                ),
                (f"{TABLE}_settled_at_idx", "btree", False, ["settled_at"]),
                (
                    f"{TABLE}_source_node_status_idx",
                    "btree",
                    False,
                    ["source_node_id", "status"],
                ),
                (
                    f"{TABLE}_status_claimed_idx",
                    "btree",
                    False,
                    ["status", "claimed_at"],
                ),
            ],
        )

        # sandboxes columns (including v1 evacuation_restore_target) are unchanged,
        # snapshots gains only nullable migration_claim_nonce (no FK, no index).
        _, *after = self.catalog()
        self.assertEqual(after[4], self.before[4])  # sandboxes columns
        self.assertEqual(
            after[5], [*self.before[5], "migration_claim_nonce"]
        )  # snapshots columns
        self.assertEqual(after[6], self.before[6])  # snapshots constraints unchanged
        self.assertEqual(after[7], self.before[7])  # snapshots indexes unchanged

        snap_col = self.conn.execute(
            "SELECT data_type, is_nullable, column_default"
            " FROM information_schema.columns"
            " WHERE table_schema = 'public'"
            "   AND table_name = 'snapshots'"
            "   AND column_name = 'migration_claim_nonce'"
        ).fetchone()
        self.assertEqual(snap_col, ("uuid", "YES", None))

        # Ordinary snapshot inserts leave migration_claim_nonce NULL; migration
        # captures can stamp a claim_nonce UUID.
        ordinary_snap = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO snapshots (id, sandbox_id, org_id, type, state)"
            " VALUES (%s, %s, %s, 'full', 'ready')",
            (ordinary_snap, self.sandbox, LOCAL_ORG),
        )
        self.assertIsNone(
            self.conn.execute(
                "SELECT migration_claim_nonce FROM snapshots WHERE id = %s",
                (ordinary_snap,),
            ).fetchone()[0]
        )
        migration_snap = uuid.uuid4()
        stamped_nonce = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO snapshots"
            " (id, sandbox_id, org_id, type, state, migration_claim_nonce)"
            " VALUES (%s, %s, %s, 'full', 'ready', %s)",
            (migration_snap, self.sandbox, LOCAL_ORG, stamped_nonce),
        )
        self.assertEqual(
            self.conn.execute(
                "SELECT migration_claim_nonce FROM snapshots WHERE id = %s",
                (migration_snap,),
            ).fetchone()[0],
            stamped_nonce,
        )

        self.conn.execute(
            "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = %s",
            (self.sandbox,),
        )
        target = self.conn.execute(
            "SELECT evacuation_restore_target FROM sandboxes WHERE id = %s",
            (self.sandbox,),
        ).fetchone()[0]
        self.assertEqual(target, "started")

    def test_valid_shapes_optional_cohort_and_lifecycle_transitions(self) -> None:
        # Cohort preference is optional (both NULL is valid) and paused source lifecycle is valid.
        # Seed an explicitly old updated_at so the trigger assertion below catches a missing trigger
        # regardless of clock resolution.
        seeded_updated_at = datetime(2020, 1, 1, tzinfo=UTC)
        no_cohort = claim(
            self.sandbox,
            source_lifecycle="paused",
            preferred_cohort_key=None,
            preferred_cohort_value=None,
            updated_at=seeded_updated_at,
        )
        insert_claim(self.conn, no_cohort)
        initial_updated = self.conn.execute(
            f"SELECT updated_at FROM {TABLE} WHERE claim_nonce = %s",
            (no_cohort["claim_nonce"],),
        ).fetchone()[0]
        self.assertEqual(initial_updated, seeded_updated_at)

        # Claim migration-owned source suspension -> suspending.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'suspending',"
            "     source_suspend_claimed_at = %s"
            " WHERE claim_nonce = %s",
            (SUSPEND_CLAIMED_AT, no_cohort["claim_nonce"]),
        )
        after_suspend_claim_updated = self.conn.execute(
            f"SELECT updated_at FROM {TABLE} WHERE claim_nonce = %s",
            (no_cohort["claim_nonce"],),
        ).fetchone()[0]
        self.assertGreater(after_suspend_claim_updated, initial_updated)

        # Bind exact durable artifact -> artifact_bound.
        snap_id = uuid.uuid4()
        art_id = uuid.uuid4()
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'artifact_bound',"
            "     bound_snapshot_id = %s,"
            "     bound_local_artifact_id = %s,"
            "     artifact_bound_at = %s"
            " WHERE claim_nonce = %s",
            (snap_id, art_id, BOUND_AT, no_cohort["claim_nonce"]),
        )
        after_bind_updated = self.conn.execute(
            f"SELECT updated_at FROM {TABLE} WHERE claim_nonce = %s",
            (no_cohort["claim_nonce"],),
        ).fetchone()[0]
        self.assertGreaterEqual(after_bind_updated, after_suspend_claim_updated)

        # Explicit completion clears active_sandbox_id, records non-source
        # destination + fallback outcome, and sets settled_at. With no
        # preferred_cohort_key, used_fallback must be FALSE.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'completed',"
            "     active_sandbox_id = NULL,"
            "     destination_node_id = %s,"
            "     destination_execution_id = %s,"
            "     used_fallback = FALSE,"
            "     settled_at = %s"
            " WHERE claim_nonce = %s",
            (uuid.uuid4(), uuid.uuid4(), SETTLED_AT, no_cohort["claim_nonce"]),
        )

        # With a preferred cohort, completion accepts both used_fallback=False
        # (landed on preferred green cohort) and used_fallback=True (fallback).
        for gen, used_fallback in ((2, False), (3, True)):
            insert_claim(
                self.conn,
                claim(
                    self.sandbox,
                    claim_generation=gen,
                    status="completed",
                    active_sandbox_id=None,
                    source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
                    bound_snapshot_id=uuid.uuid4(),
                    bound_local_artifact_id=uuid.uuid4(),
                    artifact_bound_at=BOUND_AT,
                    destination_node_id=uuid.uuid4(),
                    destination_execution_id=uuid.uuid4(),
                    used_fallback=used_fallback,
                    settled_at=SETTLED_AT,
                ),
            )

        # Safe cancellation from 'claimed' (before suspend claim, all suspend/bound
        # columns remain NULL) on gen 4, reusing the same source execution identity.
        src_exec_id = uuid.uuid4()
        pre_suspend_cancel = claim(
            self.sandbox,
            claim_generation=4,
            source_execution_id=src_exec_id,
            source_execution_generation=4,
            status="cancelled",
            active_sandbox_id=None,
            settled_at=SETTLED_AT,
        )
        insert_claim(self.conn, pre_suspend_cancel)

        # Safe cancellation from 'suspending' (source_suspend_claimed_at set,
        # bound_* remain NULL) on gen 5.
        suspending_cancel = claim(
            self.sandbox,
            claim_generation=5,
            source_execution_id=src_exec_id,
            source_execution_generation=4,
            status="cancelled",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            settled_at=SETTLED_AT,
        )
        insert_claim(self.conn, suspending_cancel)

        # Re-enrolling and cancelling after artifact_bound (both suspend claim
        # and bound_* set) on gen 6 succeeds.
        post_bind_cancel = claim(
            self.sandbox,
            claim_generation=6,
            source_execution_id=src_exec_id,
            source_execution_generation=4,
            status="cancelled",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            settled_at=SETTLED_AT,
        )
        insert_claim(self.conn, post_bind_cancel)

        count = self.conn.execute(
            f"SELECT COUNT(*) FROM {TABLE} WHERE sandbox_id = %s", (self.sandbox,)
        ).fetchone()[0]
        self.assertEqual(count, 6)

    def test_uniqueness_idempotency_and_generation_fencing(self) -> None:
        first = claim(self.sandbox, claim_generation=1)
        insert_claim(self.conn, first)

        # Exact duplicate claim_nonce is refused (even on a different sandbox).
        other_sandbox = self.insert_sandbox()
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.UniqueViolation) as caught,
        ):
            insert_claim(
                self.conn,
                claim(other_sandbox, claim_nonce=first["claim_nonce"]),
            )
        self.assertEqual(caught.exception.diag.constraint_name, f"{TABLE}_pkey")

        # Second active claim for the same sandbox is refused even with a new
        # nonce, higher generation, and different campaign/wave/owner.
        self.assert_refused(
            f"{TABLE}_active_sandbox_id_key",
            claim_generation=2,
            campaign_id="other-campaign",
            wave_id="wave-02",
            owner_id="cluster-controller-b",
        )

        # Settle gen 1: replay of gen 1 is still refused by (sandbox_id, claim_generation),
        # while gen 2 can now become the new active claim.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'cancelled', active_sandbox_id = NULL, settled_at = %s"
            " WHERE claim_nonce = %s",
            (SETTLED_AT, first["claim_nonce"]),
        )
        self.assert_refused(
            f"{TABLE}_sandbox_generation_key",
            claim_generation=1,
        )
        insert_claim(self.conn, claim(self.sandbox, claim_generation=2))

    def test_concurrent_exclusive_claim_race_admits_only_one_winner(self) -> None:
        barrier = threading.Barrier(2)

        def racer(gen: int, owner: str) -> str:
            with psycopg.connect(self.url, autocommit=True) as conn:
                barrier.wait(timeout=5)
                try:
                    insert_claim(
                        conn,
                        claim(
                            self.sandbox,
                            claim_generation=gen,
                            owner_id=owner,
                        ),
                    )
                    return "ok"
                except errors.UniqueViolation as exc:
                    return str(exc.diag.constraint_name)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(racer, 1, "owner-a")
            f2 = pool.submit(racer, 2, "owner-b")
            outcomes = sorted([f1.result(timeout=10), f2.result(timeout=10)])

        self.assertEqual(outcomes, ["ok", f"{TABLE}_active_sandbox_id_key"])

    def test_check_constraints_and_active_fk_refuse_invalid_rows(self) -> None:
        # Nonexistent sandbox refused on active claim.
        missing = uuid.uuid4()
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.ForeignKeyViolation) as caught,
        ):
            insert_claim(self.conn, claim(missing))
        self.assertEqual(
            caught.exception.diag.constraint_name,
            f"{TABLE}_active_sandbox_id_fkey",
        )

        # Positive generations.
        for bad_gen in (0, -1):
            self.assert_refused(
                f"{TABLE}_claim_generation_check", claim_generation=bad_gen
            )
            self.assert_refused(
                f"{TABLE}_source_execution_generation_check",
                source_execution_generation=bad_gen,
            )

        # Status domain (pass settled slot shape so active_slot_check does not
        # preempt status_check in PostgreSQL's alphabetical check order).
        for bad_status in ("", "pending", "expired", "restoring"):
            self.assert_refused(
                f"{TABLE}_status_check",
                status=bad_status,
                active_sandbox_id=None,
                settled_at=SETTLED_AT,
            )

        # Active slot and settled_at pairing.
        other = self.insert_sandbox()
        self.assert_refused(
            f"{TABLE}_active_slot_check", status="claimed", active_sandbox_id=None
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check", status="claimed", active_sandbox_id=other
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check", status="claimed", settled_at=SETTLED_AT
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="suspending",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="suspending",
            active_sandbox_id=other,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="suspending",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="artifact_bound",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="completed",
            active_sandbox_id=self.sandbox,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="completed",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=None,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="cancelled",
            active_sandbox_id=self.sandbox,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_active_slot_check",
            status="cancelled",
            active_sandbox_id=None,
            settled_at=None,
        )

        # Non-empty campaign, wave, owner, and source_pod_uid identifiers.
        for blank in ("", "   ", "\t\r\n"):
            self.assert_refused(f"{TABLE}_campaign_id_check", campaign_id=blank)
            self.assert_refused(f"{TABLE}_wave_id_check", wave_id=blank)
            self.assert_refused(f"{TABLE}_owner_id_check", owner_id=blank)
            self.assert_refused(f"{TABLE}_source_pod_uid_check", source_pod_uid=blank)

        # Source lifecycle domain (must use SPACE sandboxes.lifecycle values).
        for bad_lc in ("running", "suspended", "stopped", "deleted"):
            self.assert_refused(
                f"{TABLE}_source_lifecycle_check", source_lifecycle=bad_lc
            )

        # Suspend-claim timestamp, artifact binding triple, and status alignment.
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="claimed",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="claimed",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="suspending",
            source_suspend_claimed_at=None,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="suspending",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="artifact_bound",
            source_suspend_claimed_at=None,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="artifact_bound",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=None,
            bound_local_artifact_id=None,
            artifact_bound_at=None,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="artifact_bound",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=None,
            artifact_bound_at=BOUND_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="completed",
            active_sandbox_id=None,
            source_suspend_claimed_at=None,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="completed",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=None,
            bound_local_artifact_id=None,
            artifact_bound_at=None,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="cancelled",
            active_sandbox_id=None,
            source_suspend_claimed_at=None,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            settled_at=SETTLED_AT,
        )
        self.assert_refused(
            f"{TABLE}_artifact_binding_check",
            status="cancelled",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=None,
            artifact_bound_at=None,
            settled_at=SETTLED_AT,
        )

        # Optional preferred cohort pair must be both NULL or both non-blank.
        self.assert_refused(
            f"{TABLE}_preferred_cohort_check",
            preferred_cohort_key="space.pplx.net/rollout-cohort",
            preferred_cohort_value=None,
        )
        self.assert_refused(
            f"{TABLE}_preferred_cohort_check",
            preferred_cohort_key=None,
            preferred_cohort_value="green-1",
        )
        self.assert_refused(
            f"{TABLE}_preferred_cohort_check",
            preferred_cohort_key="   ",
            preferred_cohort_value="green-1",
        )
        self.assert_refused(
            f"{TABLE}_preferred_cohort_check",
            preferred_cohort_key="space.pplx.net/rollout-cohort",
            preferred_cohort_value=" ",
        )

        # Completion outcome columns (destination_node_id, destination_execution_id, used_fallback).
        # Must all be NULL on non-completed statuses.
        for bad_non_completed in (
            {"status": "claimed", "destination_node_id": uuid.uuid4()},
            {"status": "claimed", "destination_execution_id": uuid.uuid4()},
            {"status": "claimed", "used_fallback": False},
            {
                "status": "suspending",
                "source_suspend_claimed_at": SUSPEND_CLAIMED_AT,
                "destination_node_id": uuid.uuid4(),
            },
            {
                "status": "suspending",
                "source_suspend_claimed_at": SUSPEND_CLAIMED_AT,
                "destination_execution_id": uuid.uuid4(),
            },
            {
                "status": "suspending",
                "source_suspend_claimed_at": SUSPEND_CLAIMED_AT,
                "used_fallback": False,
            },
            {
                "status": "artifact_bound",
                "source_suspend_claimed_at": SUSPEND_CLAIMED_AT,
                "bound_snapshot_id": uuid.uuid4(),
                "bound_local_artifact_id": uuid.uuid4(),
                "artifact_bound_at": BOUND_AT,
                "destination_node_id": uuid.uuid4(),
            },
            {
                "status": "cancelled",
                "active_sandbox_id": None,
                "settled_at": SETTLED_AT,
                "used_fallback": False,
            },
        ):
            self.assert_refused(
                f"{TABLE}_completion_outcome_check", **bad_non_completed
            )

        # Must all be NOT NULL on completed, with non-source destination and
        # used_fallback = FALSE whenever preferred_cohort_key IS NULL.
        src_node = uuid.uuid4()
        src_exec = uuid.uuid4()
        completed_base = {
            "status": "completed",
            "active_sandbox_id": None,
            "source_node_id": src_node,
            "source_execution_id": src_exec,
            "source_suspend_claimed_at": SUSPEND_CLAIMED_AT,
            "bound_snapshot_id": uuid.uuid4(),
            "bound_local_artifact_id": uuid.uuid4(),
            "artifact_bound_at": BOUND_AT,
            "destination_node_id": uuid.uuid4(),
            "destination_execution_id": uuid.uuid4(),
            "used_fallback": False,
            "settled_at": SETTLED_AT,
        }
        for bad_completed in (
            {**completed_base, "destination_node_id": None},
            {**completed_base, "destination_execution_id": None},
            {**completed_base, "used_fallback": None},
            {**completed_base, "destination_node_id": src_node},
            {**completed_base, "destination_execution_id": src_exec},
            {
                **completed_base,
                "preferred_cohort_key": None,
                "preferred_cohort_value": None,
                "used_fallback": True,
            },
        ):
            self.assert_refused(f"{TABLE}_completion_outcome_check", **bad_completed)

        # Monotonic timestamps.
        self.assert_refused(
            f"{TABLE}_timestamps_check",
            status="suspending",
            source_suspend_claimed_at=CLAIMED_AT - timedelta(seconds=1),
        )
        self.assert_refused(
            f"{TABLE}_timestamps_check",
            status="artifact_bound",
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=SUSPEND_CLAIMED_AT - timedelta(seconds=1),
        )
        self.assert_refused(
            f"{TABLE}_timestamps_check",
            status="cancelled",
            active_sandbox_id=None,
            settled_at=CLAIMED_AT - timedelta(seconds=1),
        )
        self.assert_refused(
            f"{TABLE}_timestamps_check",
            status="cancelled",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            settled_at=SUSPEND_CLAIMED_AT - timedelta(seconds=1),
        )
        self.assert_refused(
            f"{TABLE}_timestamps_check",
            status="completed",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=BOUND_AT - timedelta(seconds=1),
        )

    def test_no_destructive_cascade_of_active_claim_and_ordinary_cleanup_of_settled_history(
        self,
    ) -> None:
        active = claim(self.sandbox, claim_generation=1)
        insert_claim(self.conn, active)

        # Deleting the sandbox while claimed is refused (no silent cascade).
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.ForeignKeyViolation) as caught,
        ):
            self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))
        self.assertEqual(
            caught.exception.diag.constraint_name,
            f"{TABLE}_active_sandbox_id_fkey",
        )

        # Claim remains intact after refused sandbox delete.
        still_active = self.conn.execute(
            f"SELECT status, active_sandbox_id FROM {TABLE} WHERE claim_nonce = %s",
            (active["claim_nonce"],),
        ).fetchone()
        self.assertEqual(still_active, ("claimed", self.sandbox))

        # Transition to suspending; sandbox delete is still refused while suspending.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'suspending',"
            "     source_suspend_claimed_at = %s"
            " WHERE claim_nonce = %s",
            (SUSPEND_CLAIMED_AT, active["claim_nonce"]),
        )
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.ForeignKeyViolation),
        ):
            self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))

        # Bind artifact; sandbox delete is still refused while artifact_bound.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'artifact_bound',"
            "     bound_snapshot_id = %s,"
            "     bound_local_artifact_id = %s,"
            "     artifact_bound_at = %s"
            " WHERE claim_nonce = %s",
            (uuid.uuid4(), uuid.uuid4(), BOUND_AT, active["claim_nonce"]),
        )
        with (
            self.conn.transaction(force_rollback=True),
            self.assertRaises(errors.ForeignKeyViolation),
        ):
            self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))

        # Once explicitly completed, deleting the sandbox succeeds (ordinary
        # tombstone reaping / deletion works) and settled claim history remains
        # auditable until pruned by settled_at.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'completed',"
            "     active_sandbox_id = NULL,"
            "     destination_node_id = %s,"
            "     destination_execution_id = %s,"
            "     used_fallback = FALSE,"
            "     settled_at = %s"
            " WHERE claim_nonce = %s",
            (uuid.uuid4(), uuid.uuid4(), SETTLED_AT, active["claim_nonce"]),
        )
        self.conn.execute("DELETE FROM sandboxes WHERE id = %s", (self.sandbox,))

        # Settled history row survives sandbox deletion and can be pruned independently.
        other = self.insert_sandbox()
        other_active = claim(other, claim_generation=1)
        insert_claim(self.conn, other_active)

        deleted = self.conn.execute(
            f"DELETE FROM {TABLE} WHERE settled_at < %s RETURNING claim_nonce",
            (SETTLED_AT + timedelta(seconds=1),),
        ).fetchall()
        self.assertEqual(deleted, [(active["claim_nonce"],)])

        # Active claim on another sandbox is untouched by settled-history pruning.
        remaining = self.conn.execute(f"SELECT claim_nonce FROM {TABLE}").fetchall()
        self.assertEqual(remaining, [(other_active["claim_nonce"],)])

    def test_source_node_execution_and_snapshot_cleanup_neither_cascades_nor_blocks(
        self,
    ) -> None:
        node_id = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO nodes (id, role, managed_by) VALUES (%s, 'worker', 'k8s')",
            (node_id,),
        )
        exec_id = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO sandbox_k8s_executions"
            " (id, sandbox_id, generation, pod_name, pod_namespace, state, active)"
            " VALUES (%s, %s, 3, %s, 'space', 'running', true)",
            (exec_id, self.sandbox, f"space-sbx-{self.sandbox.hex}-g3"),
        )
        snap_id = uuid.uuid4()
        art_id = uuid.uuid4()
        claim_nonce = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO snapshots"
            " (id, sandbox_id, org_id, type, state, source_node_id,"
            "  local_artifact_id, artifact_kind, artifact_origin, generation,"
            "  migration_claim_nonce)"
            " VALUES (%s, %s, %s, 'full', 'ready', %s, %s, 'full', 'suspend', 3, %s)",
            (snap_id, self.sandbox, LOCAL_ORG, node_id, art_id, claim_nonce),
        )

        row = claim(
            self.sandbox,
            claim_nonce=claim_nonce,
            status="artifact_bound",
            source_node_id=node_id,
            source_execution_id=exec_id,
            source_execution_generation=3,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=snap_id,
            bound_local_artifact_id=art_id,
            artifact_bound_at=BOUND_AT,
        )
        insert_claim(self.conn, row)

        # Retiring/deleting the source node, execution, and snapshot neither
        # blocks cleanup nor cascades away the active migration claim.
        self.conn.execute("DELETE FROM snapshots WHERE id = %s", (snap_id,))
        self.conn.execute(
            "DELETE FROM sandbox_k8s_executions WHERE id = %s", (exec_id,)
        )
        self.conn.execute("DELETE FROM nodes WHERE id = %s", (node_id,))

        surviving = self.conn.execute(
            f"SELECT status, source_node_id, source_execution_id, bound_snapshot_id"
            f" FROM {TABLE} WHERE claim_nonce = %s",
            (row["claim_nonce"],),
        ).fetchone()
        self.assertEqual(surviving, ("artifact_bound", node_id, exec_id, snap_id))

        # Completing onto a destination node/execution and later deleting them
        # neither blocks cleanup nor cascades away settled claim history.
        dst_node_id = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO nodes (id, role, managed_by) VALUES (%s, 'worker', 'k8s')",
            (dst_node_id,),
        )
        dst_exec_id = uuid.uuid4()
        self.conn.execute(
            "INSERT INTO sandbox_k8s_executions"
            " (id, sandbox_id, generation, pod_name, pod_namespace, state, active)"
            " VALUES (%s, %s, 4, %s, 'space', 'running', true)",
            (dst_exec_id, self.sandbox, f"space-sbx-{self.sandbox.hex}-g4"),
        )
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'completed',"
            "     active_sandbox_id = NULL,"
            "     destination_node_id = %s,"
            "     destination_execution_id = %s,"
            "     used_fallback = FALSE,"
            "     settled_at = %s"
            " WHERE claim_nonce = %s",
            (dst_node_id, dst_exec_id, SETTLED_AT, row["claim_nonce"]),
        )
        self.conn.execute(
            "DELETE FROM sandbox_k8s_executions WHERE id = %s", (dst_exec_id,)
        )
        self.conn.execute("DELETE FROM nodes WHERE id = %s", (dst_node_id,))
        completed = self.conn.execute(
            f"SELECT status, destination_node_id, destination_execution_id, used_fallback"
            f" FROM {TABLE} WHERE claim_nonce = %s",
            (row["claim_nonce"],),
        ).fetchone()
        self.assertEqual(completed, ("completed", dst_node_id, dst_exec_id, False))

    def test_down_refuses_active_claims_including_concurrent_race(self) -> None:
        # Active 'claimed' row blocks rollback and preserves snapshots.migration_claim_nonce.
        row = claim(self.sandbox, claim_generation=1)
        insert_claim(self.conn, row)
        with self.assertRaises(errors.ObjectInUse):
            apply_migrations(self.url, [DOWN])
        self.assertIsNotNone(
            self.conn.execute("SELECT to_regclass(%s)", (TABLE,)).fetchone()[0]
        )
        self.assertIsNotNone(
            self.conn.execute(
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_schema = 'public'"
                "   AND table_name = 'snapshots'"
                "   AND column_name = 'migration_claim_nonce'"
            ).fetchone()
        )

        # Active 'suspending' row also blocks rollback.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'suspending',"
            "     source_suspend_claimed_at = %s"
            " WHERE claim_nonce = %s",
            (SUSPEND_CLAIMED_AT, row["claim_nonce"]),
        )
        with self.assertRaises(errors.ObjectInUse):
            apply_migrations(self.url, [DOWN])

        # Active 'artifact_bound' row also blocks rollback.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'artifact_bound',"
            "     bound_snapshot_id = %s,"
            "     bound_local_artifact_id = %s,"
            "     artifact_bound_at = %s"
            " WHERE claim_nonce = %s",
            (uuid.uuid4(), uuid.uuid4(), BOUND_AT, row["claim_nonce"]),
        )
        with self.assertRaises(errors.ObjectInUse):
            apply_migrations(self.url, [DOWN])

        # Settle so the pre-lock check would pass, then race a concurrent active
        # claim insert while DOWN is waiting on the sandboxes lock.
        self.conn.execute(
            f"UPDATE {TABLE}"
            " SET status = 'completed',"
            "     active_sandbox_id = NULL,"
            "     destination_node_id = %s,"
            "     destination_execution_id = %s,"
            "     used_fallback = FALSE,"
            "     settled_at = %s"
            " WHERE claim_nonce = %s",
            (uuid.uuid4(), uuid.uuid4(), SETTLED_AT, row["claim_nonce"]),
        )

        racer = psycopg.connect(self.url, autocommit=False)
        self.addCleanup(racer.close)
        racer.execute(
            "SELECT id FROM sandboxes WHERE id = %s FOR UPDATE", (self.sandbox,)
        )

        with ThreadPoolExecutor(max_workers=1) as pool:
            down_future: Future[None] = pool.submit(apply_migrations, self.url, [DOWN])
            # Wait until DOWN is blocked on sandboxes ACCESS EXCLUSIVE lock.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                waiting = self.conn.execute(
                    "SELECT COUNT(*) FROM pg_locks"
                    " WHERE relation = 'sandboxes'::regclass"
                    "   AND mode = 'AccessExclusiveLock'"
                    "   AND NOT granted"
                ).fetchone()[0]
                if waiting > 0:
                    break
                time.sleep(0.02)
            self.assertGreater(waiting, 0, "DOWN did not block on sandboxes lock")

            # Commit a new active claim while DOWN is waiting, then release lock.
            insert_claim(racer, claim(self.sandbox, claim_generation=2))
            racer.commit()

            with self.assertRaises(errors.ObjectInUse):
                down_future.result(timeout=10)

        self.assertIsNotNone(
            self.conn.execute("SELECT to_regclass(%s)", (TABLE,)).fetchone()[0]
        )

    def test_down_succeeds_when_empty_or_settled_and_restores_catalog(self) -> None:
        # Insert settled outcomes (completed and cancelled) plus a snapshot row
        # with migration_claim_nonce stamped so rollback exercises dropping the
        # populated column alongside the table.
        completed_claim = claim(
            self.sandbox,
            claim_generation=1,
            status="completed",
            active_sandbox_id=None,
            source_suspend_claimed_at=SUSPEND_CLAIMED_AT,
            bound_snapshot_id=uuid.uuid4(),
            bound_local_artifact_id=uuid.uuid4(),
            artifact_bound_at=BOUND_AT,
            destination_node_id=uuid.uuid4(),
            destination_execution_id=uuid.uuid4(),
            used_fallback=False,
            settled_at=SETTLED_AT,
        )
        insert_claim(self.conn, completed_claim)
        self.conn.execute(
            "INSERT INTO snapshots"
            " (id, sandbox_id, org_id, type, state, migration_claim_nonce)"
            " VALUES (%s, %s, %s, 'full', 'ready', %s)",
            (
                completed_claim["bound_snapshot_id"],
                self.sandbox,
                LOCAL_ORG,
                completed_claim["claim_nonce"],
            ),
        )
        insert_claim(
            self.conn,
            claim(
                self.sandbox,
                claim_generation=2,
                status="cancelled",
                active_sandbox_id=None,
                settled_at=SETTLED_AT,
            ),
        )

        apply_migrations(self.url, [DOWN])
        present, *after_down = self.catalog()
        self.assertFalse(present)
        self.assertEqual(after_down, self.before)

        # Clean re-apply and empty rollback.
        apply_migrations(self.url, [UP])
        apply_migrations(self.url, [DOWN])
        present, *after_second_down = self.catalog()
        self.assertFalse(present)
        self.assertEqual(after_second_down, self.before)


if __name__ == "__main__":
    unittest.main()
