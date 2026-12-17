-- The attempt whose disk an upgrading restore committed, written in the
-- transaction that binds the target and records `started`. A leftover
-- committed attempt disk is that attempt's displaced copy only when this
-- names it; the local artifact pin can't say so once the sandbox suspends
-- again. NULL until a restore upgrade binds, and on every row before this
-- release, which never committed one.
ALTER TABLE sandboxes ADD COLUMN restore_upgrade_bound_attempt_id TEXT;
