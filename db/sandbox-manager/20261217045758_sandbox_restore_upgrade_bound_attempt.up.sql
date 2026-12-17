-- The attempt whose disk an upgrading restore committed, written in the
-- transaction that binds the target and records `started`. A leftover
-- committed attempt disk is that attempt's displaced copy only when this
-- names it; the local artifact pin can't say so once the sandbox suspends
-- again. NULL until a restore upgrade binds, and on every row before this
-- release, which never committed one.
ALTER TABLE sandboxes ADD COLUMN restore_upgrade_bound_attempt_id TEXT;

-- The attempt whose disk an upgrading restore is about to stage, written
-- before the node is asked to stage it. A leftover uncommitted attempt disk
-- is discarded automatically only when this or the bound attempt names it;
-- a snapshot under the same name that this manager didn't stage, such as
-- one an operator took through the node API, is held instead.
ALTER TABLE sandboxes ADD COLUMN restore_upgrade_staged_attempt_id TEXT;
