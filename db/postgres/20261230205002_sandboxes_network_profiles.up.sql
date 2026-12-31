-- no-transaction
-- squawk-disable-assume-in-transaction
-- Keep sandbox writes available. If a build fails, follow db/README.md:
-- verify no migration is running and this version is unrecorded, then
-- run the paired concurrent DROP before retrying the build.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY sandboxes_network_profiles ON public.sandboxes USING GIN (egress_profiles);
