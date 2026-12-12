SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Maintain public.sandboxes.version monotonically on lifecycle or applied_*
-- resource changes. The WHEN clause evaluates in the executor so high-frequency
-- non-lifecycle updates (last_access_at, last_used_at, last_command_at,
-- next_auto_event_at, placement/leases) skip PL/pgSQL execution entirely.
-- Including NEW.version IS DISTINCT FROM OLD.version in WHEN clamps accidental
-- caller writes to version back to OLD.version when no tracked field changed.
CREATE FUNCTION public.sandboxes_bump_version() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
       OR NEW.applied_vcpu IS DISTINCT FROM OLD.applied_vcpu
       OR NEW.applied_memory_mib IS DISTINCT FROM OLD.applied_memory_mib
       OR NEW.applied_disk_mib IS DISTINCT FROM OLD.applied_disk_mib
    THEN
        NEW.version := OLD.version + 1;
    ELSE
        NEW.version := OLD.version;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER sandboxes_version_bump
    BEFORE UPDATE ON public.sandboxes
    FOR EACH ROW
    WHEN (
        NEW.lifecycle IS DISTINCT FROM OLD.lifecycle
        OR NEW.applied_vcpu IS DISTINCT FROM OLD.applied_vcpu
        OR NEW.applied_memory_mib IS DISTINCT FROM OLD.applied_memory_mib
        OR NEW.applied_disk_mib IS DISTINCT FROM OLD.applied_disk_mib
        OR NEW.version IS DISTINCT FROM OLD.version
    )
    EXECUTE FUNCTION public.sandboxes_bump_version();
