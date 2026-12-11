SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

DROP TRIGGER IF EXISTS sandboxes_version_bump ON public.sandboxes;
DROP FUNCTION IF EXISTS public.sandboxes_bump_version();
