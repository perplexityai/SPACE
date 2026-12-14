-- Independent of the build: deleting a template must not cancel cleanup.
CREATE TABLE template_capture_sandboxes (
    sandbox_id    TEXT PRIMARY KEY NOT NULL,
    template      TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    observed      INTEGER NOT NULL DEFAULT 0
);
