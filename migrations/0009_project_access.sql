-- 0009_project_access
-- Add project-scoped roles. Existing project ownership is migrated only when
-- the broker previously recorded an explicit kiber_control_owner marker.

CREATE TABLE project_access (
  project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  principal text NOT NULL
    CHECK (principal ~ '^[a-z0-9][a-z0-9_-]{0,39}$'),
  role text NOT NULL CHECK (role IN ('reader', 'manager', 'owner')),
  grant_source text NOT NULL
    CHECK (grant_source IN ('project_creation', 'legacy_metadata', 'delegation')),
  granted_by text CHECK (granted_by IS NULL OR granted_by ~ '^[a-z0-9][a-z0-9_-]{0,39}$'),
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (project_id, principal)
);

CREATE INDEX idx_project_access_principal_role
  ON project_access (principal, role, project_id);

-- Do not infer ownership from project names, source contents, or old broker
-- rows. `client` was a fixed transport label, not an installation principal,
-- so those projects remain unassigned pending the owner's one-time decision.
INSERT INTO project_access (project_id, principal, role, grant_source, granted_by)
SELECT p.id, p.meta->>'kiber_control_owner', 'owner', 'legacy_metadata', NULL
FROM projects AS p
WHERE p.meta->>'kiber_control_owner' ~ '^[a-z0-9][a-z0-9_-]{0,39}$'
  AND p.meta->>'kiber_control_owner' <> 'client'
ON CONFLICT (project_id, principal) DO NOTHING;

INSERT INTO project_access (project_id, principal, role, grant_source, granted_by)
SELECT p.id, p.meta->>'kiber_control_creator', 'manager', 'legacy_metadata',
       p.meta->>'kiber_control_owner'
FROM projects AS p
WHERE p.meta->>'kiber_control_creator' ~ '^[a-z0-9][a-z0-9_-]{0,39}$'
  AND p.meta->>'kiber_control_creator' <> 'client'
  AND p.meta->>'kiber_control_creator' <> p.meta->>'kiber_control_owner'
ON CONFLICT (project_id, principal) DO NOTHING;

GRANT SELECT, INSERT, UPDATE, DELETE ON project_access TO knowledge_app;
GRANT SELECT ON project_access TO knowledge_reader;

INSERT INTO schema_migrations(version) VALUES ('0009_project_access')
ON CONFLICT DO NOTHING;
