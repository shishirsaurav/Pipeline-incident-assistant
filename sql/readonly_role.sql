-- Create a strictly read-only SQL role for the investigation agent.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agent_ro') THEN
        CREATE ROLE agent_ro LOGIN PASSWORD 'agent_ro';
    END IF;
END
$$;

ALTER ROLE agent_ro SET default_transaction_read_only = on;
ALTER ROLE agent_ro SET statement_timeout = '10s';

GRANT USAGE ON SCHEMA public TO agent_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO agent_ro;

-- Future tables created by app (e.g. DAG drop/create) stay readable.
ALTER DEFAULT PRIVILEGES FOR ROLE app IN SCHEMA public
    GRANT SELECT ON TABLES TO agent_ro;

-- Block access to internal agent/runbook/evaluation tables.
REVOKE ALL ON TABLE investigations FROM agent_ro;
REVOKE ALL ON TABLE runbook_chunks FROM agent_ro;
