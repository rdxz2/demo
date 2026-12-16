-- Local PostgreSQL bootstrap for demo stack
-- Runs once on fresh volume initialization via /docker-entrypoint-initdb.d/

-- Roles
CREATE USER repl WITH PASSWORD '12321' LOGIN REPLICATION;
CREATE USER dummy WITH PASSWORD '12321' LOGIN;
CREATE USER airflow WITH PASSWORD '12321' LOGIN;
CREATE USER metabase WITH PASSWORD '12321' LOGIN;

-- Databases
CREATE DATABASE dummydb OWNER dummy;
CREATE DATABASE cdcdb OWNER repl;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE metabase OWNER metabase;

GRANT ALL PRIVILEGES ON DATABASE dummydb TO dummy;
GRANT ALL PRIVILEGES ON DATABASE dummydb TO repl;
GRANT ALL PRIVILEGES ON DATABASE cdcdb TO repl;
GRANT ALL PRIVILEGES ON DATABASE cdcdb TO airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
GRANT ALL PRIVILEGES ON DATABASE metabase TO metabase;

-- dummydb: replication slot, publication, cdc schema, and default privileges
\c dummydb
CREATE PUBLICATION "repl" FOR ALL TABLES;
SELECT pg_create_logical_replication_slot('repl_dummydb', 'pgoutput');

CREATE SCHEMA IF NOT EXISTS cdc AUTHORIZATION repl;

GRANT USAGE, CREATE ON SCHEMA public TO dummy;
GRANT USAGE ON SCHEMA public TO repl, metabase;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO repl, metabase;
ALTER DEFAULT PRIVILEGES FOR ROLE dummy IN SCHEMA public GRANT SELECT ON TABLES TO repl, metabase;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO repl, metabase;

-- cdcdb metadata database
\c cdcdb
GRANT USAGE, CREATE ON SCHEMA public TO repl;
GRANT USAGE, CREATE ON SCHEMA public TO airflow;
ALTER DEFAULT PRIVILEGES FOR ROLE repl IN SCHEMA public GRANT ALL ON TABLES TO airflow;

-- airflow metadata database
\c airflow
GRANT USAGE, CREATE ON SCHEMA public TO airflow;
GRANT USAGE ON SCHEMA public TO metabase;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase;
ALTER DEFAULT PRIVILEGES FOR ROLE airflow IN SCHEMA public GRANT SELECT ON TABLES TO metabase;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO metabase;

-- metabase metadata database + replication setup
\c metabase
CREATE PUBLICATION "metabase" FOR ALL TABLES;
SELECT pg_create_logical_replication_slot('repl_metabase', 'pgoutput');

GRANT USAGE, CREATE ON SCHEMA public TO metabase;
GRANT USAGE ON SCHEMA public TO repl;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO repl;
ALTER DEFAULT PRIVILEGES FOR ROLE metabase IN SCHEMA public GRANT SELECT ON TABLES TO repl;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public GRANT SELECT ON TABLES TO repl;

CREATE OR REPLACE FUNCTION f__set_replica_identity_full()
RETURNS event_trigger AS $$
DECLARE
    obj record;
    has_pk boolean;
BEGIN
    FOR obj IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP
        IF obj.object_type = 'table' THEN
            SELECT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = format('%I.%I', obj.schema_name, obj.objid::regclass)::regclass
                  AND contype = 'p'
            ) INTO has_pk;

            IF NOT has_pk THEN
                EXECUTE format('ALTER TABLE %I.%I REPLICA IDENTITY FULL', obj.schema_name, obj.objid::regclass);
            END IF;
        END IF;
    END LOOP;
END;
$$ LANGUAGE plpgsql;

DROP EVENT TRIGGER IF EXISTS tg__create_table__set_replica_identity_full;
CREATE EVENT TRIGGER tg__create_table__set_replica_identity_full
ON ddl_command_end
WHEN TAG IN ('CREATE TABLE')
EXECUTE FUNCTION f__set_replica_identity_full();
