-- Forward-only reconciliation for legacy production databases.
-- The pre-existing signal tables are retained; no rows are deleted or rewritten.
-- IDs are widened to match BIGSERIAL and the SQLAlchemy BigInteger mappings.
ALTER TABLE signal_events ALTER COLUMN id TYPE BIGINT;
ALTER SEQUENCE signal_events_id_seq AS BIGINT;
ALTER TABLE alert_outbox ALTER COLUMN id TYPE BIGINT;
ALTER SEQUENCE alert_outbox_id_seq AS BIGINT;
ALTER TABLE alert_deliveries ALTER COLUMN id TYPE BIGINT;
ALTER SEQUENCE alert_deliveries_id_seq AS BIGINT;
ALTER TABLE system_health ALTER COLUMN id TYPE BIGINT;
ALTER SEQUENCE system_health_id_seq AS BIGINT;

-- Restore server-side defaults expected by the migration contract.
ALTER TABLE instruments ALTER COLUMN active SET DEFAULT TRUE;
ALTER TABLE market_sessions ALTER COLUMN source SET DEFAULT 'calendar';
ALTER TABLE signals ALTER COLUMN metadata_json SET DEFAULT '{}';
ALTER TABLE signals ALTER COLUMN relation SET DEFAULT 'INDEPENDENT';
ALTER TABLE signal_events ALTER COLUMN timestamp SET DEFAULT now();
ALTER TABLE signal_events ALTER COLUMN payload_json SET DEFAULT '{}';
ALTER TABLE active_trades ALTER COLUMN updated_at SET DEFAULT now();
ALTER TABLE alert_outbox ALTER COLUMN status SET DEFAULT 'PENDING';
ALTER TABLE alert_outbox ALTER COLUMN attempts SET DEFAULT 0;
ALTER TABLE alert_deliveries ALTER COLUMN attempted_at SET DEFAULT now();
ALTER TABLE module_state ALTER COLUMN updated_at SET DEFAULT now();
ALTER TABLE system_health ALTER COLUMN checked_at SET DEFAULT now();
ALTER TABLE system_health ALTER COLUMN details_json SET DEFAULT '{}';
ALTER TABLE backtest_runs ALTER COLUMN created_at SET DEFAULT now();
ALTER TABLE domain_events ALTER COLUMN schema_version SET DEFAULT 1;
ALTER TABLE domain_events ALTER COLUMN source SET DEFAULT 'application';
ALTER TABLE domain_events ALTER COLUMN occurred_at SET DEFAULT now();
ALTER TABLE domain_events ALTER COLUMN recorded_at SET DEFAULT now();
ALTER TABLE aggregate_snapshots ALTER COLUMN created_at SET DEFAULT now();
ALTER TABLE aggregate_projections ALTER COLUMN updated_at SET DEFAULT now();
ALTER TABLE domain_outbox ALTER COLUMN status SET DEFAULT 'PENDING';
ALTER TABLE domain_outbox ALTER COLUMN attempts SET DEFAULT 0;
ALTER TABLE domain_outbox ALTER COLUMN available_at SET DEFAULT now();
ALTER TABLE domain_outbox ALTER COLUMN created_at SET DEFAULT now();
ALTER TABLE domain_outbox ALTER COLUMN updated_at SET DEFAULT now();
ALTER TABLE aggregate_snapshot_checksums ALTER COLUMN checksum SET DEFAULT '';

-- Reconcile the two positive-version invariants on both legacy and fresh schemas.
ALTER TABLE domain_events DROP CONSTRAINT IF EXISTS domain_events_aggregate_version_check;
ALTER TABLE domain_events ADD CONSTRAINT domain_events_aggregate_version_check CHECK (aggregate_version > 0);
ALTER TABLE domain_events DROP CONSTRAINT IF EXISTS domain_events_schema_version_check;
ALTER TABLE domain_events ADD CONSTRAINT domain_events_schema_version_check CHECK (schema_version > 0);
