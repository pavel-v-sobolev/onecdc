CREATE TABLE dbmerge_tracking (
    id character varying(64) NOT NULL,
    row_kind character varying(16),
    changed_at timestamp with time zone,
    owner character varying(255),
    table_name character varying(255) NOT NULL,
    schema character varying(255),
    scope character varying(255),
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone,
    heartbeat_at timestamp with time zone NOT NULL,
    changed boolean
);
CREATE TABLE onecdc_exchange_nodes (
    queue_guid character varying(64) NOT NULL,
    exchange_name character varying(255),
    reader_owner character varying(255),
    reader_heartbeat_at timestamp with time zone
);
CREATE TABLE onecdc_metadata_objects (
    object_full_name character varying NOT NULL,
    object_full_name_en character varying,
    object_name character varying,
    object_type character varying,
    fields jsonb,
    fields_en jsonb,
    full_load_is_required boolean,
    last_full_load_dt timestamp with time zone,
    pending_cdc_message integer,
    full_load_requested_at timestamp with time zone,
    full_load_request_reason character varying,
    last_full_load_reason character varying,
    last_full_load_rows_modified integer,
    last_full_load_minutes double precision,
    full_load_owner character varying,
    full_load_heartbeat_at timestamp with time zone,
    absent_from_metadata boolean,
    merged_on timestamp with time zone
);
CREATE TABLE onecdc_name_claims (
    scope character varying(255) NOT NULL,
    source_name character varying(255) NOT NULL,
    identifier character varying(63) NOT NULL,
    claimed_at timestamp with time zone NOT NULL
);
CREATE TABLE onecdc_replicator_log (
    id integer NOT NULL,
    exchange character varying,
    object character varying,
    type character varying,
    message_no integer,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    full_load_source character varying,
    full_load_reason character varying,
    status character varying,
    error_message character varying,
    skipped_entry_count integer,
    mark_missing_performed boolean,
    inserted_row_count integer,
    updated_row_count integer,
    deleted_row_count integer,
    total_time numeric
);
CREATE SEQUENCE onecdc_replicator_log_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;
ALTER SEQUENCE onecdc_replicator_log_id_seq OWNED BY onecdc_replicator_log.id;
ALTER TABLE ONLY onecdc_replicator_log ALTER COLUMN id SET DEFAULT nextval('onecdc_replicator_log_id_seq'::regclass);
ALTER TABLE ONLY dbmerge_tracking
    ADD CONSTRAINT dbmerge_tracking_pkey PRIMARY KEY (id);
ALTER TABLE ONLY onecdc_exchange_nodes
    ADD CONSTRAINT onecdc_exchange_nodes_pkey PRIMARY KEY (queue_guid);
ALTER TABLE ONLY onecdc_metadata_objects
    ADD CONSTRAINT onecdc_metadata_objects_pkey PRIMARY KEY (object_full_name);
ALTER TABLE ONLY onecdc_name_claims
    ADD CONSTRAINT onecdc_name_claims_pkey PRIMARY KEY (scope, source_name);
ALTER TABLE ONLY onecdc_replicator_log
    ADD CONSTRAINT onecdc_replicator_log_pkey PRIMARY KEY (id);
CREATE INDEX ix_onecdc_replicator_log_started_at ON onecdc_replicator_log USING btree (started_at);
CREATE INDEX ix_onecdc_replicator_log_unfinished ON onecdc_replicator_log USING btree (started_at) WHERE (finished_at IS NULL);
CREATE UNIQUE INDEX ux_onecdc_name_claims_identifier ON onecdc_name_claims USING btree (scope, identifier);
