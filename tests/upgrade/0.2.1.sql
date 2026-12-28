CREATE TABLE onecdc_handlers (
    name character varying(255) NOT NULL,
    enabled boolean NOT NULL,
    last_run_at timestamp without time zone,
    last_error character varying,
    update_on character varying[],
    on_full_load boolean DEFAULT true NOT NULL,
    update_requested_at timestamp without time zone,
    full_rebuild_is_required boolean DEFAULT false NOT NULL,
    last_full_rebuild_dt timestamp without time zone,
    last_full_rebuild_minutes double precision,
    rebuild_cursor character varying(255)
);
CREATE TABLE onecdc_metadata_objects (
    object_full_name character varying NOT NULL,
    object_full_name_en character varying,
    object_name character varying,
    object_type character varying,
    fields jsonb,
    fields_en jsonb,
    full_load_is_required boolean,
    last_full_load_dt timestamp without time zone,
    last_full_load_rows_modified integer,
    last_full_load_minutes double precision,
    full_load_owner character varying,
    full_load_heartbeat_at timestamp without time zone,
    merged_on timestamp without time zone
);
CREATE TABLE onecdc_replicator_log (
    id integer NOT NULL,
    exchange character varying,
    object character varying,
    type character varying,
    message_no integer,
    started_at timestamp without time zone,
    finished_at timestamp without time zone,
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
CREATE TABLE onecdc_writes_in_process (
    id character varying(64) NOT NULL,
    owner character varying(255) NOT NULL,
    object_name character varying(255) NOT NULL,
    started_at timestamp without time zone NOT NULL,
    heartbeat_at timestamp without time zone NOT NULL
);
ALTER TABLE ONLY onecdc_replicator_log ALTER COLUMN id SET DEFAULT nextval('onecdc_replicator_log_id_seq'::regclass);
ALTER TABLE ONLY onecdc_handlers
    ADD CONSTRAINT onecdc_handlers_pkey PRIMARY KEY (name);
ALTER TABLE ONLY onecdc_metadata_objects
    ADD CONSTRAINT onecdc_metadata_objects_pkey PRIMARY KEY (object_full_name);
ALTER TABLE ONLY onecdc_replicator_log
    ADD CONSTRAINT onecdc_replicator_log_pkey PRIMARY KEY (id);
ALTER TABLE ONLY onecdc_writes_in_process
    ADD CONSTRAINT onecdc_writes_in_process_pkey PRIMARY KEY (id);
