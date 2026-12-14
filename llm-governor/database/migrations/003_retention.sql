CREATE OR REPLACE FUNCTION drop_expired_event_partitions(
    p_event_retention_days INTEGER DEFAULT 90,
    p_audit_retention_days INTEGER DEFAULT 365,
    p_actor TEXT DEFAULT 'system'
)
RETURNS BIGINT
LANGUAGE plpgsql
AS $$
DECLARE
    rec RECORD;
    parts TEXT[];
    part TEXT;
    year_part INTEGER;
    month_part INTEGER;
    month_start DATE;
    month_end DATE;
    event_cutoff DATE;
    audit_cutoff DATE;
    dropped_rows BIGINT;
    total_rows BIGINT := 0;
    min_month DATE := NULL;
    max_month DATE := NULL;
    has_audit BOOLEAN;
BEGIN
    IF p_event_retention_days IS NULL OR p_event_retention_days < 0 THEN
        p_event_retention_days := 90;
    END IF;
    IF p_audit_retention_days IS NULL OR p_audit_retention_days < p_event_retention_days THEN
        p_audit_retention_days := GREATEST(365, p_event_retention_days);
    END IF;
    event_cutoff := current_date - p_event_retention_days;
    audit_cutoff := current_date - p_audit_retention_days;

    PERFORM create_execution_event_partition(date_trunc('month', now())::date);

    SELECT array_agg(child.relname ORDER BY child.relname)
      INTO parts
    FROM pg_inherits
    JOIN pg_class child ON child.oid = pg_inherits.inhrelid
    JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
    WHERE parent.relname = 'execution_events';

    IF parts IS NOT NULL THEN
        FOREACH part IN ARRAY parts LOOP
            IF part !~ '^execution_events_[0-9]{4}_[0-9]{2}$' THEN
                CONTINUE;
            END IF;
            year_part := substring(part FROM '^execution_events_([0-9]{4})_')::int;
            month_part := substring(part FROM '_([0-9]{2})$')::int;
            month_start := make_date(year_part, month_part, 1);
            month_end := (month_start + interval '1 month')::date;
            IF month_end > event_cutoff THEN
                CONTINUE;
            END IF;
            IF month_end > audit_cutoff THEN
                EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I WHERE event_class = ''audit'')', part) INTO has_audit;
                IF has_audit THEN
                    CONTINUE;
                END IF;
            END IF;
            EXECUTE format('SELECT count(*) FROM %I', part) INTO dropped_rows;
            EXECUTE format('DROP TABLE %I', part);
            total_rows := total_rows + dropped_rows;
            IF min_month IS NULL OR month_start < min_month THEN
                min_month := month_start;
            END IF;
            IF max_month IS NULL OR month_end > max_month THEN
                max_month := month_end;
            END IF;
        END LOOP;
    END IF;

    INSERT INTO execution_events (
        event_id,
        event_schema_version,
        request_id,
        tenant_id,
        key_id,
        ts,
        event_type,
        event_class,
        requested_model,
        selected_provider,
        selected_model,
        features,
        payload
    ) VALUES (
        md5(random()::text || clock_timestamp()::text || p_actor)::uuid,
        1,
        NULL,
        '',
        '',
        now(),
        'admin.retention',
        'audit',
        '',
        '',
        '',
        NULL,
        jsonb_build_object(
            'actor', COALESCE(p_actor, 'system'),
            'scope', 'execution_events',
            'range_start', min_month,
            'range_end', max_month,
            'range', CASE WHEN min_month IS NULL THEN NULL ELSE jsonb_build_object('start', min_month, 'end', max_month) END,
            'rows_dropped', total_rows,
            'event_retention_days', p_event_retention_days,
            'audit_retention_days', p_audit_retention_days
        )
    );
    RETURN total_rows;
END
$$;
