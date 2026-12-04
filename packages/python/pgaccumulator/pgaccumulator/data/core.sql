-- pgaccumulator core: schema accum, tables, register functions.
-- Idempotent: CREATE IF NOT EXISTS for schema/tables; functions are
-- dropped and re-created (DROP ... IF EXISTS, then CREATE).
-- Each statement ends with ';' (bodies may contain ';' inside $$...$$);
-- pgaccumulator.install() splits quote-aware and executes one by one.

CREATE SCHEMA IF NOT EXISTS accum;

CREATE TABLE IF NOT EXISTS accum.register (
    id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL, dimensions JSONB DEFAULT '{}',
    resources JSONB DEFAULT '{}', created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS accum.movements (
    id BIGSERIAL PRIMARY KEY, register TEXT NOT NULL,
    recorder TEXT NOT NULL, period DATE,
    dimensions JSONB DEFAULT '{}', resources JSONB DEFAULT '{}',
    created_at TIMESTAMPTZ DEFAULT now()
);

-- ── register functions (drop first for idempotency) ────────────────
DROP FUNCTION IF EXISTS accum.register_create(TEXT,TEXT,JSONB,JSONB);
CREATE FUNCTION accum.register_create(_name TEXT, _kind TEXT, _dimensions JSONB DEFAULT '{}', _resources JSONB DEFAULT '{}') RETURNS INT AS $$ BEGIN INSERT INTO accum.register (name,kind,dimensions,resources) VALUES (_name,_kind,_dimensions,_resources) ON CONFLICT (name) DO NOTHING; RETURN 1; END; $$ LANGUAGE plpgsql;

DROP FUNCTION IF EXISTS accum.register_post(TEXT,JSONB);
CREATE FUNCTION accum.register_post(_reg TEXT, _data JSONB) RETURNS INT AS $$ DECLARE
    mv JSONB;
    res_keys TEXT[] := ARRAY[]::TEXT[];
    dims JSONB;
BEGIN
    -- Resource keys are declared per register; everything else in a movement
    -- (minus recorder/period) is treated as a dimension.
    SELECT coalesce(array_agg(k), ARRAY[]::TEXT[]) INTO res_keys
      FROM accum.register r, LATERAL jsonb_object_keys(r.resources) AS k
     WHERE r.name = _reg;
    FOR mv IN SELECT * FROM jsonb_array_elements(_data) LOOP
        dims := mv - 'recorder' - 'period' - res_keys;
        INSERT INTO accum.movements (register,recorder,period,dimensions,resources)
        VALUES (_reg, mv->>'recorder', (mv->>'period')::DATE, dims, mv);
    END LOOP;
    RETURN 1;
END; $$ LANGUAGE plpgsql;

DROP FUNCTION IF EXISTS accum.register_unpost(TEXT,TEXT);
CREATE FUNCTION accum.register_unpost(_register TEXT, _recorder TEXT) RETURNS VOID AS $$ BEGIN DELETE FROM accum.movements WHERE register=_register AND recorder=_recorder; END; $$ LANGUAGE plpgsql;

DROP FUNCTION IF EXISTS accum.register_repost(TEXT,TEXT,JSONB);
CREATE FUNCTION accum.register_repost(_reg TEXT, _recorder TEXT, _data JSONB) RETURNS INT AS $$ BEGIN PERFORM accum.register_unpost(_reg, _recorder); RETURN accum.register_post(_reg, _data); END; $$ LANGUAGE plpgsql;
