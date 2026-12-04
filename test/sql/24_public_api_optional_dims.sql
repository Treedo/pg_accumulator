-- test/sql/24_public_api_optional_dims.sql
-- Public API: register_create -> register_post with an omitted optional dimension

BEGIN;
SELECT plan(4);

SELECT accum.register_create(
    'opt_dims',
    '{"warehouse_id": "int", "zone": "text"}'::jsonb,
    '{"quantity": "numeric(18,4)"}'::jsonb,
    'balance'
);

-- Movement without the optional "zone" dimension must be accepted
SELECT accum.register_post(
    'opt_dims',
    '[{"recorder": "opt:1", "period": "2026-08-01", "warehouse_id": 1, "quantity": 5}]'::jsonb
);

SELECT is(
    (SELECT count(*)::int FROM accum.opt_dims_movements),
    1,
    'movement with an omitted optional dimension is stored'
);

SELECT is(
    (SELECT zone FROM accum.opt_dims_movements WHERE recorder = 'opt:1'),
    NULL::text,
    'omitted dimension is stored as NULL'
);

SELECT is(
    (SELECT warehouse_id FROM accum.opt_dims_movements WHERE recorder = 'opt:1'),
    1,
    'provided dimension keeps its value'
);

SELECT is(
    (SELECT (accum.opt_dims_balance('{"warehouse_id": 1}'::jsonb, NULL::timestamptz))::text),
    '{"quantity": 5.0000}',
    'balance reads the posted movement'
);

SELECT * FROM finish();
ROLLBACK;
