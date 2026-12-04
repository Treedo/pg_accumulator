-- test/sql/25_public_api_ledger.sql
-- Public API: double-entry ledger register via register_create/register_post

BEGIN;
SELECT plan(3);

SELECT accum.register_create(
    'pub_ledger',
    '{"currency_id": "int"}'::jsonb,
    '{"amount": "numeric(18,2)"}'::jsonb,
    'ledger'
);

SELECT accum.register_post(
    'pub_ledger',
    '[{
        "recorder": "led:1",
        "period": "2026-08-01",
        "account_dr": "1010",
        "account_cr": "6310",
        "currency_id": 1,
        "amount": 100.00
     }]'::jsonb
);

SELECT is(
    (SELECT count(*)::int FROM accum.pub_ledger_movements),
    1,
    'ledger movement is stored'
);

-- Read API: debit account shows a debit turnover, credit account a credit turnover
SELECT is(
    (SELECT turnover_dr FROM accum.pub_ledger_get_balance('1010') LIMIT 1),
    100.00::numeric,
    'debit account turnover'
);

SELECT is(
    (SELECT amount_cr FROM accum.pub_ledger_get_balance('6310') LIMIT 1),
    100.00::numeric,
    'credit account turnover'
);

SELECT * FROM finish();
ROLLBACK;
