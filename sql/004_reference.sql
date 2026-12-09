-- Dataset de referência do enrich_lookup, fixado por versão (v9 §4).
CREATE TABLE IF NOT EXISTS ref_customer (
    customer_id text PRIMARY KEY,
    segment     text NOT NULL,
    ref_version text NOT NULL
);

INSERT INTO ref_customer (customer_id, segment, ref_version)
SELECT 'cust-' || lpad(i::text, 5, '0'),
       (ARRAY['retail','corporate','private','institutional'])[1 + (i % 4)],
       '2026-12-01'
FROM generate_series(0, 999) AS i
ON CONFLICT (customer_id) DO NOTHING;
