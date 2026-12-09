-- Catálogo inicial: 5 tratamentos, fatias conforme v9.
-- Fatias de volume vivem no gerador; aqui só a regra de classificação e a elegibilidade de lane.

INSERT INTO treatment_definition (code, version, handler, priority, allowed_lanes, match_rules, params) VALUES
('map_layout', 1, 'map_layout', 50, ARRAY['online','batch'],
 '{"all":[{"field":"record_type","in":["position","movement"]}]}',
 '{"mapping":{"pos_id":"position_id","acct":"account_id","qty":"quantity","val":"amount","dt":"reference_date"},"strict":true}'),

('validate_contract', 1, 'validate_contract', 40, ARRAY['online','batch'],
 '{"all":[{"field":"record_type","in":["payment","invoice"]}]}',
 '{"required":["source_id","amount","business_date"],"types":{"amount":"decimal"},"amount_min":0}'),

('enrich_lookup', 1, 'enrich_lookup', 30, ARRAY['online','batch'],
 '{"all":[{"field":"record_type","in":["customer","account"]}]}',
 '{"lookup_table":"ref_customer","ref_version":"2026-12-01","on_miss":"reject"}'),

('aggregate_window', 1, 'aggregate_window', 20, ARRAY['batch'],
 '{"all":[{"field":"record_type","in":["settlement_delta"]}]}',
 '{"window":"1 hour","timezone":"America/Sao_Paulo","late_policy":"accept_within_24h","key_fields":["account_id","asset_id"]}'),

('dedupe_upsert', 1, 'dedupe_upsert', 10, ARRAY['online','batch'],
 '{"all":[{"field":"record_type","in":["custody_position"]}]}',
 '{"entity_key":["source_system","source_id","business_date"],"version_field":"source_version","on_conflict":"update_if_newer"}')
ON CONFLICT (code, version) DO NOTHING;
