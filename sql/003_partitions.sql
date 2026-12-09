-- Reexecutável: garante partições de record para uma data de negócio.
-- Uso: psql -v d=2026-12-08 -f sql/003_partitions.sql
DO $$
DECLARE d date := COALESCE(current_setting('poc.business_date', true)::date, current_date); i int;
BEGIN
  FOR i IN 0..6 LOOP
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS record_%s PARTITION OF record FOR VALUES FROM (%L) TO (%L)',
      to_char(d + i, 'YYYYMMDD'), d + i, d + i + 1);
  END LOOP;
END $$;
