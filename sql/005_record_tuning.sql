-- Ajuste do caminho de upsert em record (medido em docs/evidencias/f5/upsert_bench.json)
--
-- 1) PK (record_uid, business_date) e redundante: o indice unico da entidade
--    (source_system, source_id, business_date) ja identifica a linha e nenhuma FK aponta
--    para record. Eram dois indices escritos em cada insert/update.
-- 2) fillfactor 80 deixa espaco na pagina para HOT update. Medido: HOT 3,4% com 100,
--    41% com 80; WAL de update cai 15-40% na tabela.
-- Vale para paginas NOVAS: rodar antes da carga (o cenario trunca as tabelas).

ALTER TABLE record DROP CONSTRAINT IF EXISTS record_pkey;
-- fillfactor so vale nas folhas (particionada nao aceita storage parameter)

DO $$
DECLARE p record;
BEGIN
  FOR p IN
    SELECT c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = 'record'::regclass
  LOOP
    EXECUTE format('ALTER TABLE %I DROP CONSTRAINT IF EXISTS %I', p.relname, p.relname || '_pkey');
    EXECUTE format('ALTER TABLE %I SET (fillfactor = 80)', p.relname);
  END LOOP;
END $$;
