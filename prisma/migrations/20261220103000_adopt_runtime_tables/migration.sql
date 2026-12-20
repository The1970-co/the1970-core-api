-- Adopt the three existing runtime-created tables into Prisma migration history.
-- The same migration can be replayed on an empty database with prior migrations applied.
-- Do not replace existing rows, including legacy NULL "allowed" values.
BEGIN;

CREATE TABLE IF NOT EXISTS "AdminAppearance" (
  "id" INTEGER PRIMARY KEY,
  "config" JSONB NOT NULL,
  "version" INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS "OrderDraftFinancial" (
  "orderId" TEXT PRIMARY KEY,
  "payload" JSONB NOT NULL,
  "createdAt" TIMESTAMP(6) NOT NULL DEFAULT NOW(),
  CONSTRAINT "OrderDraftFinancial_orderId_fkey"
    FOREIGN KEY ("orderId") REFERENCES "Order"("id")
    ON DELETE CASCADE ON UPDATE NO ACTION
);

CREATE TABLE IF NOT EXISTS "PosPayosBranchDefault" (
  "branchId" TEXT PRIMARY KEY,
  "accountId" TEXT NOT NULL,
  "bin" TEXT NOT NULL,
  "accountNumber" TEXT NOT NULL,
  "revision" INTEGER NOT NULL DEFAULT 1,
  "allowed" TEXT[]
);

-- Supports an earlier deployment which created the table but not its allowed column.
ALTER TABLE "PosPayosBranchDefault" ADD COLUMN IF NOT EXISTS "allowed" TEXT[];

-- Validate existing table shapes before recording the migration as successful.
-- If an unexpected manual change exists, abort the transaction instead of coercing data.
DO $adopt$
DECLARE
  expected RECORD;
  actual RECORD;
  expected_table RECORD;
  relation_oid OID;
  order_oid OID;
  column_count INTEGER;
BEGIN
  FOR expected IN
    SELECT * FROM (VALUES
      ('AdminAppearance', 'id',            'int4',      'NO',  NULL::INTEGER, 'none'),
      ('AdminAppearance', 'config',        'jsonb',     'NO',  NULL::INTEGER, 'none'),
      ('AdminAppearance', 'version',       'int4',      'NO',  NULL::INTEGER, 'none'),
      ('OrderDraftFinancial', 'orderId',   'text',      'NO',  NULL::INTEGER, 'none'),
      ('OrderDraftFinancial', 'payload',   'jsonb',     'NO',  NULL::INTEGER, 'none'),
      ('OrderDraftFinancial', 'createdAt', 'timestamp', 'NO',  6,             'now'),
      ('PosPayosBranchDefault','branchId', 'text',      'NO',  NULL::INTEGER, 'none'),
      ('PosPayosBranchDefault','accountId','text',      'NO',  NULL::INTEGER, 'none'),
      ('PosPayosBranchDefault','bin',      'text',      'NO',  NULL::INTEGER, 'none'),
      ('PosPayosBranchDefault','accountNumber','text',  'NO',  NULL::INTEGER, 'none'),
      ('PosPayosBranchDefault','revision', 'int4',      'NO',  NULL::INTEGER, 'one'),
      ('PosPayosBranchDefault','allowed',  '_text',     'YES', NULL::INTEGER, 'none')
    ) AS e(table_name, column_name, udt_name, nullable, ts_precision, default_kind)
  LOOP
    SELECT c.udt_name, c.is_nullable, c.datetime_precision, c.column_default
    INTO actual
    FROM information_schema.columns c
    WHERE c.table_schema = current_schema()
      AND c.table_name = expected.table_name
      AND c.column_name = expected.column_name;

    IF NOT FOUND THEN
      RAISE EXCEPTION 'Missing column %.% in runtime table migration', expected.table_name, expected.column_name;
    END IF;
    IF actual.udt_name IS DISTINCT FROM expected.udt_name
       OR actual.is_nullable IS DISTINCT FROM expected.nullable
       OR (expected.ts_precision IS NOT NULL
           AND actual.datetime_precision IS DISTINCT FROM expected.ts_precision)
       OR (expected.default_kind = 'none' AND actual.column_default IS NOT NULL)
       OR (expected.default_kind = 'one' AND COALESCE(actual.column_default, '') NOT IN ('1', '1::integer'))
       OR (expected.default_kind = 'now' AND LOWER(COALESCE(actual.column_default, '')) NOT IN ('now()', 'current_timestamp'))
    THEN
      RAISE EXCEPTION 'Unexpected column definition for %.% (type=%, nullable=%, precision=%, default=%)',
        expected.table_name, expected.column_name, actual.udt_name, actual.is_nullable,
        actual.datetime_precision, actual.column_default;
    END IF;
  END LOOP;

  FOR expected_table IN
    SELECT * FROM (VALUES
      ('AdminAppearance', 'id', 3),
      ('OrderDraftFinancial', 'orderId', 3),
      ('PosPayosBranchDefault', 'branchId', 6)
    ) AS t(table_name, pk_column, expected_columns)
  LOOP
    SELECT COUNT(*) INTO column_count
    FROM information_schema.columns c
    WHERE c.table_schema = current_schema() AND c.table_name = expected_table.table_name;
    IF column_count <> expected_table.expected_columns THEN
      RAISE EXCEPTION 'Unexpected number of columns in %: %, expected %',
        expected_table.table_name, column_count, expected_table.expected_columns;
    END IF;

    relation_oid := to_regclass(format('%I.%I', current_schema(), expected_table.table_name));
    IF NOT EXISTS (
      SELECT 1
      FROM pg_constraint c
      WHERE c.conrelid = relation_oid
        AND c.contype = 'p'
        AND c.conname = expected_table.table_name || '_pkey'
        AND c.conkey = ARRAY[
          (SELECT a.attnum FROM pg_attribute a
           WHERE a.attrelid = relation_oid AND a.attname = expected_table.pk_column AND NOT a.attisdropped)
        ]
    ) THEN
      RAISE EXCEPTION 'Unexpected primary key in %', expected_table.table_name;
    END IF;
  END LOOP;

  relation_oid := to_regclass(format('%I.%I', current_schema(), 'OrderDraftFinancial'));
  order_oid := to_regclass(format('%I.%I', current_schema(), 'Order'));
  IF NOT EXISTS (
    SELECT 1
    FROM pg_constraint c
    WHERE c.conrelid = relation_oid
      AND c.contype = 'f'
      AND c.confrelid = order_oid
      AND c.conname = 'OrderDraftFinancial_orderId_fkey'
      AND c.confdeltype = 'c'
      AND c.confupdtype = 'a'
      AND c.convalidated
      AND NOT c.condeferrable
      AND c.conkey = ARRAY[
        (SELECT a.attnum FROM pg_attribute a
         WHERE a.attrelid = relation_oid AND a.attname = 'orderId' AND NOT a.attisdropped)
      ]
      AND c.confkey = ARRAY[
        (SELECT a.attnum FROM pg_attribute a
         WHERE a.attrelid = order_oid AND a.attname = 'id' AND NOT a.attisdropped)
      ]
  ) THEN
    RAISE EXCEPTION 'Unexpected OrderDraftFinancial orderId foreign key';
  END IF;
END;
$adopt$;

-- Initialize a missing singleton only; do not overwrite the configured palette.
INSERT INTO "AdminAppearance" ("id", "config", "version")
VALUES (1, '{}'::jsonb, 0)
ON CONFLICT ("id") DO NOTHING;

COMMIT;
