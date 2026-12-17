-- 0002_add_gold_uuid.sql
-- Option B: Add deterministic UUID column (medicine_uuid) to Gold API tables
-- while preserving external Tata 1mg medicine_id and R2 image_s3_key compatibility.

ALTER TABLE gold.api_medicines
    ADD COLUMN IF NOT EXISTS medicine_uuid UUID;

UPDATE gold.api_medicines
SET medicine_uuid = regexp_replace(
    md5('tata-1mg:' || medicine_id),
    '(.{8})(.{4})(.{4})(.{4})(.{12})',
    '\1-\2-\3-\4-\5'
)::uuid
WHERE medicine_uuid IS NULL;

ALTER TABLE gold.api_medicines
    ALTER COLUMN medicine_uuid SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_gold_api_med_uuid
    ON gold.api_medicines (medicine_uuid);

ALTER TABLE gold.medicine_substitutes
    ADD COLUMN IF NOT EXISTS medicine_uuid UUID;

UPDATE gold.medicine_substitutes
SET medicine_uuid = regexp_replace(
    md5('tata-1mg:' || medicine_id),
    '(.{8})(.{4})(.{4})(.{4})(.{12})',
    '\1-\2-\3-\4-\5'
)::uuid
WHERE medicine_uuid IS NULL;

ALTER TABLE gold.medicine_substitutes
    ALTER COLUMN medicine_uuid SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_gold_sub_med_uuid
    ON gold.medicine_substitutes (medicine_uuid);
