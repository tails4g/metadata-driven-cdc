CREATE SCHEMA IF NOT EXISTS bronze_mdm;
CREATE SCHEMA IF NOT EXISTS silver_extract;

CREATE OR REPLACE TABLE bronze_mdm.phone_type_lk (
  phone_tp_cd STRING,
  class_val_desc STRING
);

INSERT INTO bronze_mdm.phone_type_lk VALUES 
  ('MOB', 'Mobile Phone'), ('HOM', 'Home Landline'), ('WRK', 'Work Phone');

CREATE OR REPLACE TABLE bronze_mdm.c_at_idv_phone (
  rowid_object INT,
  hub_state_ind INT,
  phone_num STRING,
  phone_tp STRING,
  valid_phone STRING,
  last_update_date TIMESTAMP
);

INSERT INTO bronze_mdm.c_at_idv_phone VALUES
  (101, 1, '9876543210', 'MOB', 'Y', current_timestamp()),
  (102, 1, '0801234567', 'HOM', 'Y', current_timestamp()),
  (103, -1, '9999999999', 'MOB', 'N', current_timestamp());

CREATE OR REPLACE VIEW bronze_mdm.c_at_idv_phone_hash_lk_bdm_v AS
SELECT 
  p.rowid_object,
  p.hub_state_ind,
  p.phone_num,
  COALESCE(lk.class_val_desc, p.phone_tp) AS phone_tp_desc,
  p.valid_phone,
  p.last_update_date,
  MOD(p.rowid_object, 10) AS rowid_object_gen,
  MD5(CONCAT_WS('|', CAST(p.rowid_object AS STRING), p.phone_num, COALESCE(lk.class_val_desc, p.phone_tp), p.valid_phone)) AS hash
FROM bronze_mdm.c_at_idv_phone p
LEFT JOIN bronze_mdm.phone_type_lk lk ON p.phone_tp = lk.phone_tp_cd
WHERE p.hub_state_ind = 1;