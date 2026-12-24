import sys
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    # Arguments passed by Databricks Job / Airflow
    config_path = sys.argv[1]
    business_day = sys.argv[2]  # Format: YYYY-MM-DD

    with open(config_path, "r") as f:
        cfg = yaml.safe_load(f)

    spark = SparkSession.builder.appName(f"CDC_{cfg['table_name']}").getOrCreate()

    key = cfg["business_key"]
    hash_cols = cfg["hash_columns"]
    select_cols = cfg["select_columns"]
    new_cols_d1 = cfg.get("new_columns_d1", [])

    # 1. Read Current Source View & compute ON_THE_FLY_HASH
    curr_raw = spark.table(cfg["source_view"])
    curr_df = curr_raw.select(*select_cols, *new_cols_d1).withColumn(
        "on_the_fly_hash", F.md5(F.concat_ws("||", *[F.col(c).cast("string") for c in hash_cols]))
    )

    target_tbl = cfg["target_table"]
    is_d0 = not spark.catalog.tableExists(target_tbl)

    if is_d0:
        # D0 Load: Table does not exist yet -> all active records are Inserts ('I')
        cdc_df = curr_df.withColumn("cdc_flg", F.lit("I")).withColumn("hub_state_ind", F.lit(1))
    else:
        # D1+ Load: Get latest previous slice excluding prior Deletes
        prev_all = spark.table(target_tbl)
        latest_day = prev_all.agg(F.max("edi_business_day")).collect()[0][0]
        
        if latest_day is None or latest_day == business_day:
            cdc_df = curr_df.withColumn("cdc_flg", F.lit("I")).withColumn("hub_state_ind", F.lit(1))
        else:
            prev_filtered = prev_all.filter((F.col("edi_business_day") == latest_day) & (F.col("cdc_flg") != "D"))
            
            # Add NULL placeholders for D1 new columns on previous side
            for nc in new_cols_d1:
                prev_filtered = prev_filtered.withColumn(nc, F.lit(None).cast("string"))

            prev_df = prev_filtered.select(*select_cols, *new_cols_d1).withColumn(
                "on_the_fly_hash", F.md5(F.concat_ws("||", *[F.col(c).cast("string") for c in hash_cols]))
            )

            # 4-Branch CDC Logic (I / D / U / N)
            inserts = curr_df.alias("m").join(prev_df.alias("b"), key, "left_anti") \
                .withColumn("cdc_flg", F.lit("I")).withColumn("hub_state_ind", F.lit(1))

            deletes = prev_df.alias("b").join(curr_df.alias("m"), key, "left_anti") \
                .withColumn("cdc_flg", F.lit("D")).withColumn("hub_state_ind", F.lit(-1))

            joined = curr_df.alias("m").join(prev_df.alias("b"), key, "inner")

            updates = joined.filter(F.col("m.on_the_fly_hash") != F.col("b.on_the_fly_hash")) \
                .select("m.*").withColumn("cdc_flg", F.lit("U")).withColumn("hub_state_ind", F.lit(1))

            no_changes = joined.filter(F.col("m.on_the_fly_hash") == F.col("b.on_the_fly_hash")) \
                .select("m.*").withColumn("cdc_flg", F.lit("N")).withColumn("hub_state_ind", F.lit(1))

            cdc_df = inserts.unionByName(deletes).unionByName(updates).unionByName(no_changes)

    # Stamp business day & drop helper columns
    final_df = cdc_df.withColumn("edi_business_day", F.lit(business_day)).drop(*cfg["drop_columns"])

    # Write partitioned output
    final_df.write.format("delta").mode("overwrite") \
    .option("replaceWhere", f"edi_business_day = '{business_day}'") \
    .partitionBy("edi_business_day").saveAsTable(target_tbl)

    # Append Audit Log
    audit_df = spark.createDataFrame([(cfg["table_name"], business_day, final_df.count())], ["table_name", "edi_business_day", "row_count"]) \
        .withColumn("run_timestamp", F.current_timestamp())
    audit_df.write.mode("append").saveAsTable(cfg["audit_table"])

if __name__ == "__main__":
    main()