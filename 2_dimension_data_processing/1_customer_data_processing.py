# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run "/Users/karan.diwan170898@gmail.com/Consolidated_Pipeline/1_setup/utilities"

# COMMAND ----------

print(bronze_schema,silver_schema,gold_schema)

# COMMAND ----------

dbutils.widgets.text("catalog","fmcg","Catalog")
dbutils.widgets.text("data_source","customers","Data Source")

catalog=dbutils.widgets.get("catalog")
data_source=dbutils.widgets.get("data_source")


# COMMAND ----------

catalog=dbutils.widgets.get("catalog")
data_source=dbutils.widgets.get("data_source")

print(catalog,data_source)

# COMMAND ----------

catalog=dbutils.widgets.get("catalog")
data_source=dbutils.widgets.get("data_source")

base_path=f's3://sportsbar-dp-karan/{data_source}/*.csv'
print(base_path)

# COMMAND ----------

df=spark.read.format("csv").load(base_path)
display(df.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F
df=(
    spark.read.format("csv")
    .option("header",True)
    .option("inferSchema",True)
    .load(base_path)
    .withColumn("read_timestamp",F.current_timestamp())
    .select("*","_metadata.file_name","_metadata.file_size")
)
display(df.limit(10))

# COMMAND ----------

df.write.format("delta")\
    .option("delta.enableChangeDataFeed","true")\
    .mode("overwrite")\
    .saveAsTable(f"{catalog}.{bronze_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Processing

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df_duplicates=df.groupBy("customer_id").count().filter(F.col("count")>1)
display(df_duplicates)

# COMMAND ----------

print("Rows before duplicates dropped",df.count())
df_silver=df.dropDuplicates(["customer_id"])
print("Rows after duplicates dropped",df_silver.count())

# COMMAND ----------

df_silver=df_silver.withColumn(
    "customer_name",F.trim(F.col("customer_name"))
)

# COMMAND ----------

df_silver.select("city").distinct().show()

# COMMAND ----------

#typos-->correct names

city_mapping={
    'Bengaluruu':'Bengaluru',
    'Bangalore':'Bengaluru',

    'Hyderabadd':'Hyderabad',
    'Hyderbad':'Hyderabad',

    'NewDelhi':'New Delhi',
    'NewDheli':'New Delhi',
    'NewDelhee':'New Delhi'
}

allowed={'Bengaluru','Hyderabad','New Delhi'}

df_silver=(
    df_silver
    .replace(city_mapping,subset=['city'])
    .withColumn(
        "city",
        F.when(F.col("city").isNull(),None)
        .when(F.col("city").isin(allowed),F.col("city"))
        .otherwise(None)
    )
)
#sanity 
df_silver.select('city').distinct().show()



# COMMAND ----------

df_silver.select("customer_name").distinct().show()

# COMMAND ----------

#Title case fix

df_silver=df_silver.withColumn(
    "customer_name",
    F.when(F.col("customer_name").isNull(),None)
        .otherwise(F.initcap(F.col("customer_name")))

)
df_silver.select("customer_name").distinct().show()

# COMMAND ----------

df_silver.filter(F.col("city").isNull()).show(truncate=False)



# COMMAND ----------

null_customer_names=['Sprintx Nutrition','Zenathlete Foods','Endurance Foods','Primefuel Nutrition','Recovery Lane']

df_silver.filter(F.col("customer_name").isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

#Business Confirmation Note: City corrections confirmed by business team

customer_city_fix={
    #sprintx nutrition
    789403:"New Delhi",

    #Zenathlete Foods
    789420:"Bengaluru",

    #Primefuel Nutrition
    789521:"Hyderabad",

    #Recovery Lane
    789603:"Hyderabad",

    #Endurance Foods
    789101:"New Delhi"
}

df_fix=spark.createDataFrame(
    [(k,v) for k,v in customer_city_fix.items()],
    ["customer_id","fixed_city"]
)

display(df_fix)

# COMMAND ----------

df_silver=(
    df_silver
    .join(df_fix,"customer_id","left")
    .withColumn(
        "city",
        F.coalesce("city","fixed_city") #replace null with fixed city
        )
    .drop("fixed_city")
)

display(df_silver)

# COMMAND ----------

df_silver=df_silver.withColumn("customer_id",F.col("customer_id").cast("string"))
print(df_silver.printSchema())

# COMMAND ----------

df_silver=(
    df_silver
    #Build Final Customer column: "CustomerName-City or "CustomerName-Unkown"
    .withColumn("customer",
                F.concat_ws("-","customer_name",F.coalesce(F.col("city"),F.lit("Unknown")))
                )
    #static attributes aligned with parent data model

    .withColumn("market",F.lit("India"))
    .withColumn("platforms",F.lit("Sports Bar"))
    .withColumn("channel",F.lit("Acquisition"))
)
display(df_silver)

# COMMAND ----------

df_silver.write\
    .format("delta")\
    .option("delta.enableChangeDataFeed","true")\
    .option("mergeSchema","true")\
    .mode("overwrite")\
    .saveAsTable(f"{catalog}.{silver_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold Processing

# COMMAND ----------

df_silver=spark.sql(f"SELECT * FROM {catalog}.{silver_schema}.{data_source}")

df_gold=df_silver.select("customer_id","customer_name","city","customer","market","platforms","channel")

# COMMAND ----------

display(df_gold)

# COMMAND ----------

df_gold.write\
    .format("delta")\
    .option("delta.enableChangeDataFeed","true")\
    .option("mergeSchema","true")\
    .mode("overwrite")\
    .saveAsTable(f"{catalog}.{gold_schema}.sb_dim_{data_source}")

# COMMAND ----------

from delta.tables import DeltaTable
delta_table=DeltaTable.forName(spark,"fmcg.gold.dim_customers")

df_child_customers=spark.table("fmcg.gold.sb_dim_customers").select(
    F.col("customer_id").alias('customer_code'),
    "customer",
    "market",
    "platforms",
    "channel"
)

# COMMAND ----------

df_merge_source = df_child_customers.withColumnRenamed("platforms", "platform")

delta_table.alias("target").merge(
    source=df_merge_source.alias("source"),
    condition="target.customer_code=source.customer_code"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fmcg.gold.dim_customers;