from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round

# Create Spark session
spark = SparkSession.builder \
    .appName("Snack Nutrition ETL") \
    .getOrCreate()

# Step 1: Convert Excel files to CSVs
mcd_excel = pd.read_excel("data/menu.xlsx")
drinks_exc = pd.read_excel("data/starbucks-menu-nutrition-drinks.xlsx")
drinks2_exc=pd.read_excel("data/starbucks_drinkMenu_expanded.xlsx")
food_excel = pd.read_excel("data/starbucks-menu-nutrition-food.xlsx")
drinks_combined = pd.concat([drinks_exc, drinks2_exc], ignore_index=True)
# Save to CSV for PySpark compatibility
mcd_excel.to_csv("mcd_menu.csv", index=False)
drinks_combined.to_csv("starbucks_drinks.csv", index=False)
food_excel.to_csv("starbucks_food.csv", index=False)

# Load CSVs into Spark DataFrames
mcd_df = spark.read.option("header", True).option("inferSchema", True).csv("mcd_menu.csv")
drinks_df = spark.read.option("header", True).option("inferSchema", True).csv("starbucks_drinks.csv")
food_df = spark.read.option("header", True).option("inferSchema", True).csv("starbucks_food.csv")

drinks_df = drinks_df.withColumnRenamed("Fat (g)", "fat_g")\
                     .withColumnRenamed("Carb. (g)", "carb_g")\
                     .withColumnRenamed("Fiber (g)", "fiber_g")\
                     .withColumnRenamed("Protein (g)", "protein_g")\
                     .withColumnRenamed("Calories", "calories")\
                     .withColumnRenamed("Unnamed: 0", "Item")
food_df = food_df.withColumnRenamed("Fat (g)", "fat_g")\
                     .withColumnRenamed("Carb. (g)", "carb_g")\
                     .withColumnRenamed("Fiber (g)", "fiber_g")\
                     .withColumnRenamed("Protein (g)", "protein_g")\
                     .withColumnRenamed("Calories", "calories")\
                     .withColumnRenamed("Unnamed: 0", "Item")

# Select relevant columns and add brand name
mcd_df_new = mcd_df.select(col("Item"),
    col("Calories"),
    col("Total Fat").alias("Fat"),
    col("Dietary Fiber").alias("Fiber"),                  
    col("Carbohydrates"),
    col("Protein"),
).dropna(subset=["Calories", "Fat", "Fiber","Carbohydrates","Protein"]).withColumn("Brand", lit("McDonald's"))


# Clean select from drinks
starbucks_drinks = drinks_df.select(
    col("item"),
    col("Calories"),
    col("fat_g").alias("Fat"), 
    col("carb_g").alias("Carbohydrates"), 
    col("Fiber_g").alias("Fiber"),
    col("Protein_g").alias("Protein")
).dropna()

# Clean select from food
starbucks_food = food_df.select(
    col("item"),
    col("Calories"), 
    col("fat_g").alias("Fat"), 
    col("carb_g").alias("Carbohydrates"),
    col("Fiber_g").alias("Fiber"), 
    col("Protein_g").alias("Protein")
).dropna()

# Combine and tag brand
starbucks_combined = starbucks_drinks.unionByName(starbucks_food).withColumn("Brand", lit("Starbucks"))



# Combine McDonald's and Starbucks data
from pyspark.sql.functions import avg, col

# Combine McDonald's and Starbucks data
combined_df = mcd_df_new.unionByName(starbucks_combined)

# Group by Brand and calculate average nutritional values
avg_nutrition = combined_df.groupBy("Brand").agg(
    avg("Calories").alias("Avg_Calories"),
    avg("Fat").alias("Avg_Fat"),
    avg("Carbohydrates").alias("Avg_Carbohydrates"),
    avg("Fiber").alias("Avg_Fiber"),
    avg("Protein").alias("Avg_Protein")
)

# Show the result
avg_nutrition.show()


# Save result
avg_nutrition.coalesce(1).write.mode("overwrite").option("header", True).csv("output/avg_nutrition")