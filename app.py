from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, round as _round
spark = SparkSession.builder.appName("Homework_PySpark").getOrCreate()
# 1
users = spark.read.option("header", True).option("inferSchema", True).csv("data/users.csv")
purchases = spark.read.option("header", True).option("inferSchema", True).csv("data/purchases.csv")
products = spark.read.option("header", True).option("inferSchema", True).csv("data/products.csv")
# 2 remove missing values rows
users = users.dropna()
purchases = purchases.dropna()
products = products.dropna()

df = purchases.join(users, on="user_id", how="inner").join(products, on="product_id", how="inner")
df = df.withColumn("total", col("quantity") * col("price"))
# 3
total_by_category = df.groupBy("category").agg(_sum("total").alias("total_sum"))
print("#3. Total spending by category:")
total_by_category.show()
# 4
df_young = df.filter((col("age") >= 18) & (col("age") <= 25))
total_by_category_young = df_young.groupBy("category").agg(_sum("total").alias("age18_25_sum"))
print("#4. Spending by category (age 18–25):")
total_by_category_young.show()
# 5
share_df = total_by_category_young.join(total_by_category, on="category", how="inner") \
    .withColumn("percentage", _round((col("age18_25_sum") / col("total_sum")) * 100, 2))
print("#5. Share of spending by 18–25 age:")
share_df.show()
# 6
top3 = share_df.orderBy(col("percentage").desc()).limit(3)
print("#6. Top 3 categories by young users' spending share:")
top3.show()
spark.stop()
