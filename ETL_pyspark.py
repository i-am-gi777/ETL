# create sparksession
from pyspark.sql import SparkSession

spark =SparkSession.builder.getOrCreate()
# read csv files
orders_df =spark.read.option("header", True)\
    .csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/orders.csv")
products_df = spark.read.option("header", True)\
    .csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/products.csv")
# show data
orders_df.show()
products_df.show()
# show datatype
orders_df.printSchema()
products_df.printSchema()
# Data cleaning
# create tempview
orders_df.createOrReplaceTempView("orders")
# replace null value with 1 & change datatype
clean_orders_df =spark.sql ("""select order_id,
product_id,
cast(coalesce(quantity,1) as int) as quantity_int,
 order_date,
 region from orders""")
# show data
clean_orders_df.show()
# show datatype
clean_orders_df.printSchema()
# create tempview
products_df.createOrReplaceTempView("products")
# replace null value with unknown & change datatype of price
clean_products_df = spark.sql("""select 
product_id,
coalesce(category,"unknown") as category_data,
cast(price as int) as price_int from products""")
# show data
clean_products_df.show()
# show datatype
clean_products_df.printSchema()
# joining the cleaned data
# create tempview for cleaned data
clean_orders_df.createOrReplaceTempView("orders_data")
clean_products_df.createOrReplaceTempView("products_data")
# using sql to joining the cleaned data
innerjoin_df = spark.sql("""select
o.order_id,
o.product_id,
o.quantity_int,
o.order_date,
o.region,
p.category_data,
p.price_int
from orders_data o
inner join  products_data p
on o.product_id = p.product_id""")
# show data
innerjoin_df.show()

# derived Column – Revenue
# create tempview  of joined data
innerjoin_df.createOrReplaceTempView("income")
revenue_df =spark.sql("""select * ,(quantity_int * price_int)as revenue from income""")
# show data
revenue_df.show()
# Aggregation – Total Revenue per Category
# create tempview  of derived Column – Revenue
revenue_df.createOrReplaceTempView("total_income")
total_revenue_df = spark.sql("""select category_data,sum(revenue)as total_revenue from total_income group by category_data""")
# show data
total_revenue_df.show()


# from pyspark.sql import SparkSession
#
# spark = SparkSession.builder.getOrCreate()
#
# # Read CSVs
# orders_df = spark.read.option("header", True).csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/orders.csv")
# products_df = spark.read.option("header", True).csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/products.csv")
#
# # Create temp views
# orders_df.createOrReplaceTempView("orders")
# products_df.createOrReplaceTempView("products")
#
# # Single SQL query combining cleaning, join, derived column, and aggregation
# total_revenue_df = spark.sql("""
#     SELECT
#         p.category_data,
#         SUM(o.quantity_int * p.price_int) AS total_revenue
#     FROM
#         (
#             SELECT
#                 order_id,
#                 product_id,
#                 CAST(COALESCE(quantity, 1) AS INT) AS quantity_int,
#                 order_date,
#                 region
#             FROM orders
#         ) o
#     INNER JOIN
#         (
#             SELECT
#                 product_id,
#                 COALESCE(category, 'unknown') AS category_data,
#                 CAST(price AS INT) AS price_int
#             FROM products
#         ) p
#     ON o.product_id = p.product_id
#     GROUP BY p.category_data
# """)
#
# total_revenue_df.show()






