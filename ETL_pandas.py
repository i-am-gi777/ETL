import pandas as pd
print(pd.__version__)
orders_pdf = pd.read_csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/orders.csv")
print(orders_pdf.head())
products_pdf = pd.read_csv("/Users/prasannahi/PycharmProjects/Pyspark/ETL_pipline/products.csv")
print(products_pdf.head())

# # convert pandas dataframe to pyspark dataframe
# from pyspark.sql import SparkSession
#
# spark = SparkSession.builder.getOrCreate()
# orders_df = spark.createDataFrame(orders_pdf)
# orders_df.show()
