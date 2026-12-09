# setting up path to spark
from pathlib import Path

import findspark

# Let findspark discover Spark from SPARK_HOME or the local installation.
findspark.init()

# __pycache__ may cause reloading to the flask server so disabling the cache file
import sys
sys.dont_write_bytecode = True

# importing pyspark libraries
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, LongType
from pyspark.ml.recommendation import ALS

# importing other requred libraries
from movie_catalog import load_movie_names

# start the spark session
spark = SparkSession.builder.appName("ALSReccom").getOrCreate()

# schema definition
moviesSchema = StructType([ \
                     StructField("userID", IntegerType(), True), \
                     StructField("movieID", IntegerType(), True), \
                     StructField("rating", IntegerType(), True), \
                     StructField("timestamp", LongType(), True)])
# get movie names
BASE_DIR = Path(__file__).resolve().parent
names = load_movie_names(BASE_DIR / "data" / "ml-100k" / "u.item")

# get ratings based on schema
ratings = spark.read.option("sep", "\t").schema(moviesSchema) \
    .csv(str(BASE_DIR / "data" / "ml-100k" / "u.data"))


print("Training recommendation model...")

# create an ALS model
als = ALS().setMaxIter(5).setRegParam(0.01).setUserCol("userID").setItemCol("movieID") \
    .setRatingCol("rating")

# train the model
model = als.fit(ratings)

# Get the current working directory
# create a model folder beside this script
model_path = str(BASE_DIR / "als_model")

# store the model
model.write().overwrite().save(model_path)

print("Model is saved")