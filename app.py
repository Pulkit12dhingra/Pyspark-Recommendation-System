# setting up the path to spark
from pathlib import Path

import findspark

# Let findspark discover Spark from SPARK_HOME or the local installation.
findspark.init()

# __pycache__ may cause reloading to the flask server so disabling the cache file
import sys
sys.dont_write_bytecode = True

# get the pyspark libraries
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, LongType

# other required library
from movie_catalog import get_movie_id, load_movie_names

# importing flask
from flask import Flask, render_template, request

# start sparks session
spark = SparkSession.builder.appName("ALSReccom").getOrCreate()

# initiate the flask app
app = Flask(__name__)

# load the model
BASE_DIR = Path(__file__).resolve().parent
model_path = str(BASE_DIR / "als_model")
print(model_path)
model = ALSModel.load(model_path)

# defining the schema
moviesSchema = StructType([ \
                     StructField("userID", IntegerType(), True), \
                     StructField("movieID", IntegerType(), True), \
                     StructField("rating", IntegerType(), True), \
                     StructField("timestamp", LongType(), True)])

# getting the movie names
names = load_movie_names(BASE_DIR / "data" / "ml-100k" / "u.item")

# getting the ratings
ratings = spark.read.option("sep", "\t").schema(moviesSchema) \
    .csv(str(BASE_DIR / "data" / "ml-100k" / "u.data"))

# load the index page
@app.route("/")
def home():
    return render_template("index.html")

# communication with the frontend chatbot
@app.route("/get")
def get_bot_response():

	# get the entry from front end
	entry = request.args.get('msg')
	if entry=='quit':
		spark.stop()

	# get the movie ID of the entered movie
	userID = get_movie_id(entry or "", names)

	# if returned 0 then movie not present
	if userID is None:
		return "Sorry but I have no data about the movie please try another one :)"

	else:
		# Manually create adataframe to get recommendations
		# get schema
		userSchema = StructType([StructField("userID", IntegerType(), True)])

		# create the dataframe
		users = spark.createDataFrame([[userID,]], userSchema)

		# use the loaded model to get predictions
		recommendations = model.recommendForUserSubset(users, 10).collect()

		# initialize parameters to save the results
		l=[]
		s=" "
		for userRecs in recommendations:

			# userRecs is (userID, [Row(movieId, rating), Row(movieID, rating)...])
		    myRecs = userRecs[1]

		    # my Recs is just the column of recs for the user
		    for rec in myRecs:

		        # For each rec in the list, extract the movie ID and rating
		        movie = rec[0]
		        movieName = names.get(movie, f"Unknown movie ({movie})")

			# save the predicted movie in a list
		        l.append(movieName)

		# return the string containing all the movies
		return s.join(l)

# flask main
if __name__ == "__main__":
    app.run(debug=False)