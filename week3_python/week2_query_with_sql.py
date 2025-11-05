from pyspark.sql import SparkSession
from pyspark.sql import functions as sf


### Setup: Create a SparkSession
spark = SparkSession.builder \
    .appName("Lab2") \
    .master("local[1]") \
    .getOrCreate()

# version = spark.version
# print(version)

# For Windows users, quiet errors about not being able to delete temporary directories which make your logs impossible to read...
logger = spark.sparkContext._jvm.org.apache.log4j
logger.LogManager.getLogger("org.apache.spark.util.ShutdownHookManager"). setLevel( logger.Level.OFF )
logger.LogManager.getLogger("org.apache.spark.SparkEnv"). setLevel( logger.Level.ERROR )

### Questions

# Question 1: Read the tab separated file named "resources/reviews.tsv.gz" into a dataframe. Call it "reviews".
reviews = spark.read.csv("resources/reviews.tsv.gz", sep="\t", header=True)
# reviews.show()

# Question 2: Create a virtual view on top of the reviews dataframe, so that we can query it with Spark SQL.
reviews.createOrReplaceTempView("view")

# Question 3: Add a column to the dataframe named "review_timestamp", representing the current time on your computer. 
dft = reviews.withColumn('review_timestamp', sf.current_timestamp())

# Question 4: How many records are in the reviews dataframe? 
count = spark.sql("SELECT count(*) as total_records FROM view").show()

# Question 5: Print the first 5 rows of the dataframe. 
# Some of the columns are long - print the entire record, regardless of length.
reviews.show(n=5, truncate=False)

# Question 6: Create a new dataframe based on "reviews" with exactly 1 column: the value of the product category field.
# Look at the first 50 rows of that dataframe. 
# Which value appears to be the most common?

df = reviews.select('product_category')
df.show(n=50)

# Question 7: Find the most helpful review in the dataframe - the one with the highest number of helpful votes.
# What is the product title for that review? How many helpful votes did it have?
helpful = spark.sql("SELECT product_title, CAST(helpful_votes AS int), review_headline, review_body from view order by helpful_votes desc limit 1")
helpful.show(truncate=False)
# helpful2 = spark.sql("SELECT product_title, MAX(helpful_votes) from view group by product_title")


# Question 8: How many reviews exist in the dataframe with a 5 star rating?
rating_count = spark.sql("SELECT count(*) as total_5_star_reviews from view WHERE star_rating = 5 GROUP BY star_rating").show()

# Question 9: Currently every field in the data file is interpreted as a string, but there are 3 that should really be numbers.
# Create a new dataframe with just those 3 columns, except cast them as "int"s.
# Look at 10 rows from this dataframe.
# reviews.printSchema()

df = spark.sql("SELECT CAST(star_rating AS int), CAST(helpful_votes AS int), CAST(total_votes AS int) from view")
# df = reviews.select(reviews."star_rating".cast("int"), "helpful_votes".cast("int"), "total_votes".cast('int'))
df.show(n=10)

# Question 10: Find the date with the most purchases.
# Print the date and total count of the date which had the most purchases.
most_purchased = spark.sql("SELECT purchase_date, count(*) as total_purchases from view group by purchase_date order by count(*) desc limit 1").show()

##Question 11: Write the dataframe from Question 3 to your drive in JSON format.
##Feel free to pick any directory on your computer.
##Use overwrite mode.
dft.write.mode("overwrite").json("resources/lab2_json")

### Teardown
# Stop the SparkSession
spark.stop()
