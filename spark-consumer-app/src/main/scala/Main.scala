import com.mongodb.client.MongoClients
import com.mongodb.client.model.{IndexOptions, Indexes, ReplaceOptions}
import org.bson.{BsonArray, BsonDocument, BsonInt64, BsonString}

import org.apache.log4j.BasicConfigurator
import org.apache.log4j.varia.NullAppender
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}

object Main {

  private object Configs {
    val mongodbUri: String = sys.env.getOrElse("MONGODB_URI", "mongodb://127.0.0.1:27017")
    val kafkaServer = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    val topicSubscribed = sys.env.getOrElse("TWEETS_TOPIC", "tweets-topic")
    val topicPublished = sys.env.getOrElse("TOP_USERS_TOPIC", "top-users-tweets-topic")
    val databaseName = sys.env.getOrElse("MONGO_DATABASE", "big-data")
    val collectionName = "tweets"
    val mongoCheckpoint = "checkpoints/tweets-to-mongo"
    val countsCheckpoint = "checkpoints/user-counts"
  }

  val schema: StructType = StructType(
    Array(
      StructField("id", LongType, nullable = true),
      StructField("date", StringType, nullable = true),
      StructField("user", StringType,nullable = true),
      StructField("text", StringType, nullable = true),
      StructField("retweets", IntegerType, nullable = true)
    )
  )

  def main(args: Array[String]): Unit = {
    BasicConfigurator.configure(new NullAppender)

    val spark = createSparkSession()
    val mongo = MongoClients.create(Configs.mongodbUri)
    try {
      val db = mongo.getDatabase(Configs.databaseName)
      db.getCollection(Configs.collectionName)
        .createIndex(Indexes.ascending("id"), new IndexOptions().unique(true))
      val leaderboard = db.getCollection("leaderboard", classOf[BsonDocument])
      val key = new BsonDocument("_id", new BsonString("top20"))

      val tweets = getDataFrameFromStream(spark).filter(col("id").isNotNull)
      tweets.writeStream
        .option("checkpointLocation", Configs.mongoCheckpoint)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          writeToMongoDb(batch)
        }.start()

      countUsers(tweets).writeStream
        .outputMode("complete")
        .option("checkpointLocation", Configs.countsCheckpoint)
        .foreachBatch { (counts: DataFrame, batchId: Long) =>
          // Compute one bounded result for both sinks. Replaying a batch replaces
          // the same document and publishes the same Kafka key and JSON array.
          val json = convertDataFrameForKafka(topUsers(counts)).head().getString(0)
          val snapshot = new BsonDocument("_id", key.get("_id"))
            .append("batchId", new BsonInt64(batchId))
            .append("users", BsonArray.parse(json))
          leaderboard.replaceOne(key, snapshot, new ReplaceOptions().upsert(true))

          val message = spark.range(1).select(lit(batchId.toString).as("key"), lit(json).as("value"))
          produceToKafka(message, Configs.topicPublished)
        }.start()

      spark.streams.awaitAnyTermination()
    } finally {
      try spark.stop() finally mongo.close()
    }
  }

  private def countUsers(tweets: DataFrame): DataFrame =
    tweets.filter(col("user").isNotNull).groupBy("user").count()

  // Rank only after Spark has counted every user, including those below the cutoff.
  def topUsers(counts: DataFrame): DataFrame =
    counts.orderBy(col("count").desc, col("user").asc).limit(20)

  private def createSparkSession(): SparkSession = {
    SparkSession
      .builder
      .appName("final-project")
      .config("spark.mongodb.write.connection.uri", Configs.mongodbUri)
      .config("spark.sql.shuffle.partitions", "2")
      .master("local[8]")
      .getOrCreate()
  }

  private def getDataFrameFromStream(spark: SparkSession): DataFrame = {
    import spark.implicits._

    val df = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", Configs.kafkaServer)
      .option("subscribe", Configs.topicSubscribed)
      // Only used when a query has no checkpoint.
      .option("startingOffsets", "earliest")
      .load()

    //convert data that come from stream from json format to df with structure of provided schema
    val dfWithTimestamp = df.selectExpr("CAST(value AS STRING) as json")
      .select(from_json($"json", schema).as("data"))
      .select("data.*")

    //convert date from string format to date object in dataframe
    val dfWithDate = dfWithTimestamp.withColumn("date",to_timestamp($"date", "yyyy-MM-dd'T'HH:mm:ss"))

    dfWithDate
  }

  // write data to specific database and specific collection
  private def writeToMongoDb(dataFrame: DataFrame): Unit = {
    dataFrame.write
      .format("mongodb")
      .mode("append")
      .option("operationType", "replace")
      .option("idFieldList", "id")
      .option("upsertDocument", "true")
      .option("database", Configs.databaseName)
      .option("collection", Configs.collectionName)
      .save()
  }

  //send to specific topic a specific dataframe
  private def produceToKafka(dataFrame: DataFrame, topicName: String): Unit = {
    dataFrame.write
      .format("kafka")
      .option("kafka.bootstrap.servers", Configs.kafkaServer)
      .option("topic", topicName)
      .save()
  }
  //convert whole dataframe to one JSON string
  private def convertDataFrameForKafka(dataFrame: DataFrame): DataFrame = {
    // collect_list does not guarantee order after a shuffle. Sort the bounded
    // array by negative count and user before serializing the two public fields.
    dataFrame
      .agg(sort_array(collect_list(struct(
        (-col("count")).as("priority"), col("user"), col("count")
      ))).as("data"))
      .select(to_json(transform(col("data"), row =>
        struct(row("user").as("user"), row("count").as("count")))).as("value"))
  }
}
