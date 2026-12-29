import java.util.{Properties, UUID}

import com.mongodb.MongoNamespace
import com.mongodb.client.MongoClients
import com.mongodb.client.model.{IndexOptions, Indexes}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.bson.Document
import scala.collection.JavaConverters._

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
    val baseline = "user_counts_baseline"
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
    try {
      val offsets = initializeBaseline(spark)
      val baseline = readFromMongoDb(spark, Configs.baseline,
        new StructType().add("user", StringType).add("count", LongType))
        .filter(col("user").isNotNull).cache()
      baseline.count()

      val tweets = getDataFrameFromStream(spark, offsets).filter(col("id").isNotNull)
      tweets.writeStream
        .option("checkpointLocation", Configs.mongoCheckpoint)
        .foreachBatch { (batch: DataFrame, _: Long) =>
          writeToMongoDb(batch, Configs.collectionName, "id")
        }.start()

      countUsers(tweets).writeStream
        .outputMode("complete")
        .option("checkpointLocation", Configs.countsCheckpoint)
        .foreachBatch { (counts: DataFrame, _: Long) =>
          val top = topUsers(baseline, counts)
          produceToKafka(convertDataFrameForKafka(top), Configs.topicPublished)
        }.start()

      spark.streams.awaitAnyTermination()
    } finally {
      spark.stop()
    }
  }

  private def countUsers(tweets: DataFrame): DataFrame =
    tweets.filter(col("user").isNotNull).groupBy("user").count()

  // Each side contains all its users, including those below rank 20.
  def topUsers(baseline: DataFrame, counts: DataFrame): DataFrame =
    baseline.withColumnRenamed("count", "history")
      .join(counts, Seq("user"), "full_outer")
      .select(col("user"), (coalesce(col("history"), lit(0L)) +
        coalesce(col("count"), lit(0L))).as("count"))
      .orderBy(col("count").desc, col("user").asc)
      .limit(20)

  // Resolve latest once. Two independent "latest" subscriptions could miss
  // different records during startup. Checkpoints take precedence on restart.
  private def initialOffsets(): String = {
    val props = new Properties()
    props.put("bootstrap.servers", Configs.kafkaServer)
    val consumer = new KafkaConsumer(props, new ByteArrayDeserializer, new ByteArrayDeserializer)
    try {
      val topic = Configs.topicSubscribed
      val partitions = consumer.partitionsFor(topic).asScala
        .map(p => new TopicPartition(topic, p.partition()))
      require(partitions.nonEmpty, s"No partitions for $topic")
      val offsets = new Document()
      consumer.endOffsets(partitions.asJava).asScala.foreach { case (partition, offset) =>
        offsets.append(partition.partition().toString, offset)
      }
      new Document(topic, offsets).toJson
    } finally consumer.close()
  }

  private def initializeBaseline(spark: SparkSession): String = {
    val client = MongoClients.create(Configs.mongodbUri)
    try {
      val db = client.getDatabase(Configs.databaseName)
      db.getCollection(Configs.collectionName)
        .createIndex(Indexes.ascending("id"), new IndexOptions().unique(true))

      if (!db.listCollectionNames().iterator().asScala.contains(Configs.baseline)) {
        require(!Seq(Configs.mongoCheckpoint, Configs.countsCheckpoint)
          .exists(path => new java.io.File(path).exists()),
          "Missing baseline with existing checkpoints. See README for coordinated reset.")

        val offsets = initialOffsets()
        // Publish only a finished snapshot, even if initialization is interrupted.
        // The metadata row also ensures an empty history survives a restart.
        val staging = Configs.baseline + "_" + UUID.randomUUID()
        val collection = db.getCollection(staging)
        collection.insertOne(new Document("_id", "startingOffsets").append("offsets", offsets))
        val history = readFromMongoDb(spark, Configs.collectionName,
          new StructType().add("user", StringType))
        writeToMongoDb(countUsers(history), staging, "user")
        collection.renameCollection(new MongoNamespace(Configs.databaseName, Configs.baseline))
      }

      db.getCollection(Configs.baseline).find(new Document("_id", "startingOffsets"))
        .first().getString("offsets")
    } finally client.close()
  }

  private def createSparkSession(): SparkSession = {
    SparkSession
      .builder
      .appName("final-project")
      .config("spark.mongodb.write.connection.uri", Configs.mongodbUri)
      .config("spark.mongodb.read.connection.uri", Configs.mongodbUri)
      .config("spark.sql.shuffle.partitions", "2")
      .master("local[8]")
      .getOrCreate()
  }

  private def getDataFrameFromStream(spark: SparkSession, offsets: String): DataFrame = {
    import spark.implicits._

    val df = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", Configs.kafkaServer)
      .option("subscribe", Configs.topicSubscribed)
      .option("startingOffsets", offsets)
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
  private def writeToMongoDb(dataFrame: DataFrame, collectionName: String, key: String): Unit = {
    dataFrame.write
      .format("mongodb")
      .mode("append")
      .option("operationType", "replace")
      .option("idFieldList", key)
      .option("upsertDocument", "true")
      .option("database", Configs.databaseName)
      .option("collection", collectionName)
      .save()
  }
  // read data from specific database and specific collection
  private def readFromMongoDb(spark: SparkSession, collectionName: String, fields: StructType): DataFrame = {
      spark.read.format("mongodb").schema(fields)
        .option("database", Configs.databaseName)
        .option("collection", collectionName)
        .load()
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
