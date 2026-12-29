import java.io.File
import java.nio.file.Files
import java.time.Duration
import java.util.{Properties, UUID}

import com.mongodb.client.MongoClients
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.bson.{BsonArray, Document}

import scala.collection.JavaConverters._
import scala.concurrent.duration._

object LeaderboardIntegration {
  def main(args: Array[String]): Unit = {
    val name = "top20_" + UUID.randomUUID().toString.replace("-", "")
    val output = name + "_output"
    val dir = Files.createTempDirectory(name).toFile
    val mongo = MongoClients.create(sys.env.getOrElse("MONGODB_URI", "mongodb://127.0.0.1:27017"))
    val db = mongo.getDatabase(name)
    val tweets = db.getCollection("tweets")
    val props = new Properties()
    props.put("bootstrap.servers", sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"))
    props.put("enable.auto.commit", "false")
    val producer = new KafkaProducer(props, new StringSerializer, new StringSerializer)
    val consumer = new KafkaConsumer(props, new StringDeserializer, new StringDeserializer)
    var job: Process = null
    var id = 0L

    def tweet(user: String): Document = {
      id += 1
      new Document("id", Long.box(id)).append("user", user)
        .append("date", "2024-01-01T00:00:00").append("text", "test").append("retweets", Int.box(0))
    }

    def start(): Unit = {
      val builder = new ProcessBuilder(new File(sys.props("java.home"), "bin/java").getPath,
        "-Xmx2g", "-cp", sys.props("java.class.path"), "Main").directory(dir).inheritIO()
      builder.environment().put("MONGO_DATABASE", name)
      builder.environment().put("TWEETS_TOPIC", name)
      builder.environment().put("TOP_USERS_TOPIC", output)
      job = builder.start()
    }
    def kill(): Unit = if (job != null) job.destroyForcibly().waitFor()

    def await(label: String)(ready: => Boolean): Unit = {
      val deadline = 120.seconds.fromNow
      while (!ready) {
        require(job.isAlive && deadline.hasTimeLeft(), s"Failed waiting for $label")
        Thread.sleep(200)
      }
    }
    def send(users: Seq[String]): Unit = {
      users.foreach(user => producer.send(new ProducerRecord[String, String](name, tweet(user).toJson)))
      producer.flush()
    }

    val pipeline = Seq(
      """{"$match":{"user":{"$ne":null}}}""",
      """{"$group":{"_id":"$user","count":{"$sum":1}}}""",
      """{"$sort":{"count":-1,"_id":1}}""",
      """{"$limit":20}"""
    ).map(Document.parse).asJava

    def verify(label: String): Unit = {
      await("Mongo catch-up")(tweets.countDocuments() == id)
      assert(tweets.distinct("id", classOf[java.lang.Long]).iterator().asScala.size == id)
      val expected = tweets.aggregate(pipeline).iterator().asScala.map(d =>
        d.getString("_id") -> d.get("count").asInstanceOf[Number].longValue()).toList
      val leaderboard = db.getCollection("leaderboard", classOf[org.bson.BsonDocument])
      var latest = List.empty[(String, Long)]
      var batchId = -1L
      await(s"$label leaderboard $expected") {
        consumer.poll(Duration.ofMillis(500)).iterator().asScala.foreach { record =>
          batchId = record.key().toLong
          latest = BsonArray.parse(record.value()).getValues.asScala.map { item =>
            val row = item.asDocument()
            row.getString("user").getValue -> row.getNumber("count").longValue()
          }.toList
          println(s"$label received $latest")
        }
        latest == expected
      }
      assert(leaderboard.countDocuments() == 1)
      val snapshot = leaderboard.find().first()
      assert(snapshot.getString("_id").getValue == "top20")
      assert(snapshot.getInt64("batchId").getValue == batchId)
      assert(snapshot.getArray("users").getValues.asScala.map { item =>
        val row = item.asDocument()
        row.getString("user").getValue -> row.getNumber("count").longValue()
      }.toList == expected)
      println(s"PASS $label ($id unique tweets)")
    }

    try {
      send((1 to 21).map(i => f"user$i%02d"))
      producer.partitionsFor(output)
      val partitions = Seq(new TopicPartition(output, 0)).asJava
      consumer.assign(partitions)
      consumer.seekToBeginning(partitions)
      start()
      verify("records queued before startup")
      send(Seq("user21", "user21", null))
      verify("rank 21")
      send(Seq("new", "new", "user20"))
      verify("ties")
      send(Seq("user01", "user01"))
      verify("third batch")
      send(Seq.fill(50)("during-restart"))
      kill()
      start()
      verify("restart")
      send(Seq("after", "after", "user20"))
      verify("post-restart")
      kill()
      val raw = new File(dir, "checkpoints/tweets-to-mongo")
      Files.move(raw.toPath, new File(dir, "saved-raw").toPath)
      start()
      await("full raw replay")(new File(raw, "commits/0").isFile)
      assert(tweets.countDocuments() == id)
      send(Seq("replay", "replay"))
      verify("raw replay")
    } finally {
      kill()
      producer.close()
      consumer.close()
      mongo.close()
    }
  }
}
