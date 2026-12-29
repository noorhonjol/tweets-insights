import org.apache.spark.sql.SparkSession

object TopUsersTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local[2]").appName("TopUsersTest")
      .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    import spark.implicits._

    type Counts = Seq[(String, Long)]
    def top(history: Counts, stream: Counts): Counts =
      Main.topUsers(history.toDF("user", "count"), stream.toDF("user", "count"))
        .as[(String, Long)].collect().toSeq

    try {
      val leaders = (1 to 19).map(i => (f"user$i%02d", 10L))
      val history = leaders ++ Seq("twentieth" -> 4L, "challenger" -> 3L)
      assert(top(history, Nil) == history.take(20))
      assert(top(history, Seq("challenger" -> 2L)) == leaders :+ ("challenger" -> 5L))
      assert(top(history, Seq("alpha" -> 4L)) == leaders :+ ("alpha" -> 4L))
      assert(top(Nil, Nil).isEmpty)
      println("Top users tests passed")
    } finally spark.stop()
  }
}
