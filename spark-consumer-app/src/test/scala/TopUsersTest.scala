import org.apache.spark.sql.SparkSession

object TopUsersTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local[2]").appName("TopUsersTest")
      .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    import spark.implicits._

    type Counts = Seq[(String, Long)]
    def top(counts: Counts): Counts =
      Main.topUsers(counts.toDF("user", "count")).as[(String, Long)].collect().toSeq

    try {
      val leaders = (1 to 19).map(i => (f"user$i%02d", 10L))
      val first = leaders :+ ("twentieth" -> 4L)
      assert(top(first :+ ("challenger" -> 3L)) == first)
      assert(top(first :+ ("challenger" -> 5L)) == leaders :+ ("challenger" -> 5L))
      assert(top(first :+ ("alpha" -> 4L)) == leaders :+ ("alpha" -> 4L))
      assert(top(Nil).isEmpty)
      println("Top users tests passed")
    } finally spark.stop()
  }
}
