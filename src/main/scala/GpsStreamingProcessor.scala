import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import redis.clients.jedis.Jedis
import scala.jdk.CollectionConverters._
import io.delta.sql.DeltaSparkSessionExtension

object GpsStreamingProcessor {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Warsaw Transit Analytics - GPS Streaming")
      .master("local[*]")
      .config("spark.sql.crossJoin.enabled", "true")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val distanceUdf = udf((lat1: Double, lon1: Double, lat2: Double, lon2: Double) => {
      GeoUtils.geodesicDistance(lat1, lon1, lat2, lon2)
    })

    val stopsDF = spark.read.parquet("data/parquet/stops")
      .select(
        col("stop_name"),
        col("stop_lat"),
        col("stop_lon")
      )

    val vehicleSchema = new StructType()
      .add("Brigade", StringType, nullable = true)
      .add("Lines", StringType, nullable = true)
      .add("Lat", DoubleType, nullable = true)
      .add("Lon", DoubleType, nullable = true)
      .add("Time", StringType, nullable = true)
      .add("VehicleNumber", StringType, nullable = true)

    val jsonSchema = ArrayType(vehicleSchema)

    val kafkaStreamDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "warsaw-transit-gps")
      .option("startingOffsets", "latest")
      .load()

    val vehiclesDF = kafkaStreamDF
      .selectExpr("CAST(value AS STRING) as json_str")
      .select(from_json($"json_str", jsonSchema).as("data"))
      .select(explode($"data").as("vehicle"))
      .select(
        $"vehicle.Lines".as("line"),
        $"vehicle.VehicleNumber".as("vehicle_number"),
        $"vehicle.Brigade".as("brigade"),
        $"vehicle.Lat".as("lat"),
        $"vehicle.Lon".as("lon"),
        to_timestamp(regexp_replace($"vehicle.Time", "T", " "), "yyyy-MM-dd HH:mm:ss").as("event_time")
      )

    val enrichedDF = vehiclesDF
      .filter($"lat".isNotNull && $"lon".isNotNull)
      .join(
        broadcast(stopsDF),
        abs($"lat" - $"stop_lat") < lit(0.001) &&
          abs($"lon" - $"stop_lon") < lit(0.0015) &&
          distanceUdf($"lat", $"lon", $"stop_lat", $"stop_lon") < lit(50.0),
        "left"
      )
      .withColumn(
        "status", when($"stop_name".isNotNull, lit("AT_STOP")).otherwise(lit("IN_TRANSIT"))
      )
      .drop("stop_lat", "stop_lon")

    val redisHost = sys.env.getOrElse("REDIS_HOST", "localhost")
    val redisPort = sys.env.getOrElse("REDIS_PORT", "6379").toInt
    val ttlSeconds = 600 // 10 minutes

    val redisQuery = enrichedDF.writeStream
      .outputMode("update")
      .option("checkpointLocation", "data/checkpoints/redis_fleet_state")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        val startNs = System.nanoTime()
        if (!batchDF.isEmpty) {
          batchDF.foreachPartition { rows: Iterator[org.apache.spark.sql.Row] =>
            val jedis = new Jedis(redisHost, redisPort)
            try {
              val pipeline = jedis.pipelined()
              var count = 0

              rows.foreach { row =>
                val line = Option(row.getAs[String]("line")).getOrElse("")
                val vehicleNumber = Option(row.getAs[String]("vehicle_number")).getOrElse("")
                val brigade = Option(row.getAs[String]("brigade")).getOrElse("")
                val lat = Option(row.getAs[Any]("lat")).map(_.toString).getOrElse("")
                val lon = Option(row.getAs[Any]("lon")).map(_.toString).getOrElse("")
                val eventTime = Option(row.getAs[Any]("event_time")).map(_.toString).getOrElse("")
                val stopName = Option(row.getAs[String]("stop_name")).getOrElse("")
                val status = Option(row.getAs[String]("status")).getOrElse("IN_TRANSIT")

                if (vehicleNumber.nonEmpty) {
                  val key = s"vehicle:$vehicleNumber"
                  val fields = Map(
                    "line" -> line,
                    "vehicle_number" -> vehicleNumber,
                    "brigade" -> brigade,
                    "lat" -> lat,
                    "lon" -> lon,
                    "event_time" -> eventTime,
                    "stop_name" -> stopName,
                    "status" -> status
                  ).asJava

                  pipeline.hset(key, fields)
                  pipeline.expire(key, ttlSeconds)
                  count += 1
                }
              }
              if (count > 0) pipeline.sync()
            } finally {
              jedis.close()
            }
          }
          val elapsedMs = (System.nanoTime() - startNs) / 1e6
          println(f"[Batch $batchId] Redis updated in $elapsedMs%.1f ms.")
        }
      }
      .start()

    val lakehouseDF = enrichedDF
      .withColumn("event_date", to_date($"event_time"))

    val deltaQuery = lakehouseDF.writeStream
      .format("delta")
      .outputMode("append")
      .partitionBy("event_date")
      .option("path", "data/lakehouse/telemetry")
      .option("checkpointLocation", "data/checkpoints/delta_telemetry")
      .start()

    println("Spark Structured Streaming loaded (Redis + Delta Lake). Waiting for Kafka data...")
    spark.streams.awaitAnyTermination()
  }
}