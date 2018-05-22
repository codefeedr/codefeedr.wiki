# Examples


## Reading log files, processing and sending to ElasticSearch

```scala

object Main {

  def main(args: Array[String]): Unit = {
    val pipeline = new PipelineBuilder()
      .setBufferType(BufferType.Kafka)
      .setBufferProperty(KafkaBuffer.SERIALIZER, Serializer.JSON)

      .append(new ApacheLogFileInputStage("/my/path/to/access.log"))
      .append(new DemoJobA())
      .append(new ElasticSearchOutputStage[MyAnalysisItem]("sessions", Set("es://localhost:9300")))
      .build

    pipeline.environment.setStreamTimeCharacteristic(TimeCharacteristic.EventTime)

    pipeline.startLocal()
  }
}

case class MyAnalysisItem(start: LocalDateTime,
                          end: LocalDateTime,
                          ip: String,
                          amountOfBytes: Int,
                          duration: Long = 0,
                          num: Int = 1) extends PipelineItem

class DemoJobA extends TransformStage[ApacheAccessLogItem, MyAnalysisItem] {

  override def transform(source: DataStream[ApacheAccessLogItem]): DataStream[MyAnalysisItem] = {
    source
      .assignAscendingTimestamps(_.date.atZone(ZoneId.systemDefault()).toEpochSecond)
      .map { line => MyAnalysisItem(line.date, line.date, line.ip, line.amountOfBytes) }
      .keyBy(_.ip)
      .window(EventTimeSessionWindows.withGap(Time.minutes(30)))
      .allowedLateness(Time.seconds(5))
      .reduce((one, two) => {
        val first = if (one.start.isBefore(two.start)) one else two
        val second = if (one.start.isBefore(two.start)) two else one

        val interval = Duration.between(first.start, first.end).get(SECONDS)
        MyAnalysisItem(first.start, second.end, first.ip, first.amountOfBytes + second.amountOfBytes, interval, first.num + second.num)
      })
      .filter(_.duration > 1)
  }

}
```