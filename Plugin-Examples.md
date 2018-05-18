## GitHub
GitHub currently has the following stages:
 - **GitHubEventsInput**: reads events from the '/event' endpoint of GitHub. Per poll often around +- 300 events are included. In the constructor you can set: `numOfPolls` to specify the amount of polls before it stops (-1 for unbounded), `waitTime` to specify the amount of milliseconds it should wait before doing a new poll (make sure choose a wait time based on the amount of keys/request you have available. If you want to make use of keys, just configure a [KeyManager](#key-manager) and this InputStage will use it. 

WIP

## RSS
The RSS source has the following constructor:
```scala
class RSSSource(url: String, pollingInterval: Int) extends Source[RSSItem] {...}
```

It streams the RSS feed as RSSItems. These look like this:

```scala
case class RSSItem(title: String,
                   category: String,
                   link: String
                   pubDate: LocalDateTime,
                   guid: String
                  ) extends PipelineItem
```

A simple example job that creates a RSS source which polls every second and prints the result can be created as follows

```scala
object Main{	
  def main(args: Array[String]): Unit = {
    new PipelineBuilder()
      .setBufferType(BufferType.Kafka)
      .append(new RSSSource("example.com", 1000))
      .append(new MyRSSJob)
      .build()
      .start()
  }
}

class MyRSSJob extends Job[RSSItem] {
  override def main(source: DataStream[RSSItem]): Unit = {
    source.print()
  }
}
```

## Apache Access Logs

The Apache Log Source has the following construcor:

```scala
class ApacheLogFileSource(absolutePath: String) extends Source[ApacheAccessLogItem] with Serializable {...}
````

It stream the log in ApacheAccessLogItems:
```scala
case class ApacheAccessLogItem(ipAdress: String,
                               date: LocalDateTime,
                               request: String,
                               status: Int,
                               amountOfBytes: Int,
                               referer: String,
                               userAgent: String) extends PipelineItem
```

A simple example job that creates a Apache Log source that prints the result can be created as follows

```scala
object Main{	
  def main(args: Array[String]): Unit = {
    new PipelineBuilder()
      .setBufferType(BufferType.Kafka)
      .append(new ApacheLogFileSource("/Path/to/file/example.log"))
      .append(new MyRSSJob)
      .build()
      .start()
  }
}

class MyLogJob extends Job[ApacheAccessLogItem] {
  override def main(source: DataStream[ApacheAccessLogItem]): Unit = {
    source.print()
  }
}
```