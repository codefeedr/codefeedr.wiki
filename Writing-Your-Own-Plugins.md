## Sources
When you create a source for the CodeFeedr plugin framework you need to extend our Source[T] class with as generic type a case class that represents the objects the source will be creating.

Here we have created a source which streams very simple items. They only have a title, a timestamp and a value that is a string. 

```scala
case class ExampleItem(title: String, timestamp: Date, value: String) extends PipelineItem
```

```scala
class ExampleSource(url: String, pollingInterval: Int) extends Source[ExampleItem] {

  override def main(): DataStream[ExampleItem] = {
    pipeline.environment.addSource(new ExampleItemSource(url, pollingInterval))
  }

}
```

```scala
class ExampleItemSource(url: String,
                    pollingInterval: Int = 1000) extends RichSourceFunction[ExampleItem] {

  var isRunning = false

  override def open(parameters: Configuration): Unit = {
    isRunning = true
  }

  override def cancel(): Unit = {
    isRunning = false
  }

  override def run(ctx: SourceFunction.SourceContext[ExampleItem]): Unit = {
    while (isRunning) {
      val item: ExampleItem = getExampleItemFromURL(url)
      ctx.collect(item)
      Thread.sleep(pollingInterval)
    }
  }
```

## Transforms

## Jobs