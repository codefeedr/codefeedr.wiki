The pipeline system is the core of our framework. It allows you to combine and pipeline multiple Flink jobs using a configurable buffer. 

## Stages
Each pipeline consists of multiple stages. Currently there are three types of stages:
- InputStage: does not retrieve any input from a different stage but does write to 1 or more stages.
- TransformStage: retrieves from or 1 or more stages and writes to 1 or more stages.
- OutputStage: retrieves from 1 or more stages but does not write to any stages

### InputStage
The InputStage will push data into your pipeline using a Flink source. To retrieve the Flink `StreamExecutionEnviroment` use `pipeline.environment`.  

A simple example of an InputStage:
```scala
case class SimpleData(str: String) extends PipelineItem

class SimpleInputStage(stageAttributes: StageAttributes = StageAttributes()) 
                       extends InputStage[String](stageAttributes) {

  override def main(): DataStream[String] = {
    pipeline
      .environment
      .fromCollection(Seq(SimpleData("Simple"), SimpleData("data"), SimpleData("set")))
  }
}
```
### TransformStage
### OutputStage
### Create Your Own Stage
In order to create your own stage, consider the following:
- The input and output case classes should extend **PipelineItem**. 
- The stage should extend the correct base (either InputStage, TransformStage, OutputStage).
- If the stage needs to read from multiple other stages (and perform for instance a join), extend the base stage suffixed with the amount of stages it reads from; e.g. TransformStage3 to read from 3 sources. This is only applicable for the Transform and Output stage. Currently up until 4 input stages are supported. 
- Make sure the stage is **serializable**. This is a Flink requirement. 
- Overload `StageAttributes` to the stage constructor. **Note** this is only required if you need the StageAttributes for that particular stage.

To have a better understanding take a look at the plugins package which includes multiple (complex) stages.

## PipelineBuilder
The PipelineBuilder is used to create a pipeline of stages. Next to that, it allows to set the buffer type (like Kafka), buffer properties and key management.  A simple sequential pipeline can be created like this:
```scala
 new PipelineBuilder()
      .setBufferType(BufferType.Kafka)
      .append(new SimpleStage1())
      .append(new SimpleStage2())
      .append(new SimpleStage3())
      .build()
```
This will create and connect the stages like this: `SimpleStage1 -> SimpleStage2 -> SimpleStage3` using Kafka as buffer in between. If you want to create more complex pipelines ([DAG's](https://en.wikipedia.org/wiki/Directed_acyclic_graph) are supported) make use of `edge` instead of `append`. The example above can be recreated using `edge` like this:
```scala
 val stage2 = new SimpleStage2()

 new PipelineBuilder()
   .setBufferType(BufferType.Kafka)
   .edge(new SimpleStage1(), stage2)
   .edge(stage2, new SimpleStage3())
   .build()
```
**Note:** Type-safety is **NOT** guaranteed in between stages. E.g. if Stage1 outputs type `A` and Stage2 reads from Stage1, Stage2 is not explicitly required to have `A` as input type. As long as the serialization framework will support the conversion (if you remove fields, this is often supported)  or the type is the same, it will not give problems. 

If the Pipeline is properly build using the PipelineBuilder, it can be started in three modes:
- mock: creates one Flink `DataStream` of all the stages and runs it without buffer. Only works for **sequential** pipelines.
- local: start all stages in different threads.
- clustered: start each stage individually.
