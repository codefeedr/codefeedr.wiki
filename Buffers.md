## 
## KafkaBuffer
### Serialization
### Schema exposure
### Configuration
In the Table below you can find the properties you can set for a Kafka buffer. Specific properties of a Kafka consumer/producer can be found in the [Flink](https://ci.apache.org/projects/flink/flink-docs-release-1.4/dev/connectors/kafka.html) and [Kafka](https://kafka.apache.org/documentation/#consumerconfigs) documentation.

|               Name              | Description                                                                              |       Possible values      |
|:-------------------------------:|------------------------------------------------------------------------------------------|:--------------------------:|
| BROKER                          | The kafka broker list.                                                                   |                            |
| ZOOKEEPER                       | The Zookeeper host.                                                                      |                            |
| SERIALIZER                      | The type of serializer to use for buffering data.                                        | AVRO, JSON                 |
| SCHEMA_EXPOSURE                 | Enable this to expose the (Avro) data schema of a buffer subject to an external service. | true, false                |
| SCHEMA_EXPOSURE_SERVICE         | The service to expose the (Avro) schemas.                                                | redis (default), zookeeper |
| SCHEMA_EXPOSURE_HOST            | The host of the service to expose the (Avro) schemas.                                    |                            |
| SCHEMA_EXPOSURE_DESERIALIZATION | Enable this to use the exposed (Avro) schema to deserialize data from a buffer.          | true, false                |

Example usage `pipeline.setBufferProperty(KafkaBuffer.SCHEMA_EXPOSURE_SERVICE, "zookeeper")`