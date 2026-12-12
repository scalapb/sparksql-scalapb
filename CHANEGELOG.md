## 1.1.0

* Add ScalaPB 1.0 support for Spark 3.5 on Scala 2.12 and 2.13 and
  Spark 4.0 through 4.3 on Scala 2.13.
* Add Spark 4.3 artifacts for both ScalaPB lines.
* Update the ScalaPB 0.11 build to 0.11.22.
* Drop ScalaPB 0.10.x artifact publications.
* Report recursive protobuf schemas before building Spark SQL encoders.

The Spark 4.2 and 4.3 builds target their respective `spark-sql` dependencies.
Choose the Maven artifact ID that matches both your Spark minor version and
ScalaPB line. All four artifacts use Scala 2.13.

| Spark | ScalaPB 0.11 (built with 0.11.22) | ScalaPB 1.0 (built with 1.0.0) |
| --- | --- | --- |
| 4.2 | `sparksql42-scalapb0_11_2.13` | `sparksql42-scalapb1_0_2.13` |
| 4.3 | `sparksql43-scalapb0_11_2.13` | `sparksql43-scalapb1_0_2.13` |

## 1.0.6

* Add Spark 4.0, 4.1, and 4.2 support on Scala 2.13 for the ScalaPB 0.11 line.
  [#472](https://github.com/scalapb/sparksql-scalapb/pull/472)
* Update the ScalaPB 0.11 build to 0.11.20 and the Spark 3.5 build to 3.5.9.

## 1.0.5

* Fix decoding of protobuf map values that use custom Frameless injections,
  including Spark timestamps. [#421](https://github.com/scalapb/sparksql-scalapb/pull/421)
* Update the Spark 3.3, 3.4, and 3.5 builds to 3.3.4, 3.4.4, and 3.5.3
  respectively, and the ScalaPB 0.11 build to 0.11.17.

## 1.0.4

* Add support for Spark 3.4.x and Spark 3.5.x

## 1.0.2

* Add support for Spark 3.3.x, remove support for Spark 3.0.x

## 1.0.1
* Add capability to create custom spark representatino for protobuf messages (see `withMessageEncoder`).
* Using the above feature, we added `withSparkTimestamps` that represents `google.protobuf.Timestamp` as spark timestamp.

## 1.0.0

* We now cross-build for latest 3 major version of Spark.

## 0.10.5

### Breaking changes
* Protobuf maps are now represented as Spark in maps. Prior to this change
  maps were represented as a list of key-value structs. (#79)
