## 1.1.0

* Add ScalaPB 1.0 support for Spark 3.5 on Scala 2.12 and 2.13 and
  Spark 4.0 through 4.3 on Scala 2.13.
* Publish separate artifacts for Spark 4.2 and 4.3.
* Update the ScalaPB 0.11 build to 0.11.22.
* Publish the ScalaPB 0.11 and 1.0 variants for this release.
* Report recursive protobuf schemas before building Spark SQL encoders.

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
