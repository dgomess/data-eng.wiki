**The step by step below will show you how to setup your environment with Eclipse and SBT.**

1) Download Scala IDE for Eclipse in: `http://scala-ide.org/download/sdk.html`
2) Download SBT and follow the steps in: `https://www.scala-sbt.org/1.0/docs/Installing-sbt-on-Linux.html`
3) After the installation of SBT, go to `.sbt/1.0/` and create if not exists the directory `/plugins`.
4) Inside `/plugins` created in the last step, create a file called `plugins.sbt` and fill it with the content  `addSbtPlugin("com.typesafe.sbteclipse" % "sbteclipse-plugin" % "5.2.4")`
5) In a directory of your preference use the command `mkdir -p streaming/src/main/scala`
6) Inside `streaming/src/main/scala` create a file called `iata_discover.scala`
7) Inside `streaming/` create a file called `build.sbt` with the content `libraryDependencies ++= Seq("org.apache.spark" % "spark-sql_2.12" % "2.4.0", "org.apache.spark" % "spark-sql-kafka-0-10_2.12" % "2.4.0", "org.apache.kafka" % "kafka-clients" % "2.1.1")` to build an application with Spark 2.4 and Kafka 2.1.1.
8) Inside `streaming/` run the command `sbt eclipse` to export to Eclipse standard.
9) Open the Eclipse downloaded in the step 1.
10) Go to and select `File > Import > General > Existing Projects into Workspace` and press `Next`
11) In the opened tab, go to `Browse` and select the `streaming/` directory and select `Copy projects into workspace` in the section Options and press `Finish`.

The two lines below need to be replaced in the code iata_discover.scala because is pointing to my own machine.

`val dfairport = spark.read.option("header", "true").csv("/home/dgomes/optd-sample-20161201.csv.gz")` **(LINE 18)**

`val streamingDataFrame = spark.readStream.schema(csvSchema).csv("/home/dgomes/inputs/")` **(LINE 30)**