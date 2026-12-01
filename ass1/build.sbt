name := "student-performance-rdd"
version := "1.0"
scalaVersion := "2.12.18"
libraryDependencies += "org.apache.spark" %% "spark-core" % "3.5.1"

Compile / run / fork := true
Compile / run / javaOptions ++= {
  if (sys.props("java.specification.version") == "17")
    Seq("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
  else Seq.empty
}
