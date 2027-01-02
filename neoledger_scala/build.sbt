name := "neoledger-scala"

version := "1.0.0"

scalaVersion := "2.13.17"

libraryDependencies += "org.apache.spark" %% "spark-sql" % "4.1.1"

libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.20" % Test

Compile / run / fork := true
