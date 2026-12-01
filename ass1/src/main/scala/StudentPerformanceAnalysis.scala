import org.apache.spark.{SparkConf, SparkContext}

case class Student(id: Int, name: String, department: String, semester: Int, marks: Double)

object StudentPerformanceAnalysis {
  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("Student Performance Analysis")
      .setMaster("local[*]")
    val sc = new SparkContext(conf)

    val students = List(
      Student(1, "Aarav", "Computer Science", 4, 86),
      Student(2, "Diya", "Mathematics", 3, 78),
      Student(3, "Kabir", "Computer Science", 4, 92),
      Student(4, "Meera", "Physics", 2, 71),
      Student(5, "Ishaan", "Mathematics", 3, 64),
      Student(6, "Anaya", "Physics", 2, 88)
    )

    val studentRdd = sc.parallelize(students, 3)

    println("All students:")
    studentRdd.collect().foreach(println)

    // filter is a transformation. It is evaluated when count is called.
    val highScorers = studentRdd.filter(student => student.marks > 75)
    println("Number of students scoring above 75: " + highScorers.count())
    println("Students scoring above 75:")
    highScorers.collect().foreach(println)

    val departmentCounts = studentRdd
      .map(student => (student.department, 1))
      .reduceByKey((first, second) => first + second)
    println("Students in each department:")
    departmentCounts.collect().sortBy(_._1).foreach(println)

    val totalMarks = studentRdd.map(student => student.marks).sum()
    val studentCount = studentRdd.count()
    println("Average marks: " + totalMarks / studentCount)

    val topStudent = studentRdd.reduce((first, second) => {
      if (first.marks >= second.marks) first else second
    })
    println("Student with the highest marks:")
    println(topStudent)

    println("RDD lineage for the department counts:")
    println(departmentCounts.toDebugString)

    // Use this option to keep the Spark UI open and inspect the job DAG.
    if (args.contains("--keep-ui")) {
      println("Spark UI: " + sc.uiWebUrl.getOrElse("unavailable") + " (press Enter to exit)")
      scala.io.StdIn.readLine()
    }

    sc.stop()
  }
}
