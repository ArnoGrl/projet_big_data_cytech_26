package fr.cytech.integration

import java.net.URI
import java.time.YearMonth

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** Ex 2, un seul job Spark à deux branches pour chaque fichier mensuel de nyc_raw/.
  *
  *   - Branche 1, validation selon le contrat de la TLC. Les courses valides vont en Parquet dans RustFS
  *     (nyc_clean/) pour le ML, les rejets avec leur motif dans nyc_rejected/.
  *
  * Exemples, depuis exo2_data_ingestion/
  * {{{
  * sbt run                     # le mois le plus récent de nyc_raw/
  * sbt "run 2026-10"
  * sbt "run --all"             # tous les mois de nyc_raw/
  * }}}
  */
object Main {

  private val log = LoggerFactory.getLogger("fr.cytech.integration.Main")

  def main(args: Array[String]): Unit = sys.exit(run(args.toIndexedSeq))

  /** Lance le job et renvoie le code de sortie (0 succès, 1 échec d'un mois, 2 erreur d'usage). */
  def run(args: Seq[String]): Int =
    CliOptions.parse(args, YearMonth.now()) match {
      case Left(error) =>
        log.error(error)
        println(CliOptions.Usage)
        2
      case Right(options) if options.help =>
        println(CliOptions.Usage)
        0
      case Right(options) =>
        val config = JobConfig.fromEnv()
        log.info(s"Configuration : ${config.describe}")
        val spark = createSession(config)
        try {
          val available = monthsInRawZone(spark, config)
          val selected =
            if (options.all) available
            else if (options.months.nonEmpty) options.months
            else available.lastOption.toSeq
          if (selected.isEmpty) {
            log.error(s"Aucun fichier à traiter dans ${config.rawDirUri} : lancer d'abord l'Ex 1")
            1
          } else {
            log.info(s"${selected.size} mois à traiter : ${selected.mkString(", ")}")
            val failures = selected.filterNot(month => processMonth(spark, config, month))
            val failedList = if (failures.isEmpty) "" else failures.mkString(" (", ", ", ")")
            log.info(s"Bilan : ${selected.size - failures.size} mois traité(s), ${failures.size} en échec$failedList")
            if (failures.isEmpty) 0 else 1
          }
        } catch {
          case NonFatal(e) =>
            log.error(s"Échec du job : ${e.getMessage}", e)
            1
        } finally spark.stop()
    }

  /** Traite un mois. Renvoie faux en cas d'échec (le job passe alors au mois suivant). */
  private def processMonth(spark: SparkSession, config: JobConfig, month: YearMonth): Boolean =
    try {
      val started = System.nanoTime()
      val raw = spark.read.parquet(config.rawUri(month))
      val missing = TripSchema.missingColumns(raw)
      if (missing.nonEmpty) log.info(s"$month : colonnes absentes du fichier, mises à null : ${missing.mkString(", ")}")

      // Le résultat de la validation sert plusieurs fois (bilan et deux écritures), on le garde en cache
      val validated = Validation.withRejectionReasons(TripSchema.normalize(raw), month)
        .persist(StorageLevel.MEMORY_AND_DISK)
      try {
        val report = QualityReport.compute(validated, month)
        report.lines.foreach(line => log.info(line))

        val written = LakeBranch.write(spark, validated, config, month)
        if (written != report.rowsValid)
          throw new IllegalStateException(s"branche 1 : $written lignes relues au lieu de ${report.rowsValid}")
        log.info(f"$month : branche 1 : $written%,d lignes dans ${config.cleanUri(month)}, " +
          f"${report.rowsRejected}%,d dans ${config.rejectedUri(month)}")
        log.info(f"$month : terminé en ${(System.nanoTime() - started) / 1e9}%.1f s")
        true
      } finally validated.unpersist()
    } catch {
      case NonFatal(e) =>
        log.error(s"$month : échec : ${e.getMessage}", e)
        false
    }

  /** Mois disponibles dans la zone brute, d'après les noms des fichiers déposés par l'Ex 1. */
  private def monthsInRawZone(spark: SparkSession, config: JobConfig): Seq[YearMonth] = {
    val fs = FileSystem.get(new URI(config.rawDirUri), spark.sparkContext.hadoopConfiguration)
    val dir = new Path(config.rawDirUri)
    if (!fs.exists(dir)) Nil
    else fs.listStatus(dir).toSeq.flatMap(status => JobConfig.monthOfRawFile(status.getPath.getName))
      .sortWith(_.isBefore(_))
  }

  private def createSession(config: JobConfig): SparkSession = {
    val builder = SparkSession
      .builder()
      .appName("exo2-nettoyage-ingestion")
      .master(config.sparkMaster)
      // Heures « murales » de New York, stockées sans fuseau (TIMESTAMP_NTZ). UTC évite tout décalage d'heure d'été.
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.parquet.compression.codec", "zstd")
    config.s3aOptions
      .foldLeft(builder) { case (b, (key, value)) => b.config(s"spark.hadoop.$key", value) }
      .getOrCreate()
  }
}
