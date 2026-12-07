package fr.cytech.integration

import java.time.YearMonth

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Tests de la configuration et de la ligne de commande du job (sans Spark). */
class MainSpec extends AnyFlatSpec with Matchers {

  private val current = YearMonth.of(2026, 12)

  private def ym(text: String): YearMonth = YearMonth.parse(text)

  "JobConfig" should "prendre les valeurs de la stack locale quand rien n'est défini" in {
    val config = JobConfig.fromEnv(Map.empty)
    config.sparkMaster shouldBe "local[*]"
    config.s3Endpoint shouldBe "http://localhost:9000"
    config.bucket shouldBe "nyc-datalake"
  }

  it should "construire les adresses des trois zones du Data Lake" in {
    val config = JobConfig.fromEnv(Map("S3_CLEAN_PREFIX" -> "/propre/"))
    config.rawUri(ym("2026-10")) shouldBe "s3a://nyc-datalake/nyc_raw/yellow_tripdata_2026-10.parquet"
    config.cleanUri(ym("2026-01")) shouldBe "s3a://nyc-datalake/propre/year=2026/month=1"
    config.rejectedUri(ym("2025-11")) shouldBe "s3a://nyc-datalake/nyc_rejected/year=2025/month=11"
  }

  it should "ne jamais afficher la clé secrète dans les logs" in {
    JobConfig.fromEnv(Map("S3_SECRET_KEY" -> "tres-secret")).describe should not include "tres-secret"
  }

  it should "retrouver le mois d'un fichier brut d'après son nom" in {
    JobConfig.monthOfRawFile("yellow_tripdata_2026-10.parquet") shouldBe Some(ym("2026-10"))
    JobConfig.monthOfRawFile("green_tripdata_2026-10.parquet") shouldBe None
    JobConfig.monthOfRawFile("yellow_tripdata_2026-10.parquet.part") shouldBe None
  }

  "CliOptions.parse" should "traiter par défaut le mois le plus récent (liste vide)" in {
    CliOptions.parse(Nil, current) shouldBe Right(CliOptions())
  }

  it should "lire des mois et des plages, triés et sans doublon" in {
    CliOptions.parse(Seq("2026-10", "2026-08:2026-10"), current) shouldBe
      Right(CliOptions(months = Seq(ym("2026-08"), ym("2026-09"), ym("2026-10"))))
  }

  it should "lire --all, mais refuser --all avec une liste de mois" in {
    CliOptions.parse(Seq("--all"), current) shouldBe Right(CliOptions(all = true))
    CliOptions.parse(Seq("--all", "2026-10"), current).isLeft shouldBe true
  }

  it should "refuser une option inconnue ou un mois invalide" in {
    CliOptions.parse(Seq("--vite"), current).isLeft shouldBe true
    CliOptions.parse(Seq("2026-13"), current).isLeft shouldBe true
  }
}
