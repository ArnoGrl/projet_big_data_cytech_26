# Ex 2 : nettoyage et ingestion multi-branche (Scala, Spark)

Un seul job Spark lit chaque fichier mensuel de `s3a://nyc-datalake/nyc_raw/`, le ramène au schéma du contrat
(`TripSchema`), puis valide chaque course (`Validation`) :

- **Branche 1** : les courses valides vont en Parquet dans `nyc_clean/year=AAAA/month=M/` (pour le ML), les courses
  rejetées dans `nyc_rejected/year=AAAA/month=M/`, avec la colonne `rejection_reasons` (liste des motifs).

Relancer le job sur un mois remplace ce mois (aucun doublon). Le bilan (lignes lues, valides, rejets par règle)
s'affiche dans les logs.

```bash
cd exo2_data_ingestion            # avec Java 17 (SDKMAN : passer d'abord par la racine du dépôt)
sbt test                          # tests unitaires : chaque règle de validation, une par une
sbt run                           # le mois le plus récent présent dans nyc_raw/
sbt "run 2026-10"                 # un mois, ou une plage 2025-11:2026-10
sbt "run --all"                   # tous les mois de nyc_raw/
```

Codes de sortie : 0 succès, 1 échec d'au moins un mois, 2 erreur d'usage. Configuration : variables
d'environnement décrites dans `../.env.example`.
