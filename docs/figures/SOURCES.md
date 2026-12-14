# Sources des Figures du Rapport (`docs/figures/`)

> Toutes les figures PNG ont été générées programmatiquement par [scripts/generate_figures.py](../../scripts/generate_figures.py) sans aucune valeur saisie manuellement.

| Figure | Fichier PNG | Source exacte utilisée à la génération |
| :--- | :--- | :--- |
| **Architecture système** | [01_architecture.png](01_architecture.png) | Bloc `mermaid` extrait de [README.md](../../README.md) (`36` composants, `34` flux). |
| **Comparaison des modèles (13 vars)** | [02_comparaison_modeles.png](02_comparaison_modeles.png) | Base MLflow `sqlite:///mlflow.db` (runs `f819745c,c919b6b7,11c6c0c4,c1413ff1,524ee3dc,fb6d0585,4c7a3e54,b66604e4`) + run `full_test_eval` (`85732ae3`). |
| **Ablation 13 → 9 (A1) → 8 (A2)** | [03_ablation_13_9_8.png](03_ablation_13_9_8.png) | Base MLflow `sqlite:///mlflow.db` (`xgboost` complet `f819745c`, `A1` `9a077e61`, `A2` `8962efda`) + `full_test_eval` (`xgboost_v2_a1`). |
| **Latence voie rapide** | [04_latence_voie_rapide.png](04_latence_voie_rapide.png) | Table PostgreSQL `pipeline_metrics` (rôle lecture seule `fraudlens_grafana`, `30` derniers lots) et tableau §1.3 de [docs/resultats.md](../resultats.md). |
| **PCA projection et éboulis** | [05_pca_projection_eboulis.png](05_pca_projection_eboulis.png) | Artefacts MLflow du run `4c7a3e54` (`pca_pc1_pc2_projection.csv` et `pca_variance_explained.csv`). |
| **Prévalence par période** | [06_prevalence_par_periode.png](06_prevalence_par_periode.png) | Delta Lake `lakehouse/gold/features` (`318 131` lignes), `lakehouse/gold/model_performance` (`31` jours) et MLflow `full_test_eval` (`196 601` tx). |
| **Dérive Evidently** | [07_derive_evidently.png](07_derive_evidently.png) | Table PostgreSQL `drift_reports` (`report_id=4`, rôle `fraudlens_grafana`) et `lakehouse/gold/model_performance`. |
| **Tableau passage à l'échelle** | [08_passage_a_lechelle.png](08_passage_a_lechelle.png) | Delta `gold/features` (`318 131`) & `gold/mart/fact_transactions`, [docs/resultats.md](../resultats.md) (`6 362 620` lignes `lakehouse_full/`), et MLflow `full_test_eval` (`85732ae3`). |
