# Fiche de Contribution Individuelle (Modèle Trinôme) — FraudLens

> **Note d'intégrité** : ce document fournit le cadre officiel à compléter et signer par chacun des trois membres du groupe avant remise du rapport. Les identifiants de commits cités proviennent directement de `git log --oneline` du dépôt nettoyé (`f6c15c8`, `c745fb0`, et le commit de clôture ÉTAPE G).

---

## 1. Répartition des rôles du trinôme (modèle à compléter)

| Pôle | Membre désigné (`Nom Prénom`) | Responsabilités principales | Modules / Fichiers associés dans le dépôt |
| :--- | :--- | :--- | :--- |
| **Pôle 1 — Data Engineering & Architecture Lambda (Streaming / CDC / Batch)** | `[Membre 1 — À compléter]` | Ingestion Kafka, médaillon Delta Lake (`Bronze`, `Silver` Great Expectations + HMAC, `Gold` features & mart en étoile / cube Spark SQL), voie rapide (`scoring_job` `txnAppId`), Debezium CDC (`cdc_setup`, `cdc_bronze_job`), orchestration Airflow (`fraudlens_batch`) et passage à l'échelle `6,36 M`. | [src/ingestion/](file:///C:/Users/USER/Downloads/RedFlag/src/ingestion/), [src/streaming/](file:///C:/Users/USER/Downloads/RedFlag/src/streaming/), [src/batch/](file:///C:/Users/USER/Downloads/RedFlag/src/batch/), [dags/fraudlens_batch.py](file:///C:/Users/USER/Downloads/RedFlag/dags/fraudlens_batch.py), [docker-compose.yml](file:///C:/Users/USER/Downloads/RedFlag/docker-compose.yml) |
| **Pôle 2 — Machine Learning, Explicabilité & Surveillance MLOps** | `[Membre 2 — À compléter]` | Feature engineering partagé, entraînement multi-bibliothèques (`XGBoost`, `scikit-learn`, `PyTorch`, `Spark MLlib`), protocoles `honest_test`, ablations `A1`/`A2`, règle simple, sélection automatique `@production`, TreeSHAP (`pred_contribs`), réentraînement `champion vs challenger`, détection de dérive Evidently. | [src/features/transaction_features.py](file:///C:/Users/USER/Downloads/RedFlag/src/features/transaction_features.py), [src/models/](file:///C:/Users/USER/Downloads/RedFlag/src/models/), [src/alerts/explain.py](file:///C:/Users/USER/Downloads/RedFlag/src/alerts/explain.py), [src/monitoring/drift_report.py](file:///C:/Users/USER/Downloads/RedFlag/src/monitoring/drift_report.py) |
| **Pôle 3 — Application Métiers, Sécurité, BI & Gouvernance RGPD** | `[Membre 3 — À compléter]` | Schéma PostgreSQL & déclencheurs d'immuabilité (`001`–`015`), service métier d'alertes & escalades, API FastAPI (`scrypt`, JWT, RBAC), UI Streamlit sombre (`AppTest`), Grafana & export `mart`, catalogue léger & procédures RGPD (`retention`, `erase`), scripts d'exploitation et documentation. | [docker/postgres/migrations/](file:///C:/Users/USER/Downloads/RedFlag/docker/postgres/migrations/), [src/alerts/service.py](file:///C:/Users/USER/Downloads/RedFlag/src/alerts/service.py), [src/api/](file:///C:/Users/USER/Downloads/RedFlag/src/api/), [src/ui/](file:///C:/Users/USER/Downloads/RedFlag/src/ui/), [src/governance/](file:///C:/Users/USER/Downloads/RedFlag/src/governance/), [src/mart/](file:///C:/Users/USER/Downloads/RedFlag/src/mart/), [scripts/](file:///C:/Users/USER/Downloads/RedFlag/scripts/) |

---

## 2. Fiche individuelle détaillée (à dupliquer par membre)

### Identification
- **Nom et Prénom** : `[À compléter]`
- **Pôle principal** : `[Pôle 1 / Pôle 2 / Pôle 3]`
- **Pourcentage de contribution estimé (concerté en trinôme)** : `[... %]`

### Tâches réalisées et preuves vérifiables

| Tâche technique | Preuve de fichier / commande | Référence Git (commit sur `main`) | Tests associés |
| :--- | :--- | :--- | :--- |
| `[Ex. Pipeline CDC Debezium + Bronze CDC + Mart]` | [cdc_bronze_job.py](file:///C:/Users/USER/Downloads/RedFlag/src/streaming/cdc_bronze_job.py), `python -m src.streaming.check_cdc` | `f6c15c8` *(historique consolidé)* | [test_cdc.py](file:///C:/Users/USER/Downloads/RedFlag/tests/test_cdc.py) |
| `[Ex. Finition UI, reset_demo mart, ERASURE_HMAC_KEY, demo.ps1]` | [scripts/demo.ps1](file:///C:/Users/USER/Downloads/RedFlag/scripts/demo.ps1), `015_drop_alert_events_comment.sql` | `c745fb0` | [test_ui.py](file:///C:/Users/USER/Downloads/RedFlag/tests/test_ui.py), [test_governance.py](file:///C:/Users/USER/Downloads/RedFlag/tests/test_governance.py) |
| `[Ex. Garde-fous disque + documents de clôture]` | [docs/resultats.md](file:///C:/Users/USER/Downloads/RedFlag/docs/resultats.md), [spark_session.py](file:///C:/Users/USER/Downloads/RedFlag/src/streaming/spark_session.py) | `[hash commit ÉTAPE G]` | [test_microservices.py](file:///C:/Users/USER/Downloads/RedFlag/tests/test_microservices.py) |

### Note méthodologique sur l'historique Git
> Suite au retrait d'un fichier brut volumineux (`data/raw/paysim.csv`, `470,67 Mo`, incompatible avec la limite GitHub de `100 Mo`) via une branche orpheline propre (`f6c15c8`), les contributions antérieures sont regroupées dans le commit socle `f6c15c8`, tandis que les évolutions ultérieures (`c745fb0` et commit de clôture) conservent leurs diffs unitaires complets. Les commandes `git show --stat <commit>` et `python -m pytest -c pytest.ini --rootdir=.` permettent de vérifier chaque bloc livré.

### Signatures
- Membre 1 : `[Nom / Signature / Date]`
- Membre 2 : `[Nom / Signature / Date]`
- Membre 3 : `[Nom / Signature / Date]`
