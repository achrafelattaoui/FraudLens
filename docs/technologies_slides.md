# Contenu PowerPoint — Technologies FraudLens (Partie 2)

> Toutes les technologies ci-dessous ont le statut **`En service`** (aucune technologie absente du dépôt, aucune version dans les diapositives).

---

## Diapositive 1 : Stack technique

- **Sources & Ingestion** : PaySim, Apache Kafka, Debezium Connect, confluent-kafka
- **Stockage & Lakehouse** : Delta Lake, PostgreSQL, Apache Parquet, PyArrow
- **Traitement & Qualité** : Apache Spark, PySpark Streaming, Spark SQL, Pandas, Great Expectations
- **ML & MLOps** : XGBoost, TreeSHAP, MLflow, Evidently, Apache Airflow
- **Services & Sécurité** : FastAPI, Uvicorn, Pydantic, psycopg, PyJWT, scrypt, HMAC-SHA256
- **Interface, BI & Infra** : Streamlit, Altair, Grafana, Docker Compose, Caddy, Cloudflare Tunnel

---

## Diapositive 2 : Pourquoi ces choix

1. **Absorber un flux continu de transactions sans perte** → **Apache Kafka** garantit un bus d'événements tamponné et rejouable.
2. **Capturer en temps réel les décisions humaines en base** → **Debezium Connect** lit le journal WAL PostgreSQL en CDC sans impacter l'application.
3. **Traiter les micro-lots streaming et les gros historiques avec le même moteur** → **Apache Spark** unifie Structured Streaming, Spark SQL et le batch.
4. **Garantir des écritures transactionnelles ACID et idempotentes sur le Data Lake** → **Delta Lake** assure la cohérence Médaillon (`Bronze / Silver / Gold`).
5. **Bloquer les anomalies de schéma avant le stockage analytique** → **Great Expectations** valide la qualité à l'entrée de la couche Silver.
6. **Allier scoring temps réel ultra-rapide et explicabilité exacte** → **XGBoost** et **TreeSHAP** fournissent prédiction et facteurs explicatifs sans dépendance lourde.
7. **Tracer les expériences et verrouiller un unique modèle de production** → **MLflow** assure la reproductibilité et l'alias `@production`.
8. **Orchestrer quotidiennement la réconciliation Lambda et le suivi de dérive** → **Apache Airflow** planifie les `12` tâches batch et alerte en cas d'échec.
9. **Exposer des APIs rapides, typées et cloisonnées par rôle** → **FastAPI** sépare l'authentification (`8001`) de l'API métier (`8000`) avec validation Pydantic.
10. **Offrir une interface analyste/admin fluide et une supervision temps réel** → **Streamlit** porte les parcours métier et **Grafana** suit les métriques SQL en direct.

---

## Diapositive 3 : Architecture Lambda

```mermaid
flowchart LR
    A["1. PaySim / Flux JSON"] --> B["2. Apache Kafka"]
    B --> C["3. Spark Streaming + XGBoost"]
    C --> D["4. PostgreSQL (Alertes & RBAC)"]
    C --> E["5. Delta Lake (Bronze / Silver / Gold)"]
    D --> F["6. Debezium CDC -> Mart"]
    G["7. Airflow Batch & MLflow"] --> E
    D --> H["8. FastAPI + Streamlit + Grafana"]
```

### Chiffres vérifiés à citer
- **`318 131`** transactions traitées en Médaillon (`415` fraudes, `0,1304 %`) ; **`6,36 M`** de lignes brutes PaySim.
- **`26`** tables Delta Lake (`Bronze`, `Silver`, `Gold`) et **`48`** tables PostgreSQL (`public`, `mart`, `bi`).
- **`67`** routes HTTP sécurisées (`45` API métier + `22` Auth) et **`7`** rôles PostgreSQL minimaux.
- **`157`** tests automatisés `pytest` (`147` rapides + `10` Spark/Delta) et **`12`** conteneurs actifs.

---

## Diapositive 4 : Limites et suite

1. **Dashboard BI complet déjà en ligne** : Streamlit et Grafana couvrent l'analyse métier et le monitoring temps réel ; l'assemblage final du rapport Power BI Desktop reste à finaliser depuis le kit DAX prêt.
2. **Gouvernance et catalogue opérationnels** : le catalogue automatisé PostgreSQL/Markdown inventorie déjà tables et colonnes PII ; un serveur de métadonnées externe dédié constitue une évolution prévue.
3. **Suivi MLOps reproductible** : MLflow verrouille le champion de production et ses métriques en local ; le déploiement d'un serveur MLflow centralisé est prévu pour l'étape suivante.
4. **Exposition distante sécurisée en HTTPS** : Caddy et Cloudflare Tunnel protègent l'accès distant sans exposer les bases internes ; une terminaison TLS native sur infrastructure cloud dédiée est prévue en production.

---

## Lignes prêtes pour le CV et le rapport

- **Ligne CV** : *Conception et déploiement d'une plateforme Big Data de détection de fraude en architecture Lambda : Apache Kafka, Debezium CDC, Spark Structured Streaming, Delta Lake, Great Expectations, XGBoost/TreeSHAP, MLflow, Airflow, PostgreSQL (RBAC & RGPD), FastAPI, Streamlit, Grafana et Docker Compose.*
- **Paragraphe Rapport** : *La plateforme FraudLens repose exclusivement sur des composants vérifiés en service : ingestion événementielle sous Apache Kafka (`3.8.0`) et Debezium Connect (`3.2`), stockage Lakehouse Delta Lake (`3.2.0`) en couches Bronze/Silver/Gold avec contrôle Great Expectations (`0.18.19`), traitement distribué Apache Spark (`3.5.1`), détection par XGBoost (`2.1.1`) et TreeSHAP suivis sous MLflow (`2.16.0`), orchestration Apache Airflow, persistance PostgreSQL (`16`) à privilèges minimaux, microservices FastAPI (`0.165.2`), interface Streamlit (`1.60.0`) et supervision Grafana (`11.3.0`) conteneurisés sous Docker Compose.*
