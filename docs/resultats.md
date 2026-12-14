# FraudLens — Tableau Unique des Résultats Vérifiés et Limites

> **Règle de traçabilité** : chaque chiffre ci-dessous provient directement d'une commande exécutée ou d'un fichier/table inspecté dans le dépôt (aucune extrapolation). Toutes les valeurs monétaires sont exprimées en **unités monétaires**.

---

## 1. Synthèse chiffrée de référence

### 1.1 Volumes de données et découpage temporel

| Indicateur | Valeur mesurée | Source exacte |
| :--- | :--- | :--- |
| **Jeu complet PaySim (CSV)** | `6 362 620` lignes, `8 213` fraudes (`470,67 Mo`, `step 1..743`, 31 jours simulés à 24 steps/jour) | [data/raw/paysim.csv](../data/raw/paysim.csv) ; trace exécution Bronze ÉTAPE F |
| **Échantillon stratifié actif (`lakehouse/`)** | `318 131` lignes, `415` fraudes (`0,1304 %` de prévalence) | `batch_runs` (`run_id=40..44`) ; [src/models/honest_test.py](../src/models/honest_test.py) |
| — Période **Train** (`step <= 400`) | `289 352` transactions, `223` fraudes (`0,0771 %`) | `batch_runs` (`run_id=42`) ; [honest_test.py](../src/models/honest_test.py) |
| — Période **Validation** (`401 <= step <= 550`) | `18 949` transactions, `75` fraudes (`0,3958 %`) | `batch_runs` (`run_id=42`) ; [honest_test.py](../src/models/honest_test.py) |
| — Période **Test** (`step > 550`) | `9 830` transactions, `117` fraudes (`1,1902 %`, dérive de prévalence `15,4x` vs Train) | `batch_runs` (`run_id=42`) ; [honest_test.py](../src/models/honest_test.py) |
| **Schéma en étoile Gold (`gold/mart`)** | `fact_transactions` : `318 131` · `dim_customer` : `318 110` (`~1 tx/client`) · `dim_time` : `609` · `dim_type` : `5` · `dim_decision` : `3` · `cube_kpis` : `68` | `batch_runs` (`run_id=43`, step `mart`) |
| **Data Mart applicatif & PostgreSQL (`demo.ps1`)** | `alerts=12`, `alert_events=12`, `analysts=5`, `model_settings=2`, `model_decisions=2`, `governance_events=3`, `pipeline_metrics=30` ; synchronisation CDC `check_app_mart` `[OK]` | Requête SQL PostgreSQL `fraudlens` ; [src/mart/check_app_mart.py](../src/mart/check_app_mart.py) |
| **Catalogue léger automatisé** | `56` tables (`2 593 172` lignes indexées), `539` colonnes classées (`11` personnelles, `16` pseudonymisées, `512` non personnelles) | `python -m src.governance.catalog` ; tables `catalog_tables` / `catalog_columns` ; [docs/catalog.md](catalog.md) |

---

### 1.2 Comparaison des modèles ML (seed `42`, tri temporel, IC bootstrap 95 % sur 1 000 tirages)

> Source unique des métriques : base MLflow `sqlite:///mlflow.db` (expérience `fraudlens`, `python -m src.models.compare`, registre `fraudlens-detector` et `model_decisions` PostgreSQL).

#### Configuration complète (`13` variables, dont soldes et écarts de solde)

| Modèle | Bibliothèque | PR-AUC Val | PR-AUC Test `[IC 95 %]` | Rappel Test `[IC 95 %]` | Précision Test | Coût métier Test (unités monétaires) | Run ID MLflow |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **`xgboost` (`@production v3`)** | XGBoost `2.1.1` | **`1,0000`** | **`0,9832`** `[0,9569 ; 1,0000]` | **`0,9829`** `[0,9561 ; 1,0000]` | **`1,0000`** | **`0,00`** | `f819745c` |
| `gbt_mllib` | Spark MLlib `3.5.1` | `1,0000` | `0,9833` `[0,9544 ; 1,0000]` | `0,9829` `[0,9534 ; 1,0000]` | `1,0000` | `0,00` | `c919b6b7` |
| `hist_gbt_sklearn` (ex-`gbt`) | scikit-learn `1.5.2` | `1,0000` | `0,9831` `[0,9566 ; 1,0000]` | `0,9829` `[0,9561 ; 1,0000]` | `0,9746` | `30,00` | `11c6c0c4` |
| `logreg_mllib` | Spark MLlib `3.5.1` | `0,9986` | `0,9731` `[0,9396 ; 0,9986]` | `0,9744` `[0,9398 ; 1,0000]` | `0,9661` | `10 000 040,00` | `c1413ff1` |
| `ann` (`FraudMLP`) | PyTorch `2.5.1` | `0,9712` | `0,9556` `[0,9230 ; 0,9831]` | `0,8889` `[0,8290 ; 0,9455]` | `0,9204` | `10 819 310,26` | `fb6d0585` |
| `logreg` | scikit-learn `1.5.2` | `0,9673` | `0,9770` `[0,9533 ; 0,9932]` | `0,8291` `[0,7541 ; 0,8947]` | `0,9700` | `12 043 609,45` | `524ee3dc` |
| `pca` (anomalies) | scikit-learn `1.5.2` | `0,3664` | `0,3684` `[0,2822 ; 0,4621]` | `0,1453` `[0,0869 ; 0,2117]` | `0,9444` | `69 711 844,31` | `4c7a3e54` |
| `iforest` | scikit-learn `1.5.2` | `0,0862` | `0,2346` `[0,1773 ; 0,3293]` | `0,0342` `[0,0082 ; 0,0726]` | `0,3636` | `152 590 352,76` | `b66604e4` |

> **Sélection automatique de production** (`python -m src.models.select_production`, table `model_decisions` `decision_id=1..2`) : `xgboost v3` (`f819745c`) a été promu face à `gbt_mllib` et `hist_gbt_sklearn` (tous trois à `PR-AUC val = 1,0000`) grâce au départage : `val_fp = 1` (vs `5` pour `hist_gbt_sklearn`), inférence `65,38 ms`, explicabilité **TreeSHAP exacte** (`pred_contribs=True`). Seuils actifs dans `model_settings` (`version=2`) : seuil bas `0,00040304`, seuil haut `0,80052622`.

#### Règle métier simple de référence (baseline sur Test `step > 550`, `9 830` tx, `117` fraudes)

> Source : `python -m src.models.honest_test` ([src/models/honest_test.py](../src/models/honest_test.py)) et vérification directe sur `lakehouse/silver/transactions` (`step > 550`).

| Baseline / Modèle | Définition exacte | Précision Test | Rappel Test | F1 Test | TN / FP / FN / TP | Coût métier Test (unités monétaires) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **`xgboost` (`complet`, `13` vars)** | Modèle supervisé `@production v3` (seuil val `0,000403`) | `1,0000` | `0,9829` | `0,9914` | `9713 / 0 / 2 / 115` | `0,00` |
| **Règle simple exacte (`amount > 0`)** | `type IN {'TRANSFER', 'CASH_OUT'} ET amount == oldbalanceOrg ET amount > 0` | **`1,0000`** | **`0,9402` (`94,0 %`)** | `0,9692` | `9713 / 0 / 7 / 110` | `50 000 000,00` |
| **Variante sans `amount > 0`** | `type IN {'TRANSFER', 'CASH_OUT'} ET amount == oldbalanceOrg` (`honest_test.py`) | **`1,0000`** | **`0,9573` (`95,7 %`)** | `0,9782` | `9713 / 0 / 5 / 112` | `50 000 000,00` |

> **Explication de l'écart (`94,0 %` vs `95,7 %`)** : la variante sans `amount > 0` est biaisée par **deux fraudes `CASH_OUT` de montant nul** (`transaction_id=308426, step=554` et `transaction_id=310273, step=586`, où `amount=0,0` et `oldbalanceOrg=0,0`) qui valident artificiellement `amount == oldbalanceOrg` sans vider de solde positif (`cost_um` inchangé car leur montant vaut `0,0`).

#### Études d'ablation `A1` (`9` variables sans soldes/écarts) et `A2` (`8` variables, sans `dest_balance_zero`)

| Modèle & Configuration | PR-AUC Val | PR-AUC Test `[IC 95 %]` | Rappel Test `[IC 95 %]` | Précision Test | Coût métier Test (unités monétaires) | Run ID MLflow |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `xgboost` **A1** (`9` vars, ex-`v2`) | `0,7969` | **`0,8034`** `[0,7393 ; 0,8679]` | `0,6325` `[0,5517 ; 0,7236]` | `0,9487` | `14 841 008,54` | `9a077e61` |
| `ann` **A1** | `0,7649` | `0,8054` `[0,7434 ; 0,8657]` | `0,5983` `[0,5128 ; 0,6881]` | `0,9859` | `21 726 375,52` | `b111ce6e` |
| `gbt_mllib` **A1** (MLlib) | `0,7718` | `0,7969` `[0,7188 ; 0,8596]` | `0,6154` `[0,5294 ; 0,6960]` | `1,0000` | `21 946 449,94` | `8e1638c9` |
| `hist_gbt_sklearn` **A1** | `0,7928` | `0,7968` `[0,7291 ; 0,8639]` | `0,5897` `[0,5043 ; 0,6823]` | `0,9857` | `21 978 755,80` | `feb1f045` |
| `logreg` **A1** | `0,7323` | `0,7235` `[0,6479 ; 0,8050]` | `0,5726` `[0,4872 ; 0,6638]` | `0,8933` | `26 275 926,47` | `a582ea19` |
| `logreg_mllib` **A1** (MLlib) | `0,7318` | `0,7042` `[0,6111 ; 0,7816]` | `0,5812` `[0,4942 ; 0,6667]` | `0,8947` | `23 512 901,12` | `514022bd` |
| `iforest` **A1** | `0,2164` | `0,2856` `[0,2142 ; 0,3751]` | `0,0855` `[0,0410 ; 0,1404]` | `1,0000` | `102 963 720,92` | `ecff11b5` |
| `pca` **A1** | `0,0397` | `0,1351` `[0,0942 ; 0,1879]` | `0,5470` `[0,4600 ; 0,6422]` | `0,2388` | `73 538 945,49` | `6791667f` |
| `xgboost` **A2** (`8` vars) | `0,3029` | `0,3806` `[0,2879 ; 0,4728]` | `0,0684` `[0,0268 ; 0,1165]` | `1,0000` | `125 027 592,20` | `8962efda` |
| `retrain` Challenger A1 (`<=450`, `v7`) vs Champion (`<=400`, `v2`) | `v2` vs `v7` | `0,8034` vs `0,8104` | `0,6325` vs `0,6667` | `0,9487` vs `0,9398` | `14 841 008,54` vs `12 427 476,04` | `429bb749` (`batch_runs` `run_id=38`, décision : `garder le champion` sans `--promote`) |

---

### 1.3 Latence, débit et capacité de la voie rapide (Streaming, Debezium, Batch)

> Ne pas qualifier de « temps réel strict » : les micro-lots Spark/Delta introduisent une latence mesurée de quelques secondes à quelques dizaines de secondes.

| Scénario mesuré | Condition / Profils | Débit envoyé | Débit traité / capacité | `explain_ms` / `pg_ms` / `delta_commit` moy. | Latence alerte `p50` / `p95` / `max` | Source |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **Test A (régime normal)** `3 000` tx à `20 msg/s` | `base` + `scoring` hôte (`@staging-a1`) | `18,1 msg/s` | `17,67 tx/s` | `361,1 ms` / `51,8 ms` / `13 807,2 ms` | `13,768 s` / `29,053 s` / `31,777 s` (`12` alertes) | [scoring_job.py](../src/streaming/scoring_job.py) & `check_scores` (Partie 1) |
| **Test B (rafale)** `9 830` tx à `200 msg/s` | `base` + `scoring` hôte (`@staging-a1`) | `150,1 msg/s` | **`75,56 tx/s` (capacité max mesurée)** | `2 078,5 ms` / `144,3 ms` / `15 659,2 ms` (`total 21 682 ms/lot`) | `53,433 s` / `67,833 s` / `69,663 s` (`78` alertes ; Delta `p50=45,386 s`) | `check_scores` Partie 1 (`0` doublon, écart batch `0,000e+00`) |
| **Test A après correctif IPv4 `127.0.0.1`** `3 000` tx | **Profil `base` seul** (`@production v3`, CPU `55,03 %`) | `20 msg/s` | `18,32 tx/s` lot (`11,64 tx/s` soutenu) | `10,38 ms` / `109,09 ms` / — | `6,17 s` / `26,48 s` / `26,84 s` | `pipeline_metrics` post-Étape C |
| **Test A après correctif IPv4 `127.0.0.1`** `3 000` tx | **Tous profils actifs** (`@production v3`, CPU `74,09 %`) | `20 msg/s` | `18,98 tx/s` lot (`10,84 tx/s` soutenu) | `14,70 ms` / `231,89 ms` / — | `27,13 s` / `32,75 s` / `48,03 s` | `pipeline_metrics` post-Étape C |
| **Mode rafale `200 msg/s` sous `tous profils`** | Tous profils actifs | — | **Non mesuré** | — | — | Aucune exécution réalisée dans cette configuration |
| **Exécution `demo.ps1` (`500` tx, `@production v3`)** | Micro-services complets (`base`, `cdc`, `bi`, `app`, `streaming`) | `14,7 msg/s` | `pipeline_metrics` moy. `14,31 tx/s` (`max 29,88`) | `784,16 ms` / `627,80 ms` | `p50=25,803 s` / `p95=37,324 s` / `max=38,595 s` (`durée demo.ps1 = 257,9 s`) | Sortie `demo.ps1` + `check_scores` + table `pipeline_metrics` (`30` lots) |
| **Inférence unitaire XGBoost** (`1 000` tx) | Hors Spark/Kafka | — | — | — | `p50 = 0,7577 ms/tx`, `p95 = 1,0186 ms/tx` | [src/models/honest_test.py](../src/models/honest_test.py) |
| **CDC Debezium continu (`--interval 5`, 5 essais)** | PostgreSQL WAL -> Bronze CDC -> Mart Delta | — | — | — | Bronze CDC : `p50 = 9,191 s` (`max 17,431 s`) ; Mart Delta : `p50 = 69,175 s` (`max 124,165 s`) | Essais `alert_id=2,3,5,6,7` via `POST /alerts/{id}/take` |

---

### 1.4 Dérive (Evidently), orchestration Airflow et passage à l'échelle `6,36 M`

| Domaine | Résultat mesuré | Source |
| :--- | :--- | :--- |
| **Dérive Evidently (`drift_reports` `id=4`)** | Réf. `step <= 400` (`289 352` lignes) vs courant `step >= 551` (`9 830` lignes) : **`1 / 13` variables en dérive** (`drifted_share = 7,69 %`, `hour_of_day` Wasserstein `0,1119 > 0,1`), `dataset_drift = False`, `score_drift = False` (`p = 0,0580`), **dérive de prévalence `0,0771 %` → `1,1902 %` (`15,4x`)** | `python -m src.monitoring.drift_report` ; table PostgreSQL `drift_reports` ; MLflow run `24f9de02` |
| **DAG Airflow (`fraudlens_batch`, 12 tâches)** | Validé par deux `airflow dags test` complets en conteneur Docker : `20m 12s` (`2026-12-11`) et `14m 56s` (`2026-12-12`, idempotent) | [dags/fraudlens_batch.py](../dags/fraudlens_batch.py) ; [docs/conformite_cahier.md](conformite_cahier.md) |
| **Réconciliation Lambda (`run_batch.py`)** | `scores_reconciled = 318 131` lignes (`les deux = 500`, `batch seul = 317 631`, `écart max = 0,000e+00`) après recadrage `@production v3` | `batch_runs` (`run_id=40..44`) ; `python -m src.batch.check_batch` |
| **Échelle PaySim complet (`6 362 620` lignes, `lakehouse_full/`)** | Producteur Kafka `--rate 0` : **`6 362 620` msg (`0` rejeté) en `581,65 s` (`10 939,0 msg/s`)** ; **Bronze Delta** : **`6 362 620` lignes (`8 213` fraudes, `340,7 Mo`) en `268,14 s` (`23 728,7 lignes/s`)** ; **Silver hybride (`--gx-sample-size 10000`)** arrêtée au timeout `900,0 s` (`Stage 51` `WriteIntoDelta`, `2,42 GiB` libres sur `C:`) | Exécution contrôlée ÉTAPE F ; [docs/conformite_cahier.md](conformite_cahier.md) |
| **Test hors-échantillon PaySim COMPLET (`step > 550`)** | **`196 601` transactions (`2 148` fraudes, `1,0926 %`)**, zéro entraînement (modèles entraînés sur l'échantillon `step <= 400`, seuils sur `401..550`) : `xgboost @production v3` **`PR-AUC = 0,9954` `[0,9923 ; 0,9981]`**, rappel **`0,9953`**, précision **`1,0000`**, `TN=194 453 / FP=0 / FN=10 / TP=2 138`, coût **`0,00`** ; `xgboost v2 A1` `0,7861` (`-0,0173` vs échantillon, coût `192,99 M`) ; `logreg_mllib` `0,9894` (`87 FP`, coût `46,48 M`) ; règle simple exacte `0,9696` (`66 FN`, coût `547,72 M`) | `python -m src.models.eval_full_test` ; MLflow run `85732ae3` (`full_test_eval`) ; [docs/resultats_full_test.md](resultats_full_test.md) |
| **Tests automatisés (`pytest`)** | **`121 passed / 121`** en `1 051,11 s` (`17 min 31 s`), `0` échec, `0` ignoré (base isolée `fraudlens_test`, `C:` `22,66 → 22,57 Go`) ; audit dépôt `check_repo.ps1` `9/9 [OK]` | `pytest -c pytest.ini --rootdir=. --durations=10` & `scripts/check_repo.ps1` (H3) |
| **Calibration `scrypt` (`SCRYPT_N=16384, r=8, p=1`)** | **`203,3 ms` médiane** (`203,9 ms` moyenne) — dans la cible `150–300 ms` | Mesure CPU hôte (`hashlib.scrypt`) ; [docs/securite.md](securite.md) |
| **Benchmark HTTP API (`20` users x `60 s`, `fraudlens_bench`)** | **Avant (`PG_USE_POOL=0`, `limit=200`)** : `11,91 req/s`, `p50=1 578,06 ms`, `p95=2 727,46 ms`, `0 %` erreur. **Après (`psycopg_pool`, `limit=50`, index `020`)** : **`18,94 req/s` (`+59 %`)**, `p50=1 011,57 ms`, **`p95=1 407,99 ms`**, `0 %` erreur (`> 300 ms` car 1 worker uvicorn + 4 requêtes PG synchrone/appel) | `python -m scripts.bench_api --users 20 --duration 60` ; [docs/securite.md](securite.md) |

---

### 1.5 Écarts notables entre test de l'échantillon (`117` fraudes) et PaySim COMPLET (`2 148` fraudes, `step > 550`)

1. **`xgboost @production v3` (13 variables)** : `PR-AUC` passe de `0,9832` → **`0,9954`** (`+0,0122`), rappel de `0,9829` → **`0,9953`** (`0` faux positif sur `194 453` transactions légitimes). Les `10` faux négatifs (`CASH_OUT`) ont tous `amount = 0,0`, donc un **coût financier manqué de `0,00` unités monétaires**. Sur `TRANSFER`, le modèle atteint `1 074 / 1 074` (`Rappel = 1,0000`, `PR-AUC = 1,0000`).
2. **`xgboost archivé v2` sans variables de solde (`A1`, 9 variables)** : **`PR-AUC` recule de `-0,0173`** (`0,8034` → **`0,7861`** `[0,7690 ; 0,8007]`, bien que contenu dans l'IC large de l'échantillon `[0,7393 ; 0,8679]`). Le modèle accumule `705` faux négatifs et `38` faux positifs (**`192 991 178,74` unités monétaires** manquées) ; par type d'opération, `TRANSFER` reste solide (`PR-AUC = 1,0000`, rappel `0,9590`), mais `CASH_OUT` chute à **`PR-AUC = 0,5179` et rappel `0,3845`** (`661 FN`).
3. **`logreg_mllib` (`13` variables)** : `PR-AUC` passe de `0,9731` → **`0,9894`** (`+0,0164`), rappel `0,9907` (`20 FN`), mais génère **`87 FP`** sur `CASH_OUT` (précision `0,9607`, coût `46 475 680,66` unités monétaires sur `TRANSFER`).
4. **Règle simple exacte vs XGBoost** : la règle (`TRANSFER/CASH_OUT`, `amount == oldbalanceOrg > 0`) passe de `0,9402` → `0,9693` de rappel (`0 FP`), mais manque **`56` gros `TRANSFER`** où `oldbalanceOrg` dépasse le plafond PaySim de `10 M` sans vider le compte, soit **`547 715 300,13` unités monétaires manquées** (contre `0,00` pour XGBoost `@production`).

---

## 2. Liste « À NE PAS affirmer » (intégrité scientifique)

1. **NE PAS affirmer que les scores (y compris sur `196 601` tx) prouvent la généralisation en production bancaire réelle** : PaySim reste un simulateur (`Lopez-Rojas et al., 2016`), et les étiquettes tardives en couche batch sont simulées (`isFraud`).
2. **NE PAS affirmer que la règle simple suffit sur `PaySim` complet** : si la règle (`type IN {TRANSFER, CASH_OUT}`, `amount == oldbalanceOrg > 0`) atteint `96,93 %` de rappel sur `step > 550` (`94,02 %` sur l'échantillon ; `97,39 %` / `95,73 %` sans `> 0`), elle laisse échapper `56` transferts plafonnés soit **`547,72 M` unités monétaires** vs **`0,00`** pour `xgboost @production`. En ablation `A1` (`9` variables sans soldes), le gain ML est décisif mais `CASH_OUT` reste à `0,3845` de rappel sur le jeu complet.
3. **NE PAS affirmer que l'entraînement ou le Lakehouse Silver/Gold ont tourné sur les `6 362 620` lignes** : l'entraînement (`step <= 400`), la validation (`401..550`) et le Lakehouse actif (`features`, `batch_scores`, `mart`) portent sur l'échantillon stratifié de `318 131` lignes (`lakehouse_full/` s'est arrêté en Silver au timeout `900 s`). Seule l'évaluation finale hors-échantillon `step > 550` ([eval_full_test.py](../src/models/eval_full_test.py)) a scoré toutes les **`196 601`** lignes de test du CSV complet (sans réentraînement).
4. **NE PAS affirmer que Apache Superset ou OpenMetadata sont déployés** : Superset est remplacé par la page BI intégrée Streamlit + Grafana (`6/6` panneaux vérifiés sous le rôle lecture seule `fraudlens_grafana`), et OpenMetadata par un catalogue léger (`catalog_tables`/`catalog_columns` + `docs/catalog.md`).
5. **NE PAS qualifier la voie rapide de « temps réel strict » (< 100 ms)** : la latence mesurée bout-en-bout jusqu'à l'alerte est de **`6,17 s` à `27,13 s` en médiane** en régime normal (`20 msg/s`) et `53,43 s` en rafale (`200 msg/s`), bornée principalement par le commit Delta local.
6. **NE PAS affirmer qu'un test en rafale `200 msg/s` a été re-mesuré avec tous les profils Docker actifs** : la comparaison `base` seule vs `tous profils` a été mesurée uniquement en régime normal (`Test A`, `20 msg/s`).
7. **NE PAS affirmer que l'immuabilité PostgreSQL protège contre un administrateur propriétaire de la base** : le déclencheur sur `alert_events` / `escalation_events` / `model_decisions` / `governance_events` bloque les mutations applicatives, mais pas un `TRUNCATE` ou `DROP TRIGGER` du propriétaire (documenté dans `README.md`).
