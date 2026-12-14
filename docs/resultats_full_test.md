# Évaluation Hors-Échantillon — PaySim COMPLET (`step > 550`)

> Généré automatiquement par [eval_full_test.py](../src/models/eval_full_test.py). Aucun entraînement exécuté ; toutes les valeurs monétaires sont exprimées en **unités monétaires**.

## 1. Protocole et garantie d'absence de fuite d'entraînement

- **Fichier source** : `data/raw/paysim.csv` (lecture Spark avec schéma explicite, aucune écriture Lakehouse).
- **Découpage** : période de test `step > 550` (`step 551..743`) : **`196,601`** transactions dont **`2,148`** fraudes (prévalence **`1.0926 %`**, contre `9,830` tx / `117` fraudes dans l'échantillon).
- **Pourquoi aucune ligne de ce jeu n'a servi à entraîner** : tous les modèles évalués (`xgboost @production v3`, `xgboost v2 A1` et `logreg_mllib`) ainsi que leurs seuils de décision ont été entraînés et calibrés **uniquement sur `step <= 550`** (entraînement `step <= 400` et validation `401 <= step <= 550`) de l'échantillon stratifié `paysim_sample.csv`. La fenêtre `step > 550` (`551..743`) est chronologiquement disjointe : **0 ligne sur 196,601** n'a été vue à l'entraînement ni au réglage des seuils (`9,830` lignes constituent le test de l'échantillon déjà connu, et **`186,771`** sont totalement inédites).
- **Run MLflow** : `full_test_eval` (ID `85732ae3100a4d24bb5b1ea47061b7a3`).

## 2. Résultats globaux sur PaySim COMPLET (`step > 550`)

| Modèle / Règle | Seuil (val échantillon) | PR-AUC `[IC 95 %]` | Rappel `[IC 95 %]` | Précision | F1 | TN / FP / FN / TP | Coût métier (unités monétaires) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | ---: |
| **XGBoost @production v3 (13 vars)** | `0.00040304` | **0,9954** `[0,9923 ; 0,9981]` | **0,9953** `[0,9922 ; 0,9981]` | 1,0000 | 0,9977 | `194 453 / 0 / 10 / 2 138` | 0,00 |
| **XGBoost archivé v2 sans soldes (A1, 9 vars)** | `0.98297232` | **0,7861** `[0,7690 ; 0,8007]` | **0,6718** `[0,6512 ; 0,6903]` | 0,9743 | 0,7953 | `194 415 / 38 / 705 / 1 443` | 192 991 178,74 |
| **Régression logistique Spark MLlib (13 vars)** | `0.66037394` | **0,9894** `[0,9855 ; 0,9937]` | **0,9907** `[0,9866 ; 0,9948]` | 0,9607 | 0,9755 | `194 366 / 87 / 20 / 2 128` | 46 475 680,66 |
| **Règle simple exacte (TRANSFER/CASH_OUT, amount == oldbalanceOrg > 0)** | Règle fixe | **0,9696** `[0,9616 ; 0,9768]` | **0,9693** `[0,9612 ; 0,9766]` | 1,0000 | 0,9844 | `194 453 / 0 / 66 / 2 082` | 547 715 300,13 |
| **Règle simple variante sans > 0 (TRANSFER/CASH_OUT, amount == oldbalanceOrg)** | Règle fixe | **0,9742** `[0,9668 ; 0,9810]` | **0,9739** `[0,9664 ; 0,9807]` | 1,0000 | 0,9868 | `194 453 / 0 / 56 / 2 092` | 547 715 300,13 |

## 3. Comparaison avec le test de l'échantillon (`9 830` tx, `117` fraudes)

| Modèle / Règle | PR-AUC Échant. → Complet (Δ) | Rappel Échant. → Complet (Δ) | Précision Échant. → Complet (Δ) | FP Échant. → Complet | FN Échant. → Complet | Coût Échant. → Complet (unités monétaires) |
| :--- | :---: | :---: | :---: | :---: | :---: | ---: |
| **XGBoost @production v3 (13 vars)** | `0.9832` → `0.9954` (`+0.0122`) | `0.9829` → `0.9953` (`+0.0124`) | `1.0000` → `1.0000` (`+0.0000`) | `0` → `0` | `2` → `10` | 0,00 → 0,00 |
| **XGBoost archivé v2 sans soldes (A1, 9 vars)** | `0.8034` → `0.7861` (`-0.0173`) | `0.6325` → `0.6718` (`+0.0393`) | `0.9487` → `0.9743` (`+0.0256`) | `4` → `38` | `43` → `705` | 14 841 008,54 → 192 991 178,74 |
| **Régression logistique Spark MLlib (13 vars)** | `0.9731` → `0.9894` (`+0.0164`) | `0.9744` → `0.9907` (`+0.0163`) | `0.9661` → `0.9607` (`-0.0054`) | `4` → `87` | `3` → `20` | 10 000 040,00 → 46 475 680,66 |
| **Règle simple exacte (TRANSFER/CASH_OUT, amount == oldbalanceOrg > 0)** | `0.9409` → `0.9696` (`+0.0287`) | `0.9402` → `0.9693` (`+0.0291`) | `1.0000` → `1.0000` (`+0.0000`) | `0` → `0` | `7` → `66` | 50 000 000,00 → 547 715 300,13 |

## 4. Résultats détaillés par type d'opération

### XGBoost @production v3 (13 vars)

| Type d'opération | Lignes | Fraudes | TP | FP | FN | Précision | Rappel | PR-AUC | Coût (unités monétaires) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| `CASH_IN` | 45,107 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `CASH_OUT` | 63,475 | 1,074 | 1,064 | 0 | 10 | 1,0000 | 0,9907 | 0,9909 | 0,00 |
| `DEBIT` | 1,549 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `PAYMENT` | 67,724 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `TRANSFER` | 18,746 | 1,074 | 1,074 | 0 | 0 | 1,0000 | 1,0000 | 1,0000 | 0,00 |

### XGBoost archivé v2 sans soldes (A1, 9 vars)

| Type d'opération | Lignes | Fraudes | TP | FP | FN | Précision | Rappel | PR-AUC | Coût (unités monétaires) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| `CASH_IN` | 45,107 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `CASH_OUT` | 63,475 | 1,074 | 413 | 38 | 661 | 0,9157 | 0,3845 | 0,5179 | 175 527 455,74 |
| `DEBIT` | 1,549 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `PAYMENT` | 67,724 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `TRANSFER` | 18,746 | 1,074 | 1,030 | 0 | 44 | 1,0000 | 0,9590 | 1,0000 | 17 463 723,00 |

### Régression logistique Spark MLlib (13 vars)

| Type d'opération | Lignes | Fraudes | TP | FP | FN | Précision | Rappel | PR-AUC | Coût (unités monétaires) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| `CASH_IN` | 45,107 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `CASH_OUT` | 63,475 | 1,074 | 1,064 | 87 | 10 | 0,9244 | 0,9907 | 0,9852 | 870,00 |
| `DEBIT` | 1,549 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `PAYMENT` | 67,724 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `TRANSFER` | 18,746 | 1,074 | 1,064 | 0 | 10 | 1,0000 | 0,9907 | 0,9912 | 46 474 810,66 |

### Règle simple exacte (TRANSFER/CASH_OUT, amount == oldbalanceOrg > 0)

| Type d'opération | Lignes | Fraudes | TP | FP | FN | Précision | Rappel | PR-AUC | Coût (unités monétaires) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| `CASH_IN` | 45,107 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `CASH_OUT` | 63,475 | 1,074 | 1,064 | 0 | 10 | 1,0000 | 0,9907 | 0,9908 | 0,00 |
| `DEBIT` | 1,549 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `PAYMENT` | 67,724 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `TRANSFER` | 18,746 | 1,074 | 1,018 | 0 | 56 | 1,0000 | 0,9479 | 0,9508 | 547 715 300,13 |

### Règle simple variante sans > 0 (TRANSFER/CASH_OUT, amount == oldbalanceOrg)

| Type d'opération | Lignes | Fraudes | TP | FP | FN | Précision | Rappel | PR-AUC | Coût (unités monétaires) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | ---: |
| `CASH_IN` | 45,107 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `CASH_OUT` | 63,475 | 1,074 | 1,074 | 0 | 0 | 1,0000 | 1,0000 | 1,0000 | 0,00 |
| `DEBIT` | 1,549 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `PAYMENT` | 67,724 | 0 | 0 | 0 | 0 | 1,0000 | - | - | 0,00 |
| `TRANSFER` | 18,746 | 1,074 | 1,018 | 0 | 56 | 1,0000 | 0,9479 | 0,9508 | 547 715 300,13 |

## 5. Zones de décision à 3 niveaux (`laisser_passer` / `verifier` / `bloquer`)

- **XGBoost @production v3 (13 vars)** (seuils `bas=0.00040304`, `haut=0.80052622`) : `laisser_passer` = 194,463 tx (10 fraudes, 98.91 %), `verifier` = 10 tx (10 fraudes, 0.01 %), `bloquer` = 2,128 tx (2,128 fraudes, 1.08 %)
- **XGBoost archivé v2 sans soldes (A1, 9 vars)** (seuils `bas=0.98297232`, `haut=0.99421668`) : `laisser_passer` = 195,120 tx (705 fraudes, 99.25 %), `verifier` = 278 tx (240 fraudes, 0.14 %), `bloquer` = 1,203 tx (1,203 fraudes, 0.61 %)
