# Étude comparative des modèles de détection de fraude — FraudLens

> **Source des chiffres :** exécution réelle de [`src/models/benchmark_study.py`](../src/models/benchmark_study.py) sur `lakehouse/gold/features` (`benchmark_results.json`, `xgb_hyperopt_trials.csv`, run MLflow `benchmark_5_models_xgb_opt`). Aucune métrique estimée ou inventée.

## 1. Protocole expérimental et jeu de données

- **Source :** `lakehouse/gold/features` (`318 131` transactions PaySim, `13` variables officielles `FEATURE_COLUMNS`, sans `isFraud` en entrée).
- **Découpage temporel strict (`split_by_step`) :**
  - **Entraînement (`step <= 400`) :** `289 352` transactions dont `223` fraudes (ratio `1 296,54` négatifs pour `1` fraude).
  - **Validation (`401 <= step <= 550`) :** `18 949` transactions dont `75` fraudes (calibrage des seuils et sélection des hyperparamètres).
  - **Test inédit (`step > 550`) :** `9 830` transactions dont `117` fraudes (`9 713` légitimes).
- **Gestion du déséquilibre :** pondération `class_weight` dans `GBTClassifier`, `scale_pos_weight` dans `XGBoost`, `pos_weight` dans `BCEWithLogitsLoss` (`ANN PyTorch`), `class_weight="balanced"` dans `PCA + LogisticRegression`, et calibration sur validation pour `Isolation Forest` (non supervisé).
- **Précision méthodologique :**
  - **Isolation Forest** est entraîné sans étiquette (`y_train` non utilisé lors du `.fit`), puis son score d'anomalie (`-decision_function`) est seuillé sur la validation.
  - **PCA** est une méthode de **réduction de dimensionnalité** (`StandardScaler` + `PCA` conservant `95 %` de la variance, soit `9` composantes), évaluée ici dans un pipeline complet `PCA + LogisticRegression(class_weight="balanced")`.

---

## 2. Résultats comparatifs sur le jeu de Test (`step > 550`)

| Rang | Modèle | Accuracy | Precision | Recall | F1-score | ROC-AUC | PR-AUC | Matrice (TN / FP / FN / TP) | FPR | FNR | Entraînement (s) | Inférence Test (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | ---: | ---: | ---: | ---: |
| 1 | **GBTClassifier (Spark MLlib)** | 0.9998 | 1.0000 | 0.9829 | 0.9914 | 0.9926 | 0.9833 | 9 713 / 0 / 2 / 115 | 0.0000 | 0.0171 | 63.83 s | 1 913.7 ms |
| 2 | **XGBoost (Optimisé)** | 0.9993 | 1.0000 | 0.9402 | 0.9692 | 0.9920 | 0.9833 | 9 713 / 0 / 7 / 110 | 0.0000 | 0.0598 | 6.80 s | 11.0 ms |
| 3 | **XGBoost (Référence)** | 0.9993 | 1.0000 | 0.9402 | 0.9692 | 0.9890 | 0.9832 | 9 713 / 0 / 7 / 110 | 0.0000 | 0.0598 | 3.63 s | 12.1 ms |
| 4 | **ANN (PyTorch MLP)** | 0.9985 | 0.9722 | 0.8974 | 0.9333 | 0.9882 | 0.9539 | 9 710 / 3 / 12 / 105 | 0.0003 | 0.1026 | 17.14 s | 4.1 ms |
| 5 | **PCA (9 comp.) + LogReg** | 0.9951 | 0.9157 | 0.6496 | 0.7600 | 0.9799 | 0.7721 | 9 706 / 7 / 41 / 76 | 0.0007 | 0.3504 | 2.45 s | 4.7 ms |
| 6 | **Isolation Forest (non sup.)** | 0.9831 | 0.2832 | 0.2735 | 0.2783 | 0.9056 | 0.1835 | 9 632 / 81 / 85 / 32 | 0.0083 | 0.7265 | 1.46 s | 124.0 ms |

### Meilleur modèle par critère

- **PR-AUC & ROC-AUC :** `GBTClassifier (Spark MLlib)` (`PR-AUC = 0.983338`, `ROC-AUC = 0.9926`), suivi à `0.000005` près par `XGBoost (Optimisé)` (`PR-AUC = 0.983333`, `ROC-AUC = 0.9920`).
- **Precision & FPR (zéro fausse alerte) :** ex aequo `GBTClassifier`, `XGBoost (Optimisé)` et `XGBoost (Référence)` (`Precision = 1.0000`, `FP = 0`).
- **Recall & F1-score (au seuil F1 optimal validation) :** `GBTClassifier` (`Recall = 0.9829`, `F1 = 0.9914`), devant `XGBoost` (`Recall = 0.9402`, `F1 = 0.9692`).
- **Temps d'entraînement :** `Isolation Forest` (`1.46 s`), puis `PCA + LogReg` (`2.45 s`), puis `XGBoost (Référence)` (`3.63 s`) et `XGBoost (Optimisé)` (`6.80 s`) — contre `63.83 s` pour `GBTClassifier`.
- **Temps d'inférence (9 830 transactions) :** `ANN (PyTorch MLP)` (`4.1 ms`), `PCA + LogReg` (`4.7 ms`), `XGBoost (Optimisé)` (`11.0 ms` soit `1.11 ms / 1 000 tx`), contre `1 913.7 ms` pour `GBTClassifier` (**~175× plus lent** à cause du moteur Spark/JVM).

---

## 3. Optimisation de XGBoost

- **Méthode :** `RandomizedSearch` (`ParameterSampler`, `16` essais) entraînée sur `step <= 400`, sélectionnée sur `PR-AUC` de validation (`401 <= step <= 550`).
- **8 hyperparamètres explorés et meilleure configuration retenue :**
  - `n_estimators = 350`
  - `max_depth = 3`
  - `learning_rate = 0.05`
  - `subsample = 0.75`
  - `colsample_bytree = 0.85`
  - `scale_pos_weight = 648.27` (soit `0.5 × (n_neg / n_pos)`)
  - `reg_alpha = 0.1`
  - `reg_lambda = 0.5`
- **Seuils de décision calibrés sur validation :**
  - Seuil maximisant F1 sur validation : `0.999984` (`Precision = 1.0000`, `Recall = 0.9402`, `0` faux positif sur test).
  - Seuil à précision `>= 90 %` sur validation : `0.000173` (permet d'augmenter le rappel opérationnel vers la détection quasi complète au prix de quelques alertes « à vérifier » supplémentaires).
- **Artefact sauvegardé :** `lakehouse/gold/model_benchmark/xgboost_optimized.json`.

---

## 4. Avantages, limites et justification du choix final de XGBoost

| Approche | Avantages clés | Limites constatées |
| :--- | :--- | :--- |
| **XGBoost** | Quasi-ex-aequo en PR-AUC (`0.9833`), zéro faux positif au seuil strict, inférence `11 ms` (`175×` plus rapide que Spark MLlib), **TreeSHAP exact natif (`pred_contribs=True`)** sans surcoût | Nécessite une calibration soignée de `scale_pos_weight` et des seuils sur données déséquilibrées |
| **GBTClassifier (Spark MLlib)** | Meilleur F1 (`0.9914`) et Recall (`0.9829`) au seuil F1, entraînement distribué natif sur Spark | Entraînement long (`63.83 s`), inférence lente (`1 913.7 ms`) inadaptée au scoring temps réel à faible latence, pas de TreeSHAP natif |
| **ANN (PyTorch MLP)** | Inférence très rapide (`4.1 ms`), bonne capacité non linéaire (`PR-AUC = 0.9539`) | Plus sensible au réglage et moins performant que les arbres sur données tabulaires (`12` fraudes manquées), explicabilité moins directe |
| **PCA + LogReg** | Très rapide (`2.45 s`), compact (`9` composantes pour `95 %` de variance) | La projection linéaire perd la finesse non linéaire des ratios de solde (`Recall = 0.6496`, `41` fraudes manquées) |
| **Isolation Forest** | Ne requiert aucune étiquette à l'entraînement | Inadapté seul comme classificateur opérationnel (`Precision = 0.2832`, `81` faux positifs pour `32` fraudes détectées) |

### Pourquoi retenir XGBoost pour FraudLens

1. **Performance quasi-maximale :** `PR-AUC = 0.983333` (à `0.000005` de `GBTClassifier`) et `ROC-AUC = 0.9920`.
2. **Contrainte temps réel / voie rapide :** `10.95 ms` pour `9 830` transactions (`~1.1 ms` pour `1 000` transactions) sans surcoût JVM par micro-lot, contre `1.91 s` pour `GBTClassifier`.
3. **Explicabilité TreeSHAP exacte :** `Booster.predict(pred_contribs=True)` fournit en quelques millisecondes les `3` facteurs de risque exacts exigés par les analystes (`orig_emptied`, `orig_balance_error`, `amount_to_balance_ratio`, `amount`, `dest_balance_error`), vérifiés additivement sans dépendance externe `shap`.
4. **Compromis opérationnel modulable :** grâce aux deux seuils stockés dans `model_settings` (*vérifier* vs *bloquer simulé*), FraudLens adapte le volume d'alertes à la capacité humaine de l'équipe.

---

## 5. Graphiques comparatifs générés (`docs/figures/benchmark/`)

1. `01_metrics_bar_chart.png` — Accuracy, Precision, Recall, F1-score
2. `02_roc_pr_auc_comparison.png` — ROC-AUC et PR-AUC
3. `03_roc_curves.png` — Courbes ROC comparatives
4. `04_pr_curves.png` — Courbes Precision-Recall comparatives
5. `05_confusion_matrices.png` — Matrices de confusion des 5 approches
6. `06_training_inference_time.png` — Temps d'entraînement et d'inférence
7. `07_fpr_fnr_comparison.png` — Taux de faux positifs (FPR) et faux négatifs (FNR)
8. `08_global_ranking.png` — Classement global pondéré
9. `09_feature_importance.png` — Importance des variables (`XGBoost` vs `GBTClassifier`)
10. `10_xgboost_shap_summary_and_importance.png` — **SHAP Summary Plot** et **SHAP Feature Importance** (`XGBoost`)

> **Note Power BI / Restitution :** Power BI Desktop n'est pas intégré à la stack Docker (qui utilise Grafana + la page BI intégrée à Streamlit sur PostgreSQL `mart`). Toutefois, les résultats complets sont exportés au format standard `lakehouse/gold/model_benchmark/benchmark_results.csv` (et `xgb_hyperopt_trials.csv`) pour toute exploitation directe dans Power BI, et intégrés en direct dans l'interface administrateur FraudLens (*Modèle & ML → Comparaison des modèles*, endpoint `GET /admin/models/benchmark`).

---

## 6. Synthèse prête pour le rapport PFE et la soutenance

> **Encadré rapport PFE :** Sur le jeu de test temporel inédit (`9 830` transactions, `117` fraudes, déséquilibre `1 : 1 297`), l'étude comparative des cinq familles d'algorithmes montre que les méthodes ensemblistes par gradient boosting dominent nettement les approches linéaires (`PCA + LogisticRegression`, `PR-AUC = 0.7721`), neuronales (`ANN PyTorch`, `PR-AUC = 0.9539`) et non supervisées (`Isolation Forest`, `PR-AUC = 0.1835`). Si `GBTClassifier` (Spark MLlib) atteint le meilleur F1-score (`0.9914`) au seuil de validation, **XGBoost optimisé** obtient un `PR-AUC` pratiquement identique (`0.983333` contre `0.983338`) tout en offrant une inférence **`175` fois plus rapide** (`10.95 ms` contre `1 913.7 ms`) et une **explicabilité TreeSHAP exacte native**. XGBoost constitue ainsi le compromis industriel optimal pour le scoring en streaming de FraudLens, tandis que `GBTClassifier` reste pertinent pour le réentraînement distribué en couche batch.
