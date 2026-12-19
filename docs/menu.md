# Carte du menu et des pages — FraudLens (`st.navigation`)

L'interface Streamlit (`http://127.0.0.1:8501`) utilise `st.navigation` avec des **sections** dédiées par rôle, un `url_path` stable par page, des icônes Material et des indicateurs centralisés dans [metrics.py](../src/ui/metrics.py).

---

## 1. Espace Analyste (`4` sections, `9` pages)

| Section | Page | URL | Contenu et actions |
| :--- | :--- | :--- | :--- |
| **FRAUDE** | **Mes alertes** *(accueil)* | `/mes-alertes` | File paginée (`À prendre` / `En cours`, rafraîchissement auto `5 s`), 3 indicateurs, détail avec 3 facteurs TreeSHAP, prise en charge, confirmation (notification admin) ou rejet motivé. |
| **FRAUDE** | **Mes signalements** | `/mes-signalements` | Liste des alertes signalées à l'administrateur, statut et décision finale. |
| **FRAUDE** | **Mon historique** | `/mon-historique` | Historique personnel des alertes confirmées ou rejetées. |
| **TRANSACTIONS** | **Explorer les transactions** | `/explorer-transactions` | Filtres (période, type, décision, montant, recherche), tableau paginé avec badge de risque et explication au clic. |
| **TRANSACTIONS** | **Tendances de fraude** | `/tendances-fraude` | Analyse détaillée : 4 indicateurs, taux de fraude par type d'opération et évolution horaire. |
| **MODÈLE** | **Comprendre le modèle** | `/comprendre-modele` | Fiche en lecture seule : `@production` (`xgboost v3`), 13 variables, métriques, importance TreeSHAP globale et exemple d'explication. |
| **MODÈLE** | **Banc d'essai** | `/banc-dessai` | Simulation sur 6 scénarios prédéfinis modifiables (`POST /analyst/models/try`) sans aucune écriture en base ni Delta. |
| **MON ESPACE** | **Mon activité** | `/mon-activite` | Chiffres personnels (`Mes alertes traitées`, `Mon taux de confirmation`, `Mon délai moyen`) et graphique de décisions par jour. |
| **MON ESPACE** | **Mon compte** | `/mon-compte` | Informations du compte, changement de mot de passe (`12` car. min.) et déconnexion avec révocation JWT. |

---

## 2. Espace Administrateur (`6` sections, `16` pages)

| Section | Page | URL | Contenu et actions |
| :--- | :--- | :--- | :--- |
| **SUPERVISION** | **Pilotage** *(accueil)* | `/pilotage` | Synthèse globale (`6` indicateurs en `2x3`), taux par type, volume quotidien des alertes et charge de l'équipe. |
| **SUPERVISION** | **État du système** | `/etat-systeme` | Santé des micro-services, débit voie rapide, disque libre, liens Grafana/Airflow et `batch_runs` récents. |
| **SUPERVISION** | **Modèle et dérive** | `/modele-derive` | Fiche `@production` (`xgboost v3`) en lecture seule, rapports Evidently (`drift_reports`) et courbe précision/rappel (`étiquettes simulées`). |
| **FRAUDE** | **Fraudes signalées** *(badge `(N)`)* | `/fraudes-signalees` | Signalements non lus (`N` mis en cache `10 s`), prise en charge et clôture avec décision motivée. |
| **FRAUDE** | **Toutes les alertes** | `/toutes-les-alertes` | Vue globale paginée, filtres par statut/décision et réaffectation à un analyste actif. |
| **FRAUDE** | **Seuils opérationnels** | `/seuils-operationnels` | Seuils actifs (`model_settings`), simulateur de capacité équipe et application avec motif obligatoire (réauthentification). |
| **TRANSACTIONS** | **Explorer les transactions** | `/admin-explorer-transactions` | Vue partagée d'exploration et d'explication des transactions scorées. |
| **TRANSACTIONS** | **Tendances de fraude** | `/admin-tendances-fraude` | Vue partagée d'analyse détaillée des taux de fraude par type et par heure. |
| **TRANSACTIONS** | **Gestion des données** | `/admin-gestion-donnees` | Page d'attente réservée à l'administrateur (*Fonctionnalité à venir*). |
| **ÉQUIPE** | **Utilisateurs** | `/utilisateurs` | Table unifiée des comptes, création d'analyste, activation/désactivation et réinitialisation de mot de passe (réauthentification). |
| **ÉQUIPE** | **Demandes d'inscription** *(badge `(N)`)* | `/demandes-inscription` | Demandes en attente (`N` mis en cache `10 s`), approbation au rôle `analyst` uniquement ou rejet motivé. |
| **ÉQUIPE** | **Activité de l'équipe** | `/activite-equipe` | Charge de travail et taux de confirmation comparatifs par analyste. |
| **GOUVERNANCE** | **Sécurité et journaux** | `/securite-journaux` | Comptes verrouillés, échecs de connexion, jetons révoqués et journal d'accès (`access_log`). |
| **GOUVERNANCE** | **Catalogue des données** | `/catalogue-donnees` | Inventaire des tables Delta et PostgreSQL, filtre de classification RGPD et rafraîchissement. |
| **GOUVERNANCE** | **Conformité RGPD** | `/conformite-rgpd` | Politique de rétention (`DRY-RUN`/`APPLY`), effacement pseudonymisé HMAC et registre `governance_events`. |
| **MON ESPACE** | **Mon compte** | `/admin-mon-compte` | Informations du compte, changement de mot de passe et déconnexion avec révocation JWT. |
