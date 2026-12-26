# Guide & Plan de Déploiement Cloud — FraudLens (Phase 3)

> Ce document décrit le plan exact de déploiement (à exécuter uniquement après autorisation en Phase 4) ainsi que le scénario de démonstration reproductible pour le professeur.

---

## 1. Modifications minimales nécessaires pour la production Cloud (aucune touche au modèle ML)

1. **Ajout d'un service `caddy` dans un fichier dédié `docker-compose.cloud.yml` (override non destructif)** :
   - Ne modifie pas `docker-compose.yml` local.
   - Expose uniquement `80:80` et `443:443` via Caddy (`Caddyfile` avec `reverse_proxy` vers `ui:8501`, `api:8000`, `grafana:3000`, `airflow-webserver:8080`).
   - Retire les expositions `127.0.0.1:...` inutiles ou garde le pare-feu UFW fermé sur tout sauf `22`, `80`, `443`.
2. **Variables d'environnement cloud (`.env` sur le serveur, jamais commité)** :
   - `FRAUDLENS_UI_ORIGIN=https://<domaine>`
   - `GRAFANA_URL=https://<domaine>/grafana`
   - `AIRFLOW_WEBSERVER_URL=https://<domaine>/airflow`
   - `GF_SERVER_ROOT_URL=https://<domaine>/grafana/` et `GF_SERVER_SERVE_FROM_SUB_PATH=true`
   - `AIRFLOW__WEBSERVER__BASE_URL=https://<domaine>/airflow`
   - `API_ENABLE_DOCS=1` (si Swagger `/api/docs` doit être consultable par le professeur)
   - Rotation de tous les secrets (`JWT_SECRET`, `HMAC_SECRET_KEY`, `ERASURE_HMAC_KEY`, mots de passe PG/Grafana/Airflow).

---

## 2. Procédure de déploiement (Phase 5 après accord)

1. **Provisionner la VM Ubuntu 24.04 (`4–8 vCPU`, `16 Go RAM`, `80+ Go SSD`)** et configurer le pare-feu (`ufw allow OpenSSH; ufw allow 80; ufw allow 443; ufw enable`).
2. **Installer Docker Engine + Docker Compose v2** sur la VM.
3. **Cloner le dépôt** (sans `.env`, sans `data/raw/paysim.csv`).
4. **Transférer les données persistantes de façon chiffrée (`scp` / `rsync -avz`)** :
   - Sauvegarde PostgreSQL (`pg_dump -Fc fraudlens > fraudlens.dump`) → restaurée dans `fraudlens-postgres` (`pg_restore`).
   - `lakehouse/`, `mlflow.db`, `mlruns/`, `data/raw/sample_paysim.csv`.
5. **Créer `.env` sur le serveur** avec des secrets générés aléatoirement (`openssl rand -hex 32`).
6. **Construire et démarrer les profils** :
   ```bash
   docker compose -f docker-compose.yml -f docker-compose.cloud.yml --profile all up -d --build
   ```
7. **Vérifier les healthchecks** (`docker compose ps`, `curl -sf https://<domaine>/api/health/ready`).

---

## 3. Commandes d'exploitation (Démarrage, Arrêt, Sauvegarde)

- **Démarrer / mettre à jour** : `docker compose -f docker-compose.yml -f docker-compose.cloud.yml --profile all up -d`
- **Arrêter proprement (sans perte de données)** : `docker compose -f docker-compose.yml -f docker-compose.cloud.yml --profile all stop` *(jamais `down -v`)*
- **Sauvegarde quotidienne PostgreSQL** : `docker compose exec -T postgres pg_dump -U "$POSTGRES_USER" -Fc "$POSTGRES_DB" > backup/fraudlens_$(date +%F).dump`
- **Logs** : `docker compose logs -f api ui scoring`

---

## 4. Scénario de démonstration reproductible pour le professeur

Une fois l'URL publique `https://<domaine>` active :
1. **Connexion Analyste** : ouvrir `https://<domaine>/`, se connecter avec le compte analyste de démonstration (transmis par canal séparé).
2. **Consulter les alertes & explications TreeSHAP** : ouvrir *Mes alertes*, sélectionner une alerte, vérifier les 3 facteurs de risque et confirmer/rejeter une alerte.
3. **Explorer les transactions & tendances** : ouvrir *Explorer les transactions* (rechercher `318131` ou filtrer par `vérifier`) et *Tendances de fraude* (taux par type, précision/rappel).
4. **Tester le scoring en direct (Banc d'essai)** : ouvrir *Banc d'essai*, évaluer un scénario `TRANSFER` suspect → observer le score XGBoost v3, le badge de risque et les facteurs SHAP français.
5. **Supervision Administrateur & Grafana** : se connecter en administrateur → *Pilotage*, *État du système* (modèle `@production v3`), *Fraudes signalées*, puis cliquer sur **Ouvrir Grafana** (`https://<domaine>/grafana/`) et **Swagger API** (`https://<domaine>/api/docs`).
