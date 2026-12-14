# Sécurité, Contrôle d'Accès et Performance — FraudLens

Ce document consolide le modèle de menaces, les contrôles vérifiés par tests et commandes réelles, l'audit des vulnérabilités (`pip-audit`), les règles de gouvernance des comptes administrateurs, ainsi que les mesures de performance de l'API.

---

## 1. Acteurs et séparation des rôles

* **Acteurs humains** (les rôles historiques `supervisor` et `auditor` restent inutilisés) :
  * **`analyst`** : traite ses propres alertes ou les alertes non attribuées, soumet des signalements, consulte ses statistiques et son historique personnels, gère son mot de passe et révoque sa session.
  * **`admin`** : supervise l'ensemble des alertes, réaffecte, traite les signalements, approuve/rejette les demandes d'inscription (rôle `analyst` uniquement), gère les utilisateurs (plafond `3` administrateurs actifs, protection du dernier administrateur), ajuste les seuils et exécute les actions RGPD (avec réauthentification récente pour les opérations sensibles).
* **Acteurs système** :
  * Source Kafka (producteur / streaming `fraudlens_scoring`) ;
  * Planificateur Airflow (`fraudlens_batch`) ;
  * Équipe technique CLI (`create_admin`, `reset_admin_password`, `migrate_db`, `console` limitée à `ENVIRONMENT=dev`).

---

## 2. Modèle de menaces simple

| Profil d'attaquant | Cible / Vecteur | Mesure mise en place | Preuve / Vérification |
| :--- | :--- | :--- | :--- |
| **Utilisateur curieux / externe** | Énumération de logins ou création d'un compte administrateur via `/auth/register`, force brute sur `/auth/login` | `RegisterRequest` (`extra="forbid"`, `422` si `role`/`status` envoyé), réponse `202` identique que le login existe ou non, vérification `scrypt` constante (`~203 ms`) même sur login inconnu ou `actor_type` discordant, verrouillage croissant (`15..240 min`) après `5` échecs, rate-limits `REGISTER_RATE_LIMIT_PER_HOUR=5` et `LOGIN_RATE_LIMIT_PER_MINUTE=30` (`HTTP 429`). | [tests/test_auth_service.py](../tests/test_auth_service.py) ; [tests/test_security_and_perf.py](../tests/test_security_and_perf.py) |
| **Analyste malveillant** | Élévation vers `admin` (via JWT, champ client ou inscription), lecture/modification d'alertes d'un collègue (IDOR) | Relecture en base de `status`, `active` et `role` à chaque requête ; `403` sur toutes les routes admin ; `404` sur l'alerte d'un autre analyste (`access_log` tracé) ; `POST /auth/reauth` exigé sur les actions sensibles. | [tests/test_api.py](../tests/test_api.py) (`test_analyst_receives_403_on_all_admin_routes`, `test_object_level_isolation_and_no_impersonation`) |
| **Attaquant sur le réseau local** | Interception / réutilisation de jeton après déconnexion, détournement MIME / iframe / cache navigateur, fuite Swagger | Jetons courts (`JWT_EXPIRE_MINUTES=30`) avec `jti` + table `revoked_tokens` (`POST /auth/logout`), `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `X-Frame-Options: DENY`, `Cache-Control: no-store`, `/docs` et `/openapi.json` désactivés si `ENVIRONMENT != dev`, CORS limité à `FRAUDLENS_UI_ORIGIN`, masquage des erreurs `500`. | [tests/test_security_and_perf.py](../tests/test_security_and_perf.py) ; [src/api/security.py](../src/api/security.py) |
| **Secret ou rôle applicatif divulgué** | Accès direct à `password_hash`, aux secrets `.env`, injection SQL ou XSS | Rôle dédié `fraudlens_auth` seul autorisé sur `password_hash`/`failed_attempts`/`locked_until` ; `fraudlens_api` restreint au `SELECT` non-secret ; aucun secret dans les logs ni Git ; requêtes SQL paramétrées (`%s`) ; aucun rendu HTML de champs utilisateurs (`unsafe_allow_html` CSS statique uniquement). | [tests/test_db_roles.py](../tests/test_db_roles.py) ; [scripts/check_repo.ps1](../scripts/check_repo.ps1) ; [019_account_lifecycle_and_tokens.sql](../docker/postgres/migrations/019_account_lifecycle_and_tokens.sql) |

---

## 3. Tableau récapitulatif des mesures et preuves

| Mesure | Fichier / Migration | Preuve (test ou commande) |
| :--- | :--- | :--- |
| Cycle de vie (`pending`, `active`, `disabled`, `rejected`), révocation `jti`, réauthentification 5 min | [019_account_lifecycle_and_tokens.sql](../docker/postgres/migrations/019_account_lifecycle_and_tokens.sql), [src/auth/app.py](../src/auth/app.py) | `pytest tests/test_auth_service.py` (révocation immédiate, reauth, non-énumération) |
| Séparation microservice `auth` (`8001`) / `api` (`8000`) & privilèges minimaux PostgreSQL | [018_create_auth_role.sql](../docker/postgres/migrations/018_create_auth_role.sql), [019](../docker/postgres/migrations/019_account_lifecycle_and_tokens.sql) | `pytest tests/test_db_roles.py` (`fraudlens_api` refusé `InsufficientPrivilege` sur `password_hash` et mutations `analysts`) |
| Règles administrateurs (`max 3`, dernier admin protégé, pas d'auto-modification, secours CLI) | [src/alerts/service.py](../src/alerts/service.py), [reset_admin_password.py](../src/api/reset_admin_password.py) | `pytest tests/test_auth_service.py` (`409` dernier admin, `409` auto-rôle, `409` 4e admin) |
| Interface à 2 onglets (`actor_type`), demande de compte analyste, pages admin et console `dev` | [src/ui/app.py](../src/ui/app.py), [src/cli/console.py](../src/cli/console.py) | `pytest tests/test_ui.py` (`AppTest` onglets + inscription + RBAC demandes) ; `test_console_refuses_non_dev_environment` |
| En-têtes HTTP, coupure `/docs` hors `dev`, rate-limit login/register, masquage `500`, SQL paramétré | [src/api/security.py](../src/api/security.py), [src/alerts/service.py](../src/alerts/service.py) | `pytest tests/test_security_and_perf.py` ; scan `cur.execute` (`0` concaténation utilisateur) |
| Audit des secrets (`git log -p` et `docker inspect`) | [scripts/check_repo.py](../scripts/check_repo.py) | `powershell -ExecutionPolicy Bypass -File .\scripts\check_repo.ps1` → `[OK]` (`0` secret) |
| Pool `psycopg_pool`, pagination (`max 200`), index SQL (`020`) et calibration `scrypt` (`~203 ms`) | [020_performance_indexes.sql](../docker/postgres/migrations/020_performance_indexes.sql), [src/common/db.py](../src/common/db.py), [bench_api.py](../scripts/bench_api.py) | `EXPLAIN Index Scan` (`idx_alerts_queue_order`, `idx_alert_events_created_desc`) ; `bench_api.py` (`20` users x `60 s`) |

---

## 4. Pourquoi au moins deux administrateurs (et au plus trois) ?

* **Deux administrateurs recommandés (principal + secours)** : un seul compte administrateur crée un risque de blocage opérationnel en cas de perte d'identifiant ou de verrouillage temporaire ; disposer d'un administrateur principal et d'un administrateur de secours garantit la continuité d'approbation et de gouvernance sans recourir systématiquement au compte propriétaire PostgreSQL ni à la commande CLI [reset_admin_password.py](../src/api/reset_admin_password.py).
* **Maximum trois administrateurs actifs (`MAX_ACTIVE_ADMINS=3`)** : limite la surface d'attaque privilégiée. Le serveur empêche la désactivation, la rétrogradation ou la suppression du **dernier** administrateur actif (`HTTP 409`) ainsi que la modification de son propre rôle ou statut.

---

## 5. Résultats de l'audit `pip-audit` (versions épinglées conservées)

Commandes exécutées sans modifier aucune version épinglée :
* `python -m pip_audit -r requirements-monitoring.txt --no-deps --disable-pip` → **`No known vulnerabilities found`** (`evidently==0.7.23`, `exit=0`).
* `python -m pip_audit -r requirements.txt --no-deps --disable-pip` → **`70` entrées signalées sur `4` paquets** (`torch==2.5.1+cpu` non audité sur PyPI standard car roue index `+cpu` ; `pip check` → `No broken requirements found`).

| Paquet (`version`) | CVE / Avis signalés (`pip-audit`) | Correctifs amont | Classification et justification |
| :--- | :--- | :--- | :--- |
| **`pyspark` (`3.5.1`)** | `PYSEC-2025-184`, `PYSEC-2026-3966` | `3.5.2` / `3.5.8` | **À surveiller** — Le cluster Spark/Delta tourne en local (`127.0.0.1`) sans exposer Spark UI/History Server à Internet ; version figée pour compatibilité `delta-spark==3.2.0`. |
| **`mlflow` (`2.16.0`)** | `PYSEC-2025-17`, `PYSEC-2025-52`, `PYSEC-2026-*`, `GHSA-gqvg-gmmx-x4hm`, `CVE-2026-53995` | `2.19` à `3.18` | **À surveiller (bloquant uniquement si le serveur MLflow UI était exposé publiquement)** — En architecture actuelle, le tracking utilise `sqlite:///mlflow.db` en local sans exposer de serveur MLflow réseau. |
| **`python-dotenv` (`1.0.1`)** | `PYSEC-2026-2270` | `1.2.2` | **Sans impact ici** — `.env` est strictement contrôlé localement et non alimenté par des entrées externes. |
| **`pytest` (`8.3.3`)** | `PYSEC-2026-1845` | `9.0.3` | **Sans impact ici** — Outil de test hors runtime de production. |
| **`requirements-monitoring.txt`** | Aucune | — | **Aucun avis** (`evidently==0.7.23`). |

*(Aucune vulnérabilité connue signalée sur `fastapi==0.165.2`, `uvicorn==0.55.0`, `PyJWT==2.15.1`, `psycopg==3.3.9`, `psycopg_pool==3.3.4`, `streamlit==1.60.0` ou `requests==2.34.2` lors de l'audit.)*

---

## 6. Calibration `scrypt` et benchmark de performance (`20` utilisateurs concurrents x `60 s`)

* **Coût `scrypt` mesuré sur cette machine (`SCRYPT_N=16384, SCRYPT_R=8, SCRYPT_P=1`)** : **`203,3 ms` médiane** (`203,9 ms` moyenne, dans la cible `150–300 ms`).
* **Benchmark HTTP (`python -m scripts.bench_api --users 20 --duration 60`, base isolée `fraudlens_bench`, `20` analystes, `2 500` alertes)** :

| Configuration | Requêtes (`60 s`) | Débit | Erreurs | Hors connexion `p50` / `p95` / `p99` | Connexion `p50` / `p95` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **AVANT** (`PG_USE_POOL=0`, `limit=200`, sans index `020`) | `740` | `11,91 req/s` | `0,0 %` | `1 578,06` / `2 727,46` / `3 278,68 ms` | `2 331,37` / `2 438,62 ms` |
| **APRÈS** (`psycopg_pool` min `2`/max `16`, `limit=50`, index `020`) | **`1 168`** (`+57,8 %`) | **`18,94 req/s`** | **`0,0 %`** | **`1 011,57`** / **`1 407,99`** / **`1 635,16 ms`** | `1 550,26` / `2 005,40 ms` |

* **Analyse de l'objectif `p95 < 300 ms` hors connexion** : la latence `p95` hors connexion est divisée par près de deux (`2 727,46 ms → 1 407,99 ms`) et le débit progresse de `+59 %`, mais le seuil de `300 ms` n'est **pas atteint** sous `20` threads simultanés car :
  1. Le benchmark et les services `auth`/`api` s'exécutent avec **un seul processus `uvicorn` (`workers=1`)** ;
  2. Chaque requête métier synchrone effectue **quatre allers-retours PostgreSQL séquentiels** (`is_token_revoked`, `get_user_by_id`, requête métier et insertion synchrone `access_log`) à travers la boucle locale Docker/WSL2 ;
  3. **Pistes pour passer sous `300 ms`** : déployer plusieurs travailleurs ASGI (`--workers 4`), regrouper la vérification `revoked_tokens + analysts` en une seule requête SQL, et bufferiser l'écriture non bloquante de `access_log`.

---

## 7. Limites assumées et améliorations prévues

1. **HTTP en local uniquement** : l'API, Auth et Streamlit écoutent sur `127.0.0.1` ; un **reverse proxy TLS/HTTPS** est obligatoire avant toute exposition réseau réelle.
2. **Pas de vérification d'e-mail ni de SSO/OIDC** : la validation des inscriptions repose sur l'approbation manuelle par un administrateur authentifié.
3. **Double authentification TOTP administrateur (non implémentée, amélioration prévue)** : prévue en évolution future (chiffrement du secret TOTP par clé dédiée dans `.env`, QR code à la 1re connexion et codes de récupération hachés) sans bloquer S1–S5.
4. **Immuabilité des journaux PostgreSQL** : les déclencheurs protègent contre les erreurs applicatives et les rôles à privilèges minimaux (`fraudlens_auth`, `fraudlens_api`, etc.), mais pas contre le propriétaire de la base.
5. **`/auth/login` vs `p95`** : volontairement borné par `scrypt` (`~203 ms` par vérification) pour freiner le cassage hors ligne/en ligne.
