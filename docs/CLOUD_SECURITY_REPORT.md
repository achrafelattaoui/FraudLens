# Rapport de Sécurité Cloud — FraudLens

---

## 1. Surface d'exposition réseau et pare-feu

| Ressource | Exposition Internet | Protection |
| :--- | :---: | :--- |
| Reverse Proxy Caddy (`80/443`) | **Oui** | Redirection automatique HTTP → HTTPS, TLS 1.2/1.3 (Let's Encrypt) |
| Streamlit UI (`8501`) | **Via Caddy uniquement** | Authentification JWT (`scrypt`, verrouillage après 5 échecs, RBAC strict) |
| FastAPI (`8000`) | **Via Caddy (`/api/*`)** | JWT obligatoire sur toutes les routes métier/admin, CORS restreint, en-têtes sécurisés |
| Grafana (`3000`) | **Via Caddy (`/grafana/*`)** | Authentification Grafana + source PostgreSQL en lecture seule (`fraudlens_grafana`) |
| Airflow (`8080`) | **Via Caddy (`/airflow/*`, optionnel)** | Authentification Airflow + rôle PostgreSQL limité `fraudlens_batch` |
| Auth (`8001`), PostgreSQL (`5432`), Kafka (`9092`), Debezium (`8083`) | **NON (bloqués)** | Réseau Docker interne `fraudlens-net` + pare-feu `ufw` fermé |

---

## 2. Gestion des secrets et intégrité des données

- Aucun mot de passe, clé JWT, clé HMAC ou secret `.env` n'est stocké dans GitHub (vérifié par `scripts/check_repo.ps1`).
- Les identifiants de démonstration destinés au professeur seront générés spécifiquement pour l'instance cloud et transmis **hors dépôt Git** (canal privé).
- Les données personnelles clients sont pseudonymisées dès la couche Silver (`HMAC-SHA256`) ; aucune donnée PII en clair n'est exposée dans l'interface publique.
- Les `7` rôles PostgreSQL à privilèges minimaux restent inchangés (aucun service n'utilise le compte propriétaire).
