"""Script de vérification préalable (preflight) pour FraudLens.

Contrôle les prérequis techniques avant le lancement du pipeline complet :
1. Java disponible et version >= 11
2. Variable d'environnement JAVA_HOME définie
3. Import Python de mlflow et pyspark
4. Kafka joignable sur localhost:9092
5. Présence de data/raw/paysim.csv avec exactement 11 colonnes
6. HMAC_SECRET_KEY définie et différente de la valeur de démonstration (jamais affichée)

Retourne un code de sortie non nul si au moins un contrôle échoue.
"""

import csv
import os
import re
import subprocess
from typing import Tuple

from dotenv import load_dotenv

load_dotenv()

DEMO_HMAC_KEY = "fraudlens_secret_key_demo_dev_32bytes_change_in_production!"


def check_java_version() -> Tuple[bool, str]:
    """Vérifie que Java est accessible et que sa version majeure est >= 11."""
    try:
        proc = subprocess.run(
            ["java", "-version"],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except FileNotFoundError:
        return False, "Commande 'java' introuvable dans le PATH."
    except Exception as e:
        return False, f"Erreur lors de l'exécution de 'java -version' : {e}"

    output = (proc.stderr or "") + "\n" + (proc.stdout or "")
    if proc.returncode != 0:
        return False, f"'java -version' a échoué (code {proc.returncode})."

    match = re.search(r'version\s+"([^"]+)"', output)
    if not match:
        return False, "Impossible d'extraire la version depuis la sortie de 'java -version'."

    version_str = match.group(1)
    parts = version_str.split(".")
    try:
        major = int(parts[0])
        if major == 1 and len(parts) > 1:
            major = int(parts[1])
    except ValueError:
        return False, f"Format de version Java non reconnu : {version_str}"

    if major >= 11:
        return True, f"Java détecté (version {version_str}, majeur={major} >= 11)."
    return False, f"Version Java insuffisante : {version_str} (majeur={major} < 11 requis)."


def check_java_home() -> Tuple[bool, str]:
    """Vérifie que JAVA_HOME est défini et pointe vers un répertoire existant."""
    java_home = os.environ.get("JAVA_HOME", "").strip()
    if not java_home:
        return False, "Variable d'environnement JAVA_HOME non définie."
    if not os.path.isdir(java_home):
        return False, f"JAVA_HOME est défini mais le répertoire n'existe pas : {java_home}"
    return True, f"JAVA_HOME défini ({java_home})."


def check_hadoop_winutils() -> Tuple[bool, str]:
    """Vérifie que HADOOP_HOME est défini et exécute winutils.exe ls <HADOOP_HOME> (code 0)."""
    hadoop_home = os.environ.get("HADOOP_HOME", "").strip()
    if not hadoop_home:
        return False, "Variable d'environnement HADOOP_HOME non définie."
    if not os.path.isdir(hadoop_home):
        return False, f"HADOOP_HOME est défini mais le répertoire n'existe pas : {hadoop_home}"
    winutils_path = os.path.join(hadoop_home, "bin", "winutils.exe")
    if os.name == "nt":
        if not os.path.isfile(winutils_path):
            return False, f"winutils.exe introuvable à : {winutils_path}"
        try:
            proc = subprocess.run(
                [winutils_path, "ls", hadoop_home],
                capture_output=True,
                text=True,
                timeout=10,
            )
            if proc.returncode != 0:
                return (
                    False,
                    f"winutils.exe ls {hadoop_home} a échoué (code {proc.returncode}) : {proc.stderr.strip() or proc.stdout.strip()}",
                )
        except Exception as e:
            return False, f"Erreur lors de l'exécution de winutils.exe : {e}"
    return True, f"HADOOP_HOME défini et 'winutils.exe ls {hadoop_home}' exécuté avec code 0."


def check_imports() -> Tuple[bool, str]:
    """Vérifie l'importabilité de mlflow et pyspark."""
    missing = []
    versions = {}
    for pkg in ("mlflow", "pyspark"):
        try:
            mod = __import__(pkg)
            versions[pkg] = getattr(mod, "__version__", "unknown")
        except Exception as e:
            missing.append(f"{pkg} ({e})")

    if missing:
        return False, f"Import impossible : {', '.join(missing)}"
    return True, f"Imports OK (mlflow=={versions['mlflow']}, pyspark=={versions['pyspark']})."


def check_kafka(bootstrap_servers: str = "localhost:9092") -> Tuple[bool, str]:
    """Vérifie que le broker Kafka est joignable sur localhost:9092."""
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError as e:
        return False, f"Import confluent_kafka impossible : {e}"

    try:
        admin = AdminClient({"bootstrap.servers": bootstrap_servers})
        metadata = admin.list_topics(timeout=5.0)
        brokers = len(metadata.brokers)
        return True, f"Kafka joignable sur {bootstrap_servers} ({brokers} broker(s))."
    except Exception as e:
        return False, f"Kafka injoignable sur {bootstrap_servers} : {e}"


def check_paysim_csv(csv_path: str = "data/raw/paysim.csv") -> Tuple[bool, str]:
    """Vérifie que data/raw/paysim.csv existe et comporte exactement 11 colonnes."""
    if not os.path.isfile(csv_path):
        return False, f"Fichier introuvable : {csv_path}"

    try:
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
    except Exception as e:
        return False, f"Erreur de lecture de {csv_path} : {e}"

    if not header:
        return False, f"Le fichier {csv_path} est vide (aucun en-tête)."

    if len(header) != 11:
        return False, f"{csv_path} contient {len(header)} colonne(s) au lieu de 11 ({header})."

    return True, f"{csv_path} présent avec 11 colonnes ({', '.join(header)})."


def check_hmac_secret_key() -> Tuple[bool, str]:
    """Vérifie que HMAC_SECRET_KEY est définie et différente de la valeur de démonstration."""
    secret = os.environ.get("HMAC_SECRET_KEY")
    if not secret or not secret.strip():
        return False, "HMAC_SECRET_KEY absente ou vide dans l'environnement."

    stripped = secret.strip()
    if stripped == DEMO_HMAC_KEY or stripped.startswith("CHANGE_ME"):
        return False, "HMAC_SECRET_KEY utilise encore la valeur de démonstration par défaut."

    return True, "HMAC_SECRET_KEY définie et distincte de la valeur de démonstration (longueur valide)."


def run_preflight() -> int:
    """Exécute tous les contrôles préalables et retourne 0 si tout est OK, 1 sinon."""
    checks = [
        ("Java >= 11", check_java_version),
        ("JAVA_HOME", check_java_home),
        ("HADOOP_HOME & winutils.exe", check_hadoop_winutils),
        ("Imports mlflow & pyspark", check_imports),
        ("Kafka (localhost:9092)", lambda: check_kafka("localhost:9092")),
        ("Dataset data/raw/paysim.csv", lambda: check_paysim_csv("data/raw/paysim.csv")),
        ("HMAC_SECRET_KEY", check_hmac_secret_key),
    ]

    failures = 0
    print("=" * 72)
    print("PREFLIGHT CHECK — FRAUDLENS")
    print("=" * 72)

    for label, fn in checks:
        ok, detail = fn()
        status = "[OK]" if ok else "[ÉCHEC]"
        if not ok:
            failures += 1
        print(f"{status} {label:<28} : {detail}")

    print("=" * 72)
    if failures == 0:
        print("[OK] Tous les prérequis sont satisfaits.")
        return 0

    print(f"[ÉCHEC] {failures} contrôle(s) ont échoué. Corrigez avant de poursuivre.")
    return 1


if __name__ == "__main__":
    raise SystemExit(run_preflight())
