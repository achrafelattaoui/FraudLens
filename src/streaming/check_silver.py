"""Script d'inspection, d'audit et de validation de la couche Silver (Delta Lake).

Contrôles effectués :
1. Réconciliation réelle des volumes :
   Bronze == Silver + Quarantaine + somme(doublons intra-lot) + somme(lignes ignorées par le MERGE).
2. Test de cohérence cryptographique HMAC :
   Échantillon de 20 lignes de Bronze, recalcul des pseudonymes avec la clé courante,
   et comparaison stricte avec Silver sur le même transaction_id (sans exposer de secrets).
3. Contrôle de gouvernance Quarantaine :
   Vérification formelle de l'absence de colonnes d'identité en clair (nameOrig, nameDest)
   et d'attributs bruts (value, raw_value).
4. Unicité stricte sur transaction_id dans Silver.
5. Affichage du dernier rapport de qualité Great Expectations.
"""

import argparse
import glob
import json
import logging
import os
from typing import Any, Dict, List

from dotenv import load_dotenv

from src.streaming.pseudonymization import get_hmac_secret_key, pseudonymize_identifier
from src.streaming.spark_session import get_spark

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensCheckSilver")


def load_all_quality_reports(reports_dir: str) -> List[Dict[str, Any]]:
    """Charge l'intégralité des rapports qualité émis pour agréger les métriques des micro-batches."""
    if not os.path.exists(reports_dir):
        return []

    report_files = glob.glob(os.path.join(reports_dir, "quality_report_batch_*.json"))
    reports = []
    for fp in report_files:
        try:
            with open(fp, "r", encoding="utf-8") as f:
                reports.append(json.load(f))
        except Exception as e:
            logger.warning("Lecture impossible pour le rapport '%s' : %s", fp, e)
    return reports


def display_latest_quality_report(reports_dir: str) -> None:
    """Recherche et affiche le dernier rapport qualité généré."""
    print("\n" + "=" * 78)
    print("📋 DERNIER RAPPORT QUALITÉ GREAT EXPECTATIONS")
    print("=" * 78)
    if not os.path.exists(reports_dir):
        print(f"Aucun répertoire de rapports trouvé à : {reports_dir}")
        return

    report_files = glob.glob(os.path.join(reports_dir, "quality_report_batch_*.json"))
    if not report_files:
        print("Aucun fichier de rapport qualité disponible.")
        return

    latest_file = max(report_files, key=os.path.getmtime)
    print(f"Fichier : {os.path.basename(latest_file)}")
    try:
        with open(latest_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        print(json.dumps(data, indent=2, ensure_ascii=False))
    except Exception as e:
        print(f"Erreur de lecture du rapport : {e}")


def check_silver(
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    reports_dir: str,
) -> int:
    """Exécute les contrôles d'intégrité Silver et retourne le nombre d'échecs détectés."""
    failures = 0

    # 1. Vérification sécurisée de la clé HMAC (sans l'afficher)
    try:
        secret_key = get_hmac_secret_key()
        logger.info("Clé secrète HMAC chargée avec succès depuis l'environnement.")
    except Exception as e:
        print(f"[ÉCHEC] Erreur de clé secrète HMAC : {e}")
        return 1

    spark = get_spark(app_name="FraudLens-Check-Silver")
    from delta.tables import DeltaTable

    has_bronze = DeltaTable.isDeltaTable(spark, bronze_path) if os.path.exists(bronze_path) else False
    has_silver = DeltaTable.isDeltaTable(spark, silver_path) if os.path.exists(silver_path) else False
    has_quarantine = DeltaTable.isDeltaTable(spark, quarantine_path) if os.path.exists(quarantine_path) else False

    count_bronze = spark.read.format("delta").load(bronze_path).count() if has_bronze else 0
    count_silver = spark.read.format("delta").load(silver_path).count() if has_silver else 0
    count_quarantine = spark.read.format("delta").load(quarantine_path).count() if has_quarantine else 0

    # Chargement et agrégation des métriques de tous les micro-batches
    all_reports = load_all_quality_reports(reports_dir)
    total_intra_batch_dups = sum(r.get("intra_batch_duplicates", 0) for r in all_reports)
    total_merge_ignored = sum(r.get("merge_ignored_duplicates", 0) for r in all_reports)

    # -------------------------------------------------------------------------
    # CONTRÔLE 1 : Réconciliation réelle des volumes
    # -------------------------------------------------------------------------
    print("\n" + "=" * 78)
    print("📊 1. RÉCONCILIATION RÉELLE DES VOLUMÉTRIES")
    print("=" * 78)
    print(f"• Événements bruts Bronze       : {count_bronze}")
    print(f"• Transactions valides Silver    : {count_silver}")
    print(f"• Rejets en Quarantaine         : {count_quarantine}")
    print(f"• Doublons intra-lot ignorés    : {total_intra_batch_dups}")
    print(f"• Doublons inter-lots (MERGE)   : {total_merge_ignored}")

    expected_bronze = count_silver + count_quarantine + total_intra_batch_dups + total_merge_ignored
    if count_bronze == expected_bronze:
        print(
            f"[OK] Réconciliation exacte vérifiée à 100% :\n"
            f"     {count_bronze} (Bronze) == {count_silver} (Silver) + {count_quarantine} (Quarantaine) "
            f"+ {total_intra_batch_dups} (Intra-lot) + {total_merge_ignored} (MERGE)"
        )
    else:
        diff = count_bronze - expected_bronze
        print(
            f"[ÉCHEC] Équation de réconciliation fausse :\n"
            f"        Bronze ({count_bronze}) != Silver ({count_silver}) + Quarantaine ({count_quarantine}) "
            f"+ Doublons intra-lot ({total_intra_batch_dups}) + Doublons MERGE ({total_merge_ignored})\n"
            f"        Écart non expliqué : {diff} enregistrement(s)."
        )
        failures += 1

    # -------------------------------------------------------------------------
    # CONTRÔLE 2 : Unicité stricte sur transaction_id dans Silver
    # -------------------------------------------------------------------------
    print("\n" + "=" * 78)
    print("🛡️ 2. CONTRÔLE D'UNICITÉ SUR transaction_id DANS SILVER")
    print("=" * 78)
    if has_silver and count_silver > 0:
        silver_df = spark.read.format("delta").load(silver_path)
        dup_count = silver_df.groupBy("transaction_id").count().filter("count > 1").count()
        if dup_count == 0:
            print(f"[OK] Zéro doublon sur transaction_id dans Silver ({count_silver} lignes uniques).")
        else:
            print(f"[ÉCHEC] {dup_count} doublons détectés sur transaction_id dans Silver !")
            failures += 1
    else:
        print("[INFO] Aucune transaction dans Silver à analyser.")

    # -------------------------------------------------------------------------
    # CONTRÔLE 3 : Gouvernance et étanchéité RGPD dans Silver
    # -------------------------------------------------------------------------
    print("\n" + "=" * 78)
    print("🔒 3. GOUVERNANCE RGPD DANS SILVER")
    print("=" * 78)
    if has_silver and count_silver > 0:
        silver_df = spark.read.format("delta").load(silver_path)
        silver_cols = set(silver_df.columns)
        forbidden_in_silver = {"nameOrig", "nameDest"}.intersection(silver_cols)
        if not forbidden_in_silver:
            print("[OK] Aucune colonne d'identité en clair (nameOrig, nameDest) présente dans Silver.")
        else:
            print(f"[ÉCHEC] Colonnes d'identité en clair interdites trouvées dans Silver : {forbidden_in_silver}")
            failures += 1

    # -------------------------------------------------------------------------
    # CONTRÔLE 4 : Test HMAC par échantillonnage réel Bronze vs Silver (20 lignes)
    # -------------------------------------------------------------------------
    print("\n" + "=" * 78)
    print("🔑 4. TEST HMAC PAR ÉCHANTILLONNAGE RÉEL (BRONZE VS SILVER)")
    print("=" * 78)
    if has_bronze and has_silver and count_bronze > 0 and count_silver > 0:
        bronze_df = spark.read.format("delta").load(bronze_path)
        silver_df = spark.read.format("delta").load(silver_path)

        # Sélection d'un échantillon de 20 lignes dans Bronze
        sample_bronze = bronze_df.limit(20).collect()
        tested_count = 0
        matches_count = 0
        mismatches_count = 0

        for row in sample_bronze:
            raw_val = row["value"]
            if not raw_val:
                continue

            try:
                payload = json.loads(raw_val)
            except Exception:
                continue

            tx_id = payload.get("transaction_id")
            raw_orig = payload.get("nameOrig")
            raw_dest = payload.get("nameDest")

            if tx_id is None or raw_orig is None or raw_dest is None:
                continue

            # Recherche de la ligne correspondante dans Silver
            silver_match = silver_df.filter(silver_df.transaction_id == tx_id).collect()
            if not silver_match:
                # La ligne a pu être rejetée en quarantaine ou ignorée par déduplication
                continue

            tested_count += 1
            silver_row = silver_match[0]

            # Recalcul des pseudonymes avec la clé secrète courante
            expected_orig_hash = pseudonymize_identifier(str(raw_orig), secret_key)
            expected_dest_hash = pseudonymize_identifier(str(raw_dest), secret_key)

            if (
                silver_row["customer_pseudo_id"] == expected_orig_hash
                and silver_row["counterparty_pseudo_id"] == expected_dest_hash
            ):
                matches_count += 1
            else:
                mismatches_count += 1

        print(f"• Transactions échantillonnées et retrouvées dans Silver : {tested_count}")
        print(f"• Correspondances exactes recalculées                     : {matches_count}")

        if tested_count > 0 and mismatches_count == 0 and matches_count == tested_count:
            print(f"[OK] Déterminisme HMAC vérifié à 100% sur {tested_count} transaction(s) testée(s).")
        elif tested_count == 0:
            print("[INFO] Aucune transaction de l'échantillon Bronze n'est présente dans Silver (rejets ou table vide).")
        else:
            print(f"[ÉCHEC] {mismatches_count} discordance(s) HMAC détectée(s) : la clé a changé ou la table est altérée !")
            failures += 1
    else:
        print("[INFO] Tables insuffisantes pour exécuter le test d'échantillonnage HMAC.")

    # -------------------------------------------------------------------------
    # CONTRÔLE 5 : Gouvernance du schéma de Quarantaine
    # -------------------------------------------------------------------------
    print("\n" + "=" * 78)
    print("🚨 5. GOUVERNANCE DU SCHÉMA DE QUARANTAINE")
    print("=" * 78)
    if has_quarantine and count_quarantine > 0:
        quarantine_df = spark.read.format("delta").load(quarantine_path)
        q_cols = set(quarantine_df.columns)
        forbidden_in_quarantine = {"nameOrig", "nameDest", "value", "raw_value", "_raw_value"}.intersection(q_cols)

        if not forbidden_in_quarantine:
            print(f"[OK] Schéma de quarantaine conforme : aucune colonne d'identité en clair ni valeur brute ({q_cols}).")
        else:
            print(f"[ÉCHEC] Colonnes interdites trouvées dans la quarantaine : {forbidden_in_quarantine}")
            failures += 1
    else:
        print("[INFO] Table de quarantaine vide ou non initialisée.")

    # -------------------------------------------------------------------------
    # Restitution du dernier rapport de qualité
    # -------------------------------------------------------------------------
    display_latest_quality_report(reports_dir)

    print("=" * 78)
    if failures == 0:
        print("🎉 TOUS LES CONTRÔLES SILVER ONT RÉUSSI AVEC SUCCÈS [0 ERREUR]")
    else:
        print(f"❌ ÉCHEC : {failures} CONTRÔLE(S) NON CONFORME(S) DÉTECTÉ(S)")
    print("=" * 78 + "\n")

    return failures


def parse_args():
    parser = argparse.ArgumentParser(description="Vérificateur d'intégrité et de conformité Silver (FraudLens)")
    default_bronze = os.getenv("BRONZE_DELTA_PATH", "lakehouse/bronze/transactions")
    default_silver = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    default_quarantine = os.getenv("SILVER_QUARANTINE_PATH", "lakehouse/silver/quarantine")
    default_reports = os.getenv("QUALITY_REPORTS_PATH", "lakehouse/quality_reports")

    parser.add_argument("--bronze-path", type=str, default=default_bronze)
    parser.add_argument("--silver-path", type=str, default=default_silver)
    parser.add_argument("--quarantine-path", type=str, default=default_quarantine)
    parser.add_argument("--reports-dir", type=str, default=default_reports)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    failure_count = check_silver(
        bronze_path=args.bronze_path,
        silver_path=args.silver_path,
        quarantine_path=args.quarantine_path,
        reports_dir=args.reports_dir,
    )
    if failure_count > 0:
        raise SystemExit(1)
    raise SystemExit(0)
