"""Contrôle d'intégrité, de réconciliation et de gouvernance RGPD du Data Mart Gold v1.

Affiche explicitement [OK] / [ÉCHEC] pour chaque contrôle et termine avec un code
de sortie non nul dès qu'au moins un contrôle échoue.
"""

import argparse
import os
import sys

from dotenv import load_dotenv

from src.streaming.mart_job import get_mart_paths

load_dotenv()


def check_mart(silver_path: str, mart_base_path: str) -> int:
    """Exécute les contrôles du Data Mart v1 et retourne le nombre d'échecs."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    failures = 0
    spark = get_spark(app_name="FraudLens-Check-Mart")

    print("\n" + "=" * 85)
    print("CONTROLE DU DATA MART ANALYTIQUE GOLD v1 (FRAUDLENS)")
    print("=" * 85)

    if not os.path.exists(silver_path) or not DeltaTable.isDeltaTable(spark, silver_path):
        print(f"[ÉCHEC] Table Delta Silver introuvable : {silver_path}")
        return 1

    silver_df = spark.read.format("delta").load(silver_path)
    silver_stats = silver_df.agg(
        F.count("*").alias("cnt"),
        F.sum(F.when(F.col("isFraud") == 1, 1).otherwise(0)).alias("frauds"),
        F.sum("amount").alias("tot_amt"),
        F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0.0)).alias("fraud_amt"),
    ).collect()[0]

    s_cnt = int(silver_stats["cnt"] or 0)
    s_frauds = int(silver_stats["frauds"] or 0)
    s_tot_amt = float(silver_stats["tot_amt"] or 0.0)
    s_fraud_amt = float(silver_stats["fraud_amt"] or 0.0)

    if s_cnt == 0:
        print("[ÉCHEC] La table Silver est vide.")
        return 1
    print(f"[OK] Référence Silver chargée : {s_cnt:,} transactions | {s_frauds:,} fraudes | montant total={s_tot_amt:,.2f} €")

    hourly_path, op_type_path, customer_path = get_mart_paths(mart_base_path)
    tables = [
        ("hourly_kpis", hourly_path),
        ("operation_type_kpis", op_type_path),
        ("customer_risk_summary", customer_path),
    ]

    # 1. Existence et non-vacuité des 3 tables
    loaded_dfs = {}
    for name, path in tables:
        if os.path.exists(path) and DeltaTable.isDeltaTable(spark, path):
            df_t = spark.read.format("delta").load(path)
            cnt_t = df_t.count()
            if cnt_t > 0:
                print(f"[OK] Table '{name}' présente ({cnt_t:,} lignes agrégées).")
                loaded_dfs[name] = df_t
            else:
                print(f"[ÉCHEC] Table '{name}' vide : {path}")
                failures += 1
        else:
            print(f"[ÉCHEC] Table Delta '{name}' introuvable : {path}")
            failures += 1

    # 2. Réconciliation stricte (transactions, fraudes, montants)
    for name, df_t in loaded_dfs.items():
        agg_t = df_t.agg(
            F.sum("nb_transactions").alias("cnt"),
            F.sum("nb_frauds").alias("frauds"),
            F.sum("total_amount").alias("tot_amt"),
            F.sum("fraud_amount").alias("fraud_amt"),
        ).collect()[0]

        t_cnt = int(agg_t["cnt"] or 0)
        t_frauds = int(agg_t["frauds"] or 0)
        t_tot = float(agg_t["tot_amt"] or 0.0)
        t_fr_amt = float(agg_t["fraud_amt"] or 0.0)

        amt_ok = abs(t_tot - s_tot_amt) <= max(1e-2, 1e-6 * s_tot_amt)
        fr_amt_ok = abs(t_fr_amt - s_fraud_amt) <= max(1e-2, 1e-6 * max(s_fraud_amt, 1.0))

        if t_cnt == s_cnt and t_frauds == s_frauds and amt_ok and fr_amt_ok:
            print(
                f"[OK] Réconciliation '{name}' == Silver : "
                f"tx={t_cnt:,}, fraudes={t_frauds:,}, total={t_tot:,.2f} €, fraude={t_fr_amt:,.2f} €"
            )
        else:
            print(
                f"[ÉCHEC] Divergence '{name}' vs Silver : "
                f"tx={t_cnt} (att={s_cnt}), fraudes={t_frauds} (att={s_frauds}), "
                f"tot={t_tot:.2f} (att={s_tot_amt:.2f}), fr_amt={t_fr_amt:.2f} (att={s_fraud_amt:.2f})"
            )
            failures += 1

        # 3. Invariants de cohérence et complétude
        invalid_cnt = df_t.filter(
            F.col("nb_transactions").isNull()
            | F.col("nb_frauds").isNull()
            | F.col("fraud_rate").isNull()
            | (F.col("fraud_rate") < 0.0)
            | (F.col("fraud_rate") > 1.0)
            | (F.col("nb_frauds") > F.col("nb_transactions"))
        ).count()
        if invalid_cnt == 0:
            print(f"[OK] Invariants numériques et taux de nulls 0% vérifiés sur '{name}'.")
        else:
            print(f"[ÉCHEC] {invalid_cnt} ligne(s) invalide(s) ou hors bornes dans '{name}'.")
            failures += 1

    # 4. Gouvernance RGPD sur customer_risk_summary
    if "customer_risk_summary" in loaded_dfs:
        cust_df = loaded_dfs["customer_risk_summary"]
        clear_cols = {"nameOrig", "nameDest"}.intersection(set(cust_df.columns))
        bad_hmac = cust_df.filter(
            F.col("customer_pseudo_id").isNull()
            | (~F.col("customer_pseudo_id").rlike("^[0-9a-f]{64}$"))
        ).count()
        if not clear_cols and bad_hmac == 0:
            print("[OK] Gouvernance RGPD sur 'customer_risk_summary' : aucun identifiant en clair, HMAC SHA-256 hex (64 car.) valide.")
        else:
            print(f"[ÉCHEC] Violation RGPD dans 'customer_risk_summary' (colonnes en clair={clear_cols}, hash invalides={bad_hmac}).")
            failures += 1

    # 5. Restitution analytique (valeurs calculées depuis le Data Mart)
    if "operation_type_kpis" in loaded_dfs:
        print("\n--- SYNTHÈSE PAR TRANCHE TEMPORELLE ET TYPE (operation_type_kpis) ---")
        op_pdf = loaded_dfs["operation_type_kpis"].orderBy("tranche_ordre", "type").toPandas()
        print(op_pdf.to_string(index=False))

    if "hourly_kpis" in loaded_dfs:
        print("\n--- TOP 5 HEURES / TYPES PAR MONTANT DE FRAUDE (hourly_kpis) ---")
        top_hours = (
            loaded_dfs["hourly_kpis"]
            .filter(F.col("nb_frauds") > 0)
            .orderBy(F.col("fraud_amount").desc())
            .limit(5)
            .toPandas()
        )
        print(top_hours.to_string(index=False))

    if "customer_risk_summary" in loaded_dfs:
        print("\n--- TOP 5 CLIENTS PSEUDONYMISÉS À RISQUE (customer_risk_summary) ---")
        top_cust = (
            loaded_dfs["customer_risk_summary"]
            .filter(F.col("nb_frauds") > 0)
            .orderBy(F.col("fraud_amount").desc())
            .limit(5)
            .toPandas()
        )
        print(top_cust.to_string(index=False))

    print("\n" + "=" * 85)
    if failures == 0:
        print("[OK] Tous les contrôles du Data Mart Gold v1 ont réussi.")
    else:
        print(f"[ÉCHEC] {failures} contrôle(s) du Data Mart Gold v1 ont échoué.")
    print("=" * 85 + "\n")
    return failures


def parse_args():
    parser = argparse.ArgumentParser(description="Contrôle du Data Mart Gold v1 (FraudLens)")
    parser.add_argument("--silver-path", type=str, default=os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions"))
    parser.add_argument("--mart-path", type=str, default=os.getenv("MART_DELTA_PATH", "lakehouse/gold/mart"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    n_fail = check_mart(silver_path=args.silver_path, mart_base_path=args.mart_path)
    if n_fail > 0:
        sys.exit(1)
