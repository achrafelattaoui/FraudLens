"""Script d'inspection, d'audit et de validation statistique de la table Delta Gold.

Contrôles effectués :
1. Réconciliation exacte des lignes : count(Gold features) == count(Silver).
2. Complétude : taux de valeurs nulles strictement égal à 0 sur toutes les features.
3. Distribution métier de la fraude : vérification de la concentration sur TRANSFER et CASH_OUT.
4. Profiling prédictif : moyenne de chaque feature pour les transactions frauduleuses vs légitimes.
5. Sécurité anti-fuite (Data Leakage) : vérification de l'absence de colonnes interdites.
6. Dispersion temporelle : étendue des steps (min, max, cardinalité distincte).
"""

import argparse
import logging
import os
from dotenv import load_dotenv

from src.features.transaction_features import (
    FEATURE_COLUMNS,
    FORBIDDEN_COLUMNS,
    LABEL_COLUMN,
    validate_feature_columns,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("FraudLensCheckFeatures")


def check_gold_features(silver_path: str, gold_path: str) -> int:
    """Valide les propriétés de la table Delta Gold et retourne le nombre d'échecs."""
    failures = 0

    # 1. Vérification formelle de la garde de sécurité anti-fuite
    print("\n" + "=" * 80)
    print("🔒 1. CONTRÔLE DE GOUVERNANCE MLOPS : GARDE ANTI-FUITE (DATA LEAKAGE)")
    print("=" * 80)
    try:
        validate_feature_columns(FEATURE_COLUMNS)
        forbidden_in_list = set(FEATURE_COLUMNS).intersection(FORBIDDEN_COLUMNS)
        if not forbidden_in_list:
            print(f"[OK] Aucune colonne interdite présente dans FEATURE_COLUMNS.")
            print(f"     Catalogue validé ({len(FEATURE_COLUMNS)} variables prédictives).")
        else:
            print(f"[ÉCHEC] Colonnes interdites détectées : {forbidden_in_list}")
            failures += 1
    except Exception as e:
        print(f"[ÉCHEC] La garde anti-fuite a levé une exception : {e}")
        failures += 1

    from src.streaming.spark_session import get_spark
    spark = get_spark(app_name="FraudLens-Check-Features")
    from delta.tables import DeltaTable

    has_silver = DeltaTable.isDeltaTable(spark, silver_path) if os.path.exists(silver_path) else False
    has_gold = DeltaTable.isDeltaTable(spark, gold_path) if os.path.exists(gold_path) else False

    if not has_gold:
        print(f"\n[ÉCHEC] Table Delta Gold introuvable à : {gold_path}. Exécutez features_job.py.")
        return failures + 1

    silver_count = spark.read.format("delta").load(silver_path).count() if has_silver else 0
    gold_df = spark.read.format("delta").load(gold_path)
    gold_count = gold_df.count()

    # 2. Réconciliation volumétrique Silver == Gold
    print("\n" + "=" * 80)
    print("📊 2. RÉCONCILIATION VOLUMÉTRIQUE SILVER == GOLD")
    print("=" * 80)
    print(f"• Nombre d'enregistrements Silver : {silver_count}")
    print(f"• Nombre d'enregistrements Gold   : {gold_count}")
    if gold_count == silver_count and gold_count > 0:
        print(f"[OK] Égalité stricte vérifiée : {gold_count} (Gold) == {silver_count} (Silver).")
    elif gold_count == 0:
        print("[ÉCHEC] La table Gold est vide.")
        failures += 1
    else:
        print(f"[ÉCHEC] Incohérence de volumétrie : Gold ({gold_count}) != Silver ({silver_count}) !")
        failures += 1

    # 3. Vérification du taux de nulls par feature
    print("\n" + "=" * 80)
    print("🛡️ 3. COMPLÉTUDE ET TAUX DE VALEURS NULLES (DOIT ÊTRE 0%)")
    print("=" * 80)
    from pyspark.sql.functions import col, count, isnan, when

    null_exprs = [
        count(when(col(c).isNull() | isnan(col(c)), c)).alias(c)
        for c in FEATURE_COLUMNS
    ]
    null_counts_row = gold_df.select(null_exprs).collect()[0]

    has_any_null = False
    for c in FEATURE_COLUMNS:
        n_null = null_counts_row[c]
        if n_null > 0:
            print(f"  ❌ Feature '{c}' : {n_null} valeurs nulles/NaN ({n_null/gold_count*100:.2f}%)")
            has_any_null = True

    if not has_any_null:
        print(f"[OK] Taux de nulls rigoureusement égal à 0.00% sur l'intégralité des {len(FEATURE_COLUMNS)} features.")
    else:
        print("[ÉCHEC] Des valeurs nulles ou NaN sont présentes dans la table Gold !")
        failures += 1

    # 4. Taux de fraude par type de transaction (PaySim)
    print("\n" + "=" * 80)
    print("🎯 4. DISTRIBUTION DE LA FRAUDE PAR TYPE D'OPÉRATION")
    print("=" * 80)
    if has_silver:
        silver_df = spark.read.format("delta").load(silver_path)
        type_fraud_df = (
            silver_df.groupBy("type")
            .agg(
                count("*").alias("total_tx"),
                count(when(col(LABEL_COLUMN) == 1, 1)).alias("fraud_tx"),
            )
            .collect()
        )

        non_transfer_cashout_frauds = 0
        for r in type_fraud_df:
            t = r["type"]
            tot = r["total_tx"]
            fr = r["fraud_tx"]
            rate = (fr / tot * 100) if tot > 0 else 0.0
            print(f"  • Type {t:<10} : {fr:>5} fraudes sur {tot:>7} transactions ({rate:6.2f}%)")
            if t not in ("TRANSFER", "CASH_OUT") and fr > 0:
                non_transfer_cashout_frauds += fr

        if non_transfer_cashout_frauds == 0:
            print("[OK] Confirmation métier : 100% des fraudes se concentrent sur TRANSFER et CASH_OUT.")
        else:
            print(f"[INFO] {non_transfer_cashout_frauds} fraudes observées en dehors de TRANSFER/CASH_OUT.")

    # 5. Moyenne de chaque feature pour fraude vs non-fraude
    print("\n" + "=" * 80)
    print("📈 5. PROFILING DES FEATURES : MOYENNE (NON-FRAUDE vs FRAUDE)")
    print("=" * 80)
    from pyspark.sql.functions import avg

    mean_exprs = []
    for c in FEATURE_COLUMNS:
        mean_exprs.append(avg(c).alias(c))

    stats_by_class = (
        gold_df.groupBy(LABEL_COLUMN)
        .agg(*mean_exprs)
        .collect()
    )

    stats_dict = {}
    for r in stats_by_class:
        label = int(r[LABEL_COLUMN])
        stats_dict[label] = {c: r[c] for c in FEATURE_COLUMNS}

    print(f"{'Feature':<26} | {'Moyenne Légitime (0)':<22} | {'Moyenne Fraude (1)':<22}")
    print("-" * 75)
    for c in FEATURE_COLUMNS:
        val_0 = stats_dict.get(0, {}).get(c)
        val_1 = stats_dict.get(1, {}).get(c)
        str_0 = f"{val_0:14.4f}" if val_0 is not None else "N/A"
        str_1 = f"{val_1:14.4f}" if val_1 is not None else "N/A"
        print(f"{c:<26} | {str_0:<22} | {str_1:<22}")
    print("[OK] Profiling statistique des features calculé avec succès.")

    # 6. Répartition temporelle des steps
    print("\n" + "=" * 80)
    print("⏳ 6. RÉPARTITION TEMPORELLE DES STEPS (HEURES)")
    print("=" * 80)
    from pyspark.sql.functions import countDistinct, max as spark_max, min as spark_min

    step_stats = (
        gold_df.select(
            spark_min("step").alias("min_step"),
            spark_max("step").alias("max_step"),
            countDistinct("step").alias("distinct_steps"),
        )
        .collect()[0]
    )
    print(f"• Step minimum          : {step_stats['min_step']}")
    print(f"• Step maximum          : {step_stats['max_step']}")
    print(f"• Nombre d'heures (distinctes) : {step_stats['distinct_steps']}")
    if step_stats["min_step"] is not None and step_stats["max_step"] is not None:
        print("[OK] Dispersion temporelle des steps validée.")
    else:
        print("[ÉCHEC] Colonne 'step' vide ou invalide.")
        failures += 1

    print("\n" + "=" * 80)
    if failures == 0:
        print("🎉 TOUS LES CONTRÔLES SUR LA TABLE GOLD ONT RÉUSSI [0 ERREUR]")
    else:
        print(f"❌ ÉCHEC : {failures} CONTRÔLE(S) NON CONFORME(S)")
    print("=" * 80 + "\n")

    return failures


def parse_args():
    parser = argparse.ArgumentParser(description="Vérificateur statistique et qualité de la table Delta Gold")
    default_silver = os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")
    default_gold = os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features")

    parser.add_argument("--silver-path", type=str, default=default_silver)
    parser.add_argument("--gold-path", type=str, default=default_gold)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    failed = check_gold_features(silver_path=args.silver_path, gold_path=args.gold_path)
    if failed > 0:
        raise SystemExit(1)
    raise SystemExit(0)
