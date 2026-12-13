"""Contrôle d'intégrité, de réconciliation et de latence de la table Gold Scores (Voie Rapide).

Affiche explicitement [OK] / [ÉCHEC] pour chaque contrôle et termine avec un code
de sortie non nul dès qu'au moins un contrôle échoue :
1. Présence et volumétrie de lakehouse/gold/scores (et absence d'IDs en clair dans speed/invalid).
2. Unicité stricte sur transaction_id (zéro doublon).
3. Gouvernance RGPD (aucune colonne d'identité en clair, HMAC SHA-256 hex 64 car., label_vrai isolé).
4. Réconciliation stricte voie rapide vs batch (lakehouse/gold/features scoré avec le même modèle
   MLflow) : écart maximal < 1e-6, avec affichage du nombre de lignes comparées et de l'écart max.
5. Répartition des décisions à 3 niveaux et latence de bout en bout (médiane, 95e centile, maximum en secondes).
"""

import argparse
import json
import os
import sys
from typing import Optional

from dotenv import load_dotenv
import numpy as np
import pandas as pd

from src.models.evaluate import metrics_at_threshold
from src.streaming.scoring_job import load_registered_model_bundle, score_features_matrix

load_dotenv()


def count_topic_messages(topic: str, bootstrap_servers: str) -> int:
    """Compte le nombre total de messages présents dans toutes les partitions d'un topic Kafka."""
    from confluent_kafka import Consumer, TopicPartition

    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"fraudlens-check-scores-count-{os.getpid()}",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    try:
        meta = consumer.list_topics(topic=topic, timeout=10.0)
        topic_meta = meta.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Topic Kafka introuvable : {topic}")
        total = 0
        for part_id in topic_meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, part_id), timeout=10.0)
            if high > low:
                total += int(high - low)
        return total
    finally:
        consumer.close()


def load_delta_commit_timings(scores_path: str) -> dict[int, float]:
    """Charge les durées mesurées de commit Delta (ms) par batch_id depuis _delta_commit_timings.jsonl."""
    timings_file = os.path.join(scores_path, "_delta_commit_timings.jsonl")
    if not os.path.exists(timings_file):
        return {}
    by_batch: dict[int, float] = {}
    with open(timings_file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                if "batch_id" in rec and "delta_commit_ms" in rec:
                    by_batch[int(rec["batch_id"])] = float(rec["delta_commit_ms"])
            except Exception:
                continue
    return by_batch


def check_scores(
    scores_path: str,
    gold_path: str,
    invalid_path: str,
    tracking_uri: str,
    model_name: str,
    model_alias: Optional[str] = None,
    tolerance: float = 1e-6,
    save_summary: Optional[str] = None,
    compare_summary: Optional[str] = None,
    topic: Optional[str] = None,
    bootstrap_servers: Optional[str] = None,
) -> int:
    """Exécute tous les contrôles sur lakehouse/gold/scores et retourne le nombre d'échecs."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from src.streaming.spark_session import get_spark

    failures = 0
    spark = get_spark(app_name="FraudLens-Check-Scores")

    print("\n" + "=" * 90)
    print("CONTROLE DE LA VOIE RAPIDE : LAKEHOUSE/GOLD/SCORES (FRAUDLENS)")
    print("=" * 90)

    if not os.path.exists(scores_path) or not DeltaTable.isDeltaTable(spark, scores_path):
        print(f"[ÉCHEC] Table Delta des scores introuvable : {scores_path}")
        return 1

    scores_df = spark.read.format("delta").load(scores_path)
    if model_alias:
        scores_df = scores_df.filter(F.col("model_alias") == model_alias)

    total_rows = scores_df.count()
    if total_rows > 0:
        print(f"[OK] Nombre de lignes de scores : {total_rows:,}")
    else:
        print("[ÉCHEC] La table des scores est vide (0 ligne).")
        return 1

    if topic:
        servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        try:
            topic_count = count_topic_messages(topic, servers)
            if total_rows == topic_count:
                print(f"[OK] Complétude vs topic Kafka ({topic}) : {total_rows:,} == {topic_count:,} messages.")
            else:
                print(
                    f"[ÉCHEC] Écart de complétude vs topic Kafka ({topic}) : "
                    f"{total_rows:,} lignes scorées vs {topic_count:,} messages dans le topic."
                )
                failures += 1
        except Exception as exc:
            print(f"[ÉCHEC] Impossible de compter les messages du topic {topic} : {exc}")
            failures += 1

    # 1. Absence de doublon sur transaction_id
    distinct_tx = scores_df.select("transaction_id").distinct().count()
    if distinct_tx == total_rows:
        print(f"[OK] Aucun doublon sur transaction_id ({distinct_tx:,} identifiants distincts).")
    else:
        print(f"[ÉCHEC] Doublons détectés sur transaction_id : {total_rows} lignes vs {distinct_tx} distincts.")
        failures += 1

    # 1b. Versions de modèle et de seuils (settings_version) présentes dans gold/scores
    sv_col = F.col("settings_version") if "settings_version" in scores_df.columns else F.lit(None).cast("int")
    version_rows = (
        scores_df.groupBy("model_alias", "model_version", sv_col.alias("settings_version"))
        .count().orderBy("model_alias", "model_version", "settings_version").collect()
    )
    print("--- VERSIONS PRÉSENTES DANS GOLD/SCORES (model_alias, model_version, settings_version) ---")
    for vr in version_rows:
        print(f"    alias={vr['model_alias']} | model_version=v{vr['model_version']} | "
              f"settings_version={vr['settings_version']} | lignes={vr['count']:,}")
    if model_alias:
        import mlflow
        from mlflow.tracking import MlflowClient

        mlflow.set_tracking_uri(tracking_uri)
        expected_version = str(MlflowClient().get_model_version_by_alias(model_name, model_alias).version)
        all_versions = sorted({str(vr["model_version"]) for vr in version_rows})
        all_table_aliases = sorted(
            r["model_alias"] for r in spark.read.format("delta").load(scores_path)
            .select("model_alias").distinct().collect()
        )
        if all_versions == [expected_version] and all_table_aliases == [model_alias]:
            print(f"[OK] gold/scores ne contient que {model_name}@{model_alias} (v{expected_version}).")
        else:
            print(f"[ÉCHEC] gold/scores contient d'autres modèles : alias={all_table_aliases}, "
                  f"versions={all_versions} (attendu {model_alias} v{expected_version}).")
            failures += 1

    # 2. Gouvernance RGPD et séparation label_vrai
    clear_cols = {"nameOrig", "nameDest"}.intersection(set(scores_df.columns))
    bad_hmac = scores_df.filter(
        F.col("customer_pseudo_id").isNull()
        | (~F.col("customer_pseudo_id").rlike("^[0-9a-f]{64}$"))
    ).count()
    has_label_vrai = "label_vrai" in scores_df.columns

    if not clear_cols and bad_hmac == 0 and has_label_vrai:
        print("[OK] Aucune colonne d'identité en clair, HMAC hex 64 car. valide et colonne 'label_vrai' présente.")
    else:
        print(
            f"[ÉCHEC] Gouvernance invalide (clear_cols={clear_cols}, bad_hmac={bad_hmac}, label_vrai={has_label_vrai})."
        )
        failures += 1

    # Vérification de speed/invalid s'il existe
    if os.path.exists(invalid_path) and DeltaTable.isDeltaTable(spark, invalid_path):
        inv_df = spark.read.format("delta").load(invalid_path)
        inv_cnt = inv_df.count()
        inv_clear = {"nameOrig", "nameDest", "_raw_value"}.intersection(set(inv_df.columns))
        if not inv_clear:
            print(f"[OK] Table '{invalid_path}' : {inv_cnt} ligne(s) invalide(s), aucune colonne d'identité en clair.")
        else:
            print(f"[ÉCHEC] Identifiants/JSON brut présents dans '{invalid_path}' : {inv_clear}")
            failures += 1
    else:
        print(f"[OK] Table '{invalid_path}' absente (0 message invalide reçu).")

    # 3. Réconciliation voie rapide vs batch sur lakehouse/gold/features
    if not os.path.exists(gold_path) or not DeltaTable.isDeltaTable(spark, gold_path):
        print(f"[ÉCHEC] Table Gold Features introuvable pour la réconciliation : {gold_path}")
        failures += 1
    else:
        gold_df = spark.read.format("delta").load(gold_path)
        scores_pdf = scores_df.toPandas()
        aliases_present = sorted(scores_pdf["model_alias"].dropna().unique().tolist())

        for alias_val in aliases_present:
            sub_scores = scores_pdf[scores_pdf["model_alias"] == alias_val].copy()
            bundle = load_registered_model_bundle(
                tracking_uri=tracking_uri,
                model_name=model_name,
                model_alias=alias_val,
            )
            active_features = bundle["active_features"]
            tx_ids = sub_scores["transaction_id"].tolist()

            matched_gold_pdf = (
                gold_df.filter(F.col("transaction_id").isin(tx_ids))
                .select("transaction_id", *active_features)
                .toPandas()
            )
            merged = sub_scores[["transaction_id", "score"]].merge(
                matched_gold_pdf, on="transaction_id", how="inner"
            )
            n_compared = len(merged)

            if n_compared == 0:
                print(f"[ÉCHEC] Réconciliation ({model_name}@{alias_val}) : 0 transaction commune trouvée dans Gold Features.")
                failures += 1
                continue

            batch_scores = score_features_matrix(
                bundle["model"],
                bundle["algo"],
                merged[active_features].values.astype(float),
            )
            diffs = np.abs(merged["score"].values.astype(float) - batch_scores)
            max_diff = float(np.max(diffs))

            if max_diff < tolerance and n_compared == len(sub_scores):
                print(
                    f"[OK] Réconciliation voie rapide / batch ({model_name}@{alias_val}, v{bundle['version']}) : "
                    f"{n_compared:,} lignes comparées | écart maximal = {max_diff:.3e} (< {tolerance:.0e})."
                )
            elif max_diff < tolerance:
                print(
                    f"[ÉCHEC] Réconciliation partielle ({model_name}@{alias_val}) : "
                    f"{n_compared:,}/{len(sub_scores):,} lignes trouvées dans Gold (écart max = {max_diff:.3e})."
                )
                failures += 1
            else:
                print(
                    f"[ÉCHEC] Écart voie rapide / batch excessif ({model_name}@{alias_val}) : "
                    f"{n_compared:,} lignes comparées | écart maximal = {max_diff:.3e} (>= {tolerance:.0e})."
                )
                failures += 1

    # 4. Répartition des décisions, matrices de confusion par niveau et latence (en secondes)
    select_cols = [
        "score", "decision", "label_vrai", "latency_ms", "produced_at", "model_alias", "model_version"
    ]
    if "job_started_at" in scores_df.columns:
        select_cols.append("job_started_at")
    scores_pdf = scores_df.select(*select_cols).toPandas()
    print("\n--- RÉPARTITION DES DÉCISIONS (VOIE RAPIDE) ---")
    dec_rows = []
    for dec_name, grp in scores_pdf.groupby("decision"):
        cnt = len(grp)
        norm = int((grp["label_vrai"] == 0).sum())
        fraud = int((grp["label_vrai"] == 1).sum())
        dec_rows.append({
            "decision": dec_name,
            "transactions": cnt,
            "part_%": round(cnt / len(scores_pdf) * 100.0, 2),
            "normales_(label_vrai=0)": norm,
            "fraudes_(label_vrai=1)": fraud,
        })
    dec_df = pd.DataFrame(dec_rows).sort_values("transactions", ascending=False)
    print(dec_df.to_string(index=False))

    if save_summary:
        os.makedirs(os.path.dirname(save_summary) or ".", exist_ok=True)
        with open(save_summary, "w", encoding="utf-8") as f:
            json.dump({
                "alias": model_alias or ",".join(sorted(scores_pdf["model_alias"].dropna().unique().tolist())),
                "total": len(scores_pdf),
                "decisions": dec_df.to_dict(orient="records"),
            }, f, indent=2, ensure_ascii=False)

    if compare_summary and os.path.exists(compare_summary):
        with open(compare_summary, "r", encoding="utf-8") as f:
            prev_summary = json.load(f)
        prev_alias = prev_summary["alias"]
        curr_alias = model_alias or ",".join(sorted(scores_pdf["model_alias"].dropna().unique().tolist()))
        prev_map = {r["decision"]: r for r in prev_summary["decisions"]}
        curr_map = {r["decision"]: r for r in dec_df.to_dict(orient="records")}
        all_decs = ["laisser passer", "vérifier", "bloquer simulé"]
        cmp_rows = []
        for d in all_decs:
            p = prev_map.get(d, {})
            c = curr_map.get(d, {})
            cmp_rows.append({
                "decision": d,
                f"{prev_alias}_tx": p.get("transactions", 0),
                f"{prev_alias}_%": p.get("part_%", 0.0),
                f"{prev_alias}_norm": p.get("normales_(label_vrai=0)", 0),
                f"{prev_alias}_fraudes": p.get("fraudes_(label_vrai=1)", 0),
                f"{curr_alias}_tx": c.get("transactions", 0),
                f"{curr_alias}_%": c.get("part_%", 0.0),
                f"{curr_alias}_norm": c.get("normales_(label_vrai=0)", 0),
                f"{curr_alias}_fraudes": c.get("fraudes_(label_vrai=1)", 0),
            })
        print(f"\n--- COMPARAISON CÔTE À CÔTE DES DÉCISIONS ({prev_alias} vs {curr_alias}) ---")
        print(pd.DataFrame(cmp_rows).to_string(index=False))

    # Matrices de confusion à chaque niveau (seuil bas = vérifier+, seuil haut = bloquer simulé)
    y_true_arr = scores_pdf["label_vrai"].astype(int).values
    scores_arr = scores_pdf["score"].astype(float).values
    if np.sum(y_true_arr == 1) > 0:
        aliases_in_scores = sorted(scores_pdf["model_alias"].dropna().unique().tolist())
        cm_rows = []
        for alias_val in aliases_in_scores:
            b = load_registered_model_bundle(tracking_uri, model_name, alias_val)
            mask = (scores_pdf["model_alias"] == alias_val).values
            y_sub = y_true_arr[mask]
            s_sub = scores_arr[mask]
            for level_name, thr in [
                ("Niveau bas (vérifier + bloquer)", b["low_threshold"]),
                ("Niveau haut (bloquer simulé)", b["high_threshold"]),
            ]:
                m = metrics_at_threshold(y_sub, s_sub, thr)
                cm = m["confusion_matrix"]
                cm_rows.append({
                    "alias": alias_val,
                    "niveau": level_name,
                    "seuil": round(thr, 6),
                    "TN": cm["tn"],
                    "FP": cm["fp"],
                    "FN": cm["fn"],
                    "TP": cm["tp"],
                    "precision": round(m["precision"], 4),
                    "recall": round(m["recall"], 4),
                })
        print("\n--- MATRICE DE CONFUSION À CHAQUE NIVEAU ---")
        print(pd.DataFrame(cm_rows).to_string(index=False))

    print("\n--- LATENCE JUSQU'AU SCORING (produced_at -> scored_at, en secondes) ---")
    n_replayed = detect_replay_count(scores_pdf)
    if n_replayed > 0:
        print(
            f"latence non applicable (rejeu) — {n_replayed:,} message(s) avec produced_at antérieur au démarrage du job."
        )
    else:
        lat_s = scores_pdf["latency_ms"].astype(float).values / 1000.0
        p50_s = float(np.percentile(lat_s, 50))
        p95_s = float(np.percentile(lat_s, 95))
        max_s = float(np.max(lat_s))
        print(f"• Médiane (p50)     : {p50_s:.3f} s")
        print(f"• 95e centile (p95) : {p95_s:.3f} s")
        print(f"• Maximum (max)     : {max_s:.3f} s")

        delta_timings = load_delta_commit_timings(scores_path)
        if delta_timings and "batch_id" in scores_pdf.columns:
            commit_ms = scores_pdf["batch_id"].map(lambda b: delta_timings.get(int(b), 0.0) if pd.notna(b) else 0.0)
            lat_delta_s = (scores_pdf["latency_ms"].astype(float).values + commit_ms.values) / 1000.0
            print("\n--- LATENCE JUSQU'À DELTA (scored_at + durée mesurée du commit Delta, en secondes) ---")
            print(f"• Médiane (p50)     : {float(np.percentile(lat_delta_s, 50)):.3f} s")
            print(f"• 95e centile (p95) : {float(np.percentile(lat_delta_s, 95)):.3f} s")
            print(f"• Maximum (max)     : {float(np.max(lat_delta_s)):.3f} s")
            print(f"• Durée commit Delta moyenne : {float(np.mean(list(delta_timings.values()))) / 1000.0:.3f} s")

        try:
            from src.common.db import get_connection
            tx_ids = scores_pdf["transaction_id"].dropna().astype(str).tolist()
            if tx_ids:
                with get_connection(role="scoring") as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT transaction_id, created_at FROM alerts WHERE transaction_id = ANY(%s)",
                            (tx_ids,),
                        )
                        rows = cur.fetchall()
                if rows:
                    alert_df = pd.DataFrame(rows, columns=["transaction_id", "alert_created_at"])
                    merged_alerts = scores_pdf[["transaction_id", "produced_at"]].merge(
                        alert_df, on="transaction_id", how="inner"
                    )
                    if not merged_alerts.empty:
                        prod_ts = pd.to_datetime(merged_alerts["produced_at"], utc=True)
                        alert_ts = pd.to_datetime(merged_alerts["alert_created_at"], utc=True)
                        lat_alert_s = (alert_ts - prod_ts).dt.total_seconds().values
                        print("\n--- LATENCE JUSQU'À L'ALERTE (produced_at -> alerts.created_at, en secondes) ---")
                        print(f"• Alertes appariées : {len(lat_alert_s):,}")
                        print(f"• Médiane (p50)     : {float(np.percentile(lat_alert_s, 50)):.3f} s")
                        print(f"• 95e centile (p95) : {float(np.percentile(lat_alert_s, 95)):.3f} s")
                        print(f"• Maximum (max)     : {float(np.max(lat_alert_s)):.3f} s")
        except Exception:
            pass

    print("\n" + "=" * 90)
    if failures == 0:
        print("[OK] Tous les contrôles de la voie rapide (gold/scores) ont réussi.")
    else:
        print(f"[ÉCHEC] {failures} contrôle(s) de la voie rapide ont échoué.")
    print("=" * 90 + "\n")
    return failures


def detect_replay_count(scores_pdf: pd.DataFrame) -> int:
    """Retourne le nombre de messages dont produced_at est antérieur au démarrage du job."""
    if "job_started_at" not in scores_pdf.columns or scores_pdf["job_started_at"].isna().all():
        return 0
    prod = pd.to_datetime(scores_pdf["produced_at"], utc=True)
    started = pd.to_datetime(scores_pdf["job_started_at"], utc=True)
    return int((prod < started).sum())


def parse_args():
    parser = argparse.ArgumentParser(description="Contrôle qualité et réconciliation des scores streaming")
    parser.add_argument("--scores-path", type=str, default=os.getenv("SCORES_DELTA_PATH", "lakehouse/gold/scores"))
    parser.add_argument("--gold-path", type=str, default=os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features"))
    parser.add_argument("--invalid-path", type=str, default=os.getenv("SPEED_INVALID_PATH", "lakehouse/speed/invalid"))
    parser.add_argument("--tracking-uri", type=str, default=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    parser.add_argument("--model-name", type=str, default="fraudlens-detector")
    parser.add_argument("--model-alias", type=str, default=None)
    parser.add_argument("--tolerance", type=float, default=1e-6)
    parser.add_argument("--save-summary", type=str, default=None)
    parser.add_argument("--compare-summary", type=str, default=None)
    parser.add_argument("--topic", type=str, default=None, help="Topic Kafka pour vérifier le nombre de messages vs lignes scorées")
    parser.add_argument("--bootstrap-servers", type=str, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    n_fail = check_scores(
        scores_path=args.scores_path,
        gold_path=args.gold_path,
        invalid_path=args.invalid_path,
        tracking_uri=args.tracking_uri,
        model_name=args.model_name,
        model_alias=args.model_alias,
        tolerance=args.tolerance,
        save_summary=args.save_summary,
        compare_summary=args.compare_summary,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
    )
    if n_fail > 0:
        sys.exit(1)
