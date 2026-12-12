"""Script d'échantillonnage systématique du jeu de données PaySim.

Extrait 1 ligne sur N (--every, défaut 10) pour conserver l'intégralité
de l'étendue temporelle (step 1 à 743) nécessaire au futur découpage temporel
(train / validation / test).
"""

import argparse
import os
import time
import pandas as pd


def make_systematic_sample(
    source_path: str,
    target_path: str,
    every: int = 10,
    chunk_size: int = 50000,
) -> None:
    """Effectue un échantillonnage systématique (1 ligne sur every) par blocs."""
    if not os.path.exists(source_path):
        raise FileNotFoundError(f"Fichier source PaySim introuvable : {source_path}")

    if every < 1:
        raise ValueError(f"Le paramètre --every doit être >= 1 (reçu : {every})")

    os.makedirs(os.path.dirname(os.path.abspath(target_path)), exist_ok=True)

    print(f"Démarrage de l'échantillonnage systématique (1 ligne sur {every})...")
    print(f"Source : {source_path}")
    print(f"Cible  : {target_path}")

    total_read = 0
    total_sampled = 0
    total_fraud = 0

    first_chunk = True
    start_time = time.time()

    # Si le fichier cible existe déjà, on le remplace
    if os.path.exists(target_path):
        os.remove(target_path)

    # Lecture par blocs pour ne pas saturer la mémoire RAM (fichier original ~500 Mo)
    for chunk in pd.read_csv(source_path, chunksize=chunk_size):
        chunk_len = len(chunk)
        total_read += chunk_len

        # Échantillonnage systématique : 1 ligne sur N
        sampled_chunk = chunk.iloc[::every].copy()
        sampled_len = len(sampled_chunk)
        total_sampled += sampled_len

        if "isFraud" in sampled_chunk.columns:
            total_fraud += int(sampled_chunk["isFraud"].sum())

        # Écriture progressive vers le fichier cible
        mode = "w" if first_chunk else "a"
        sampled_chunk.to_csv(target_path, mode=mode, index=False, header=first_chunk)
        first_chunk = False

    elapsed = time.time() - start_time
    fraud_rate = (total_fraud / total_sampled * 100) if total_sampled > 0 else 0.0

    print("\n" + "=" * 65)
    print("📊 BILAN DE L'ÉCHANTILLONNAGE SYSTÉMATIQUE PAYSIM")
    print("=" * 65)
    print(f"• Lignes lues dans la source      : {total_read:,}")
    print(f"• Lignes échantillonnées (1/{every})  : {total_sampled:,}")
    print(f"• Nombre de fraudes conservées    : {total_fraud:,} ({fraud_rate:.3f}%)")
    print(f"• Fichier généré                  : {target_path}")
    print(f"• Temps d'exécution               : {elapsed:.2f} secondes")
    print("=" * 65 + "\n")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Générateur d'échantillon systématique PaySim (1 ligne sur N)"
    )
    default_source = "data/raw/paysim.csv"
    default_target = "data/raw/paysim_sample.csv"

    parser.add_argument(
        "--source",
        type=str,
        default=default_source,
        help=f"Chemin vers le fichier PaySim complet (défaut : {default_source})",
    )
    parser.add_argument(
        "--target",
        type=str,
        default=default_target,
        help=f"Chemin de destination de l'échantillon (défaut : {default_target})",
    )
    parser.add_argument(
        "--every",
        type=int,
        default=10,
        help="Pas de sélection systématique (1 ligne sur N, défaut : 10)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=50000,
        help="Taille des blocs de lecture CSV (défaut : 50000)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    make_systematic_sample(
        source_path=args.source,
        target_path=args.target,
        every=args.every,
        chunk_size=args.chunk_size,
    )

