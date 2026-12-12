"""Script de renommage MLflow pour la migration RedFlag -> FraudLens.

Utilise exclusivement les API de renommage officielles de MLflow
(`rename_experiment` et `rename_registered_model`) afin de préserver
intégralement les runs, métriques, artefacts et versions existantes.
"""

import argparse
import os
import sys
from dotenv import load_dotenv

load_dotenv()


def rename_mlflow_entities(
    tracking_uri: str,
    old_experiment: str = "redflag-fraud",
    new_experiment: str = "fraudlens",
    old_model: str = "redflag-fraud-detector",
    new_model: str = "fraudlens-detector",
) -> int:
    """Renomme l'expérience et le modèle enregistré dans MLflow sans perte de runs."""
    try:
        import mlflow
        from mlflow.tracking import MlflowClient
    except ImportError:
        print("[ÉCHEC] Le package 'mlflow' n'est pas installé dans cet environnement Python.")
        return 1

    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient()

    # 1. Renommage de l'expérience MLflow
    exp_old = client.get_experiment_by_name(old_experiment)
    exp_new = client.get_experiment_by_name(new_experiment)

    if exp_old is not None and exp_new is None:
        client.rename_experiment(exp_old.experiment_id, new_experiment)
        print(
            f"[OK] Expérience renommée : '{old_experiment}' (id={exp_old.experiment_id}) -> '{new_experiment}'"
        )
    elif exp_new is not None:
        print(f"[OK] L'expérience '{new_experiment}' existe déjà (id={exp_new.experiment_id}).")
    else:
        print(f"[INFO] Aucune expérience '{old_experiment}' ou '{new_experiment}' trouvée sur {tracking_uri}.")

    # 2. Renommage du modèle enregistré dans le Model Registry
    try:
        client.get_registered_model(old_model)
        try:
            client.get_registered_model(new_model)
            print(f"[INFO] Le modèle '{new_model}' existe déjà ; '{old_model}' non renommé.")
        except Exception:
            client.rename_registered_model(name=old_model, new_name=new_model)
            print(f"[OK] Modèle enregistré renommé : '{old_model}' -> '{new_model}'")
    except Exception:
        try:
            client.get_registered_model(new_model)
            print(f"[OK] Le modèle '{new_model}' existe déjà dans le registre.")
        except Exception:
            print(f"[INFO] Aucun modèle '{old_model}' ou '{new_model}' trouvé dans le registre.")

    return 0


def parse_args():
    parser = argparse.ArgumentParser(description="Renommage des entités MLflow RedFlag -> FraudLens")
    default_uri = os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    parser.add_argument("--tracking-uri", type=str, default=default_uri)
    parser.add_argument("--old-experiment", type=str, default="redflag-fraud")
    parser.add_argument("--new-experiment", type=str, default="fraudlens")
    parser.add_argument("--old-model", type=str, default="redflag-fraud-detector")
    parser.add_argument("--new-model", type=str, default="fraudlens-detector")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    raise SystemExit(
        rename_mlflow_entities(
            tracking_uri=args.tracking_uri,
            old_experiment=args.old_experiment,
            new_experiment=args.new_experiment,
            old_model=args.old_model,
            new_model=args.new_model,
        )
    )
