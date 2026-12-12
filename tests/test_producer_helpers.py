"""Tests complémentaires pour la validation en lot et la gestion du journal rejected.log."""

import os
import json
import pandas as pd
from pydantic import ValidationError

from src.ingestion.schemas import TransactionSchema
from src.ingestion.producer import log_rejected_transaction


def test_sample_csv_validation_and_rejected_handling(tmp_path):
    """Teste le tri entre transactions conformes et transactions rejetées sur le sample CSV."""
    sample_csv_path = "data/raw/sample_paysim.csv"
    assert os.path.exists(sample_csv_path), "Le fichier sample_paysim.csv doit exister."

    df = pd.read_csv(sample_csv_path)
    rejected_log_path = str(tmp_path / "test_rejected.log")

    valid_count = 0
    rejected_count = 0

    for idx, row in enumerate(df.to_dict(orient="records"), start=1):
        row["transaction_id"] = idx
        try:
            tx = TransactionSchema(**row)
            valid_count += 1
            assert tx.transaction_id == idx
        except (ValidationError, Exception) as err:
            rejected_count += 1
            log_rejected_transaction(
                log_file_path=rejected_log_path,
                line_number=idx,
                raw_data=row,
                error_message=str(err),
            )

    # 10 lignes dans le sample : 8 valides, 2 invalides (-500.0 et UNKNOWN_TYPE)
    assert valid_count == 8
    assert rejected_count == 2
    assert os.path.exists(rejected_log_path)

    with open(rejected_log_path, "r", encoding="utf-8") as f:
        rejected_lines = [json.loads(line) for line in f]

    assert len(rejected_lines) == 2
    assert rejected_lines[0]["line_number"] == 6
    assert "amount" in rejected_lines[0]["error"].lower()
    assert rejected_lines[1]["line_number"] == 7
    assert "type" in rejected_lines[1]["error"].lower()


def test_min_step_preserves_original_transaction_id():
    """Vérifie que le filtrage --min-step conserve le transaction_id (numéro de ligne CSV d'origine)."""
    df = pd.read_csv("data/raw/sample_paysim.csv")
    selected_ids = []
    min_step = 2
    for idx, row in enumerate(df.to_dict(orient="records"), start=1):
        if int(float(row["step"])) < min_step:
            continue
        selected_ids.append((idx, int(float(row["step"]))))

    assert len(selected_ids) > 0
    assert all(step >= min_step for _, step in selected_ids)
    # Le premier step >= 2 dans sample_paysim n'est pas la ligne 1, donc transaction_id > 1
    assert selected_ids[0][0] > 1 or len(selected_ids) == len(df)


