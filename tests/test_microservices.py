"""Tests de structure des micro-services Dockerisés et scripts d'exploitation."""

from pathlib import Path
import re


def test_docker_compose_defines_isolated_microservices_on_loopback():
    """Vérifie la séparation en micro-services Docker et l'exposition stricte sur 127.0.0.1."""
    text = Path("docker-compose.yml").read_text(encoding="utf-8")

    expected_services = [
        "kafka:",
        "postgres:",
        "airflow-postgres:",
        "airflow-init:",
        "airflow-webserver:",
        "airflow-scheduler:",
        "debezium-connect:",
        "grafana:",
        "api:",
        "ui:",
        "scoring:",
        "cdc-job:",
    ]
    for svc in expected_services:
        assert svc in text, f"Micro-service manquant dans docker-compose.yml : {svc}"

    # Tous les ports publiés sur l'hôte doivent être liés exclusivement à 127.0.0.1
    port_lines = [line.strip() for line in text.splitlines() if re.search(r'^\s*-\s*["\']?.*:\d+["\']?$', line)]
    published = [line for line in port_lines if re.search(r":\d+:\d+", line)]
    assert len(published) >= 6
    for p in published:
        assert "127.0.0.1:" in p, f"Port publié hors 127.0.0.1 : {p}"

    assert Path("docker/runtime/Dockerfile").exists()
    assert Path("docker/ui/Dockerfile").exists()
    assert Path("docker/airflow/Dockerfile").exists()


def test_dev_and_demo_scripts_support_microservice_profiles():
    """Vérifie les profils micro-services dans dev.ps1 et le script unifié demo.ps1."""
    dev_text = Path("scripts/dev.ps1").read_text(encoding="utf-8")
    for profile in ("base", "airflow", "cdc", "bi", "app", "streaming", "all"):
        assert f'"{profile}"' in dev_text

    demo_path = Path("scripts/demo.ps1")
    assert demo_path.exists()
    demo_text = demo_path.read_text(encoding="utf-8")
    assert "scripts.reset_demo" in demo_text
    assert "--confirm" in demo_text
    assert "src.ingestion.producer" in demo_text
    assert "create_admin" in demo_text
    assert "-Rapide" in demo_text or "[switch]$Rapide" in demo_text
    assert "--no-recreate" in demo_text
    assert not re.search(r"docker\s+compose\b[^\n]*--build", demo_text)
    assert "8.0" in demo_text and "AvailableFreeSpace" in demo_text
    assert "AvailablePhysicalMemory" in demo_text


def test_spark_local_dir_uses_repo_tmp_and_cleans_old_entries(tmp_path: Path, monkeypatch):
    """Vérifie que spark.local.dir cible .spark_tmp/ et purge les dossiers > 1 jour au démarrage."""
    import os
    import time
    from src.streaming import spark_session

    monkeypatch.delenv("SPARK_LOCAL_DIR", raising=False)
    resolved = spark_session._resolve_spark_local_base()
    assert resolved.name == ".spark_tmp"
    assert resolved.exists()

    old_dir = tmp_path / "run_old"
    fresh_dir = tmp_path / "run_fresh"
    old_dir.mkdir()
    fresh_dir.mkdir()
    (old_dir / "blockmgr.tmp").write_text("stale", encoding="utf-8")
    (fresh_dir / "blockmgr.tmp").write_text("active", encoding="utf-8")

    past = time.time() - 90000
    os.utime(old_dir, (past, past))
    removed = spark_session.cleanup_old_spark_tmp(tmp_path, max_age_seconds=86400)
    assert removed == 1
    assert not old_dir.exists()
    assert fresh_dir.exists()
