"""Audit qualite, securite et reproductibilite du depot FraudLens (H3)."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(".").resolve()


def main() -> int:
    errs: list[str] = []

    print("\n[1/9] Fichiers obligatoires...")
    required_files = [
        "README.md",
        "requirements.txt",
        "requirements-monitoring.txt",
        ".env.example",
        ".gitignore",
        "docker-compose.yml",
        "pytest.ini",
        "pyproject.toml",
        "dags/fraudlens_batch.py",
        "scripts/check_repo.ps1",
        "scripts/check_repo.py",
        "scripts/generate_figures.py",
        "src/features/transaction_features.py",
        "src/alerts/service.py",
        "src/alerts/explain.py",
        "src/api/app.py",
        "src/api/reset_admin_password.py",
        "src/api/setup_demo_accounts.py",
        "src/auth/app.py",
        "src/ui/app.py",
        "scripts/bench_api.py",
        "src/streaming/scoring_job.py",
        "src/streaming/cdc_bronze_job.py",
        "src/batch/run_batch.py",
        "src/models/select_production.py",
        "src/models/eval_full_test.py",
        "src/governance/db_roles.py",
        "src/governance/catalog.py",
        "src/governance/retention.py",
        "src/governance/erase.py",
        "docs/conformite_cahier.md",
        "docs/resultats.md",
        "docs/resultats_full_test.md",
        "docs/data_dictionary.md",
        "docs/catalog.md",
        "docs/securite.md",
        "docs/questions_jury.md",
        "docs/demo_checklist.md",
        "docs/captures_a_prendre.md",
        "docs/figures/SOURCES.md",
    ]
    missing_files = [f for f in required_files if not (ROOT / f).is_file()]
    if missing_files:
        errs.append(f"Fichiers obligatoires manquants : {missing_files}")
        print(f"  [ÉCHEC] Manquants : {missing_files}")
    else:
        print(f"  [OK] {len(required_files)}/{len(required_files)} fichiers obligatoires présents.")

    print("\n[2/9] Variables d'environnement lues dans le code vs .env.example...")
    env_example_vars: set[str] = set()
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            env_example_vars.add(s.split("=", 1)[0].strip())

    os_allowlist = {
        "JAVA_HOME",
        "HADOOP_HOME",
        "HOSTNAME",
        "PATH",
        "HOME",
        "PYTHONPATH",
        "AIRFLOW__CORE__FERNET_KEY",
    }
    env_pat = re.compile(
        r"""os\.(?:getenv|environ\.get)\(\s*["']([A-Z0-9_]+)["']|os\.environ\[\s*["']([A-Z0-9_]+)["']"""
    )
    missing_env: dict[str, list[str]] = {}
    for base in ("src", "scripts", "dags"):
        for py in sorted((ROOT / base).rglob("*.py")):
            txt = py.read_text(encoding="utf-8", errors="ignore")
            for m in env_pat.finditer(txt):
                v = m.group(1) or m.group(2)
                if v not in env_example_vars and v not in os_allowlist:
                    missing_env.setdefault(v, []).append(py.relative_to(ROOT).as_posix())
    comp_txt = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for m in re.finditer(r"\$\{([A-Z0-9_]+)(?::[-?][^}]*)?\}", comp_txt):
        v = m.group(1)
        if v not in env_example_vars and v not in os_allowlist:
            missing_env.setdefault(v, []).append("docker-compose.yml")
    if missing_env:
        errs.append(f"Variables absentes de .env.example : {sorted(missing_env.keys())}")
        print(f"  [ÉCHEC] Variables manquantes : {missing_env}")
    else:
        print(f"  [OK] Toutes les variables lues sont documentées dans .env.example ({len(env_example_vars)} clés).")

    print("\n[3/9] Validité des liens Markdown (README.md et docs/**/*.md)...")
    link_pat = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
    broken_links = []
    md_docs = [ROOT / "README.md"] + sorted((ROOT / "docs").rglob("*.md"))
    for md in md_docs:
        for line_no, line in enumerate(md.read_text(encoding="utf-8").splitlines(), 1):
            for m in link_pat.finditer(line):
                raw = m.group(1).strip()
                if raw.startswith(("http://", "https://", "mailto:", "#")):
                    continue
                target_part = raw.split("#", 1)[0]
                if not target_part:
                    continue
                if raw.startswith("file://") or not (md.parent / target_part).resolve().exists():
                    broken_links.append((md.relative_to(ROOT).as_posix(), line_no, raw))
    if broken_links:
        errs.append(f"Liens Markdown cassés : {broken_links[:10]}")
        print(f"  [ÉCHEC] {len(broken_links)} lien(s) cassé(s) : {broken_links[:10]}")
    else:
        print(f"  [OK] {len(md_docs)} documents Markdown vérifiés, 0 lien cassé.")

    print("\n[4/9] Absence d'occurrence résiduelle de l'ancien nom hors historique...")
    tracked_files = subprocess.check_output(["git", "ls-files"], text=True).splitlines()
    needle = "red" + "flag"
    legacy_hits = []
    for f in tracked_files:
        if f == "scripts/rename_mlflow.py":
            continue
        p = ROOT / f
        if not p.is_file():
            continue
        txt = p.read_text(encoding="utf-8", errors="ignore")
        for idx, line in enumerate(txt.splitlines(), 1):
            if needle in line.lower():
                legacy_hits.append(f"{f}:{idx}")
    if legacy_hits:
        errs.append(f"Occurrences {needle} résiduelles : {legacy_hits}")
        print(f"  [ÉCHEC] Occurrences trouvées : {legacy_hits}")
    else:
        print("  [OK] 0 occurrence résiduelle hors historique.")

    print("\n[5/9] Taille des fichiers versionnés (<= 20 Mo)...")
    max_bytes = 20 * 1024 * 1024
    large_files = []
    for f in tracked_files:
        p = ROOT / f
        if p.is_file() and p.stat().st_size > max_bytes:
            large_files.append((f, round(p.stat().st_size / (1024 * 1024), 2)))
    if large_files:
        errs.append(f"Fichiers > 20 Mo versionnés : {large_files}")
        print(f"  [ÉCHEC] Fichiers > 20 Mo : {large_files}")
    else:
        print(f"  [OK] {len(tracked_files)} fichiers suivis tous <= 20 Mo.")

    print("\n[6/9] Épinglage des dépendances (==)...")
    unpinned = []
    for req in ("requirements.txt", "requirements-monitoring.txt"):
        for idx, line in enumerate((ROOT / req).read_text(encoding="utf-8").splitlines(), 1):
            s = line.strip()
            if not s or s.startswith(("#", "-r", "--")):
                continue
            if "==" not in s:
                unpinned.append(f"{req}:{idx}:{s}")
    if unpinned:
        errs.append(f"Dépendances non épinglées : {unpinned}")
        print(f"  [ÉCHEC] Non épinglés : {unpinned}")
    else:
        print("  [OK] Toutes les dépendances de requirements.txt et requirements-monitoring.txt sont épinglées avec '=='.")

    print("\n[7/9] Recherche de secrets dans git log -p et docker inspect (noms de fichiers et règles uniquement)...")
    env_secret_line = re.compile(
        r"""^\s*([A-Z0-9_]*(?:PASSWORD|SECRET|TOKEN|FERNET_KEY|PRIVATE_KEY|API_KEY|HMAC_SECRET_KEY|ERASURE_HMAC_KEY))\s*=\s*([^\s"'`#]+)\s*$"""
    )
    private_key_hdr = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")

    def _is_safe(v: str) -> bool:
        low = v.strip("\"'").lower()
        return (
            len(low) < 8
            or low.startswith(("change_me", "${", "$", "%", "<"))
            or any(
                tok in low
                for tok in (
                    "change_me",
                    "dev_",
                    "bad_",
                    "fake",
                    "dummy",
                    "example",
                    "placeholder",
                    "fraudlens_dev_",
                )
            )
            or low.startswith(needle)
        )

    git_secret_hits = []
    proc = subprocess.Popen(
        ["git", "log", "-p", "--no-color"],
        stdout=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="ignore",
    )
    cur_commit, cur_file = "", ""
    assert proc.stdout is not None
    for line in proc.stdout:
        if line.startswith("commit "):
            cur_commit = line.strip().split()[1][:8]
        elif line.startswith("+++ b/"):
            cur_file = line[6:].strip()
        elif line.startswith("+") and not line.startswith("+++"):
            body = line[1:]
            if private_key_hdr.search(body) and cur_file not in ("scripts/check_repo.ps1", "scripts/check_repo.py"):
                git_secret_hits.append((cur_commit, cur_file, "PRIVATE_KEY_HEADER"))
            m = env_secret_line.match(body)
            if m and not _is_safe(m.group(2)):
                git_secret_hits.append((cur_commit, cur_file, m.group(1)))
    proc.wait()

    docker_secret_hits = []
    imgs = subprocess.check_output(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"], text=True).splitlines()
    for img in sorted(set(imgs)):
        if "<none>" in img:
            continue
        data = json.loads(subprocess.check_output(["docker", "inspect", img], text=True))
        cfg = data[0].get("Config", {}) if data else {}
        for e in cfg.get("Env") or []:
            if "=" in e:
                k, v = e.split("=", 1)
                if any(t in k.upper() for t in ("PASSWORD", "SECRET", "TOKEN", "FERNET")) and "GPG_KEY" not in k.upper():
                    if v and not _is_safe(v) and not k.startswith("MINIO_"):
                        docker_secret_hits.append((img, f"Env:{k}"))

    if git_secret_hits or docker_secret_hits:
        errs.append(f"Secrets détectés : git={git_secret_hits}, docker={docker_secret_hits}")
        print(f"  [ÉCHEC] git={git_secret_hits}, docker={docker_secret_hits}")
    else:
        print(f"  [OK] git log -p : 0 secret | docker inspect ({len(imgs)} images) : 0 secret applicatif.")

    if errs:
        print("\nRÉSUMÉ : ÉCHEC(S) DÉTECTÉ(S) :")
        for e in errs:
            print(" -", e)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
