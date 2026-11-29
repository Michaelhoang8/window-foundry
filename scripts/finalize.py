"""Verify retained hashes and evidence, then write a compact artifact inventory."""

import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.verify import read, verify


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    evidence = ROOT / "docs/validation/qualification"
    reports = []
    for name in [
        "before-commit-recovery",
        "after-commit-recovery",
        "recovered-stress",
        "replayed-stress",
        "ordered",
    ]:
        side = evidence / (name + "-late-topic.json.gz")
        actual = verify(
            read(evidence / (name + ".json.gz")), side=read(side) if side.exists() else None
        )
        retained = read(evidence / (name + "-oracle.json"))
        if actual != retained:
            raise ValueError("Retained independent report differs: " + name)
        reports.append(name)
    hosted = ROOT / "docs/validation/ci/qualification"
    if hosted.exists():
        for name in [
            "before-commit-recovery",
            "after-commit-recovery",
            "recovered-stress",
            "replayed-stress",
            "ordered",
        ]:
            side = hosted / (name + "-late-topic.json.gz")
            actual = verify(
                read(hosted / (name + ".json.gz")), side=read(side) if side.exists() else None
            )
            if actual != read(hosted / (name + "-oracle.json")):
                raise ValueError("Hosted independent report differs: " + name)
            reports.append("hosted/" + name)
    browser = ROOT / "docs/validation/browser-study.json.gz"
    if browser.exists():
        actual = verify(
            read(browser), side=read(ROOT / "docs/validation/browser-late-topic.json.gz")
        )
        if actual != read(ROOT / "docs/validation/browser-oracle.json"):
            raise ValueError("Browser independent report differs")
        reports.append("browser-study")
    screenshots = ROOT / "docs/screenshots/manifest.json"
    if screenshots.exists():
        for item in read(screenshots)["screenshots"]:
            path = ROOT / item["file"]
            if path.stat().st_size != item["bytes"] or digest(path) != item["sha256"]:
                raise ValueError("Screenshot bytes differ: " + item["file"])
    source = ROOT / "sources/eccc"
    manifest = read(source / "manifest.json")
    for row in manifest["metadata"] + manifest["pages"]:
        path = source / row["file"]
        if digest(path) != row["sha256"] or path.stat().st_size != row["bytes"]:
            raise ValueError("Publisher bytes differ: " + row["file"])
    fonts = ROOT / "web/fonts"
    for row in read(fonts / "provenance.json")["files"]:
        path = fonts / row["file"]
        if digest(path) != row["sha256"] or path.stat().st_size != row["bytes"]:
            raise ValueError("Font provenance differs: " + row["file"])
    for document in [ROOT / "README.md", ROOT / "THIRD_PARTY.md", *(ROOT / "docs").glob("*.md")]:
        for link in re.findall(r"\]\(([^)]+)\)", document.read_text(encoding="utf-8")):
            if "://" in link or link.startswith("#"):
                continue
            target = (document.parent / unquote(link.split("#")[0])).resolve()
            if not target.is_file():
                raise ValueError(f"Broken documentation link: {document.name}: {link}")
    paths = [
        ROOT / name
        for name in [
            "README.md",
            "THIRD_PARTY.md",
            "LICENSE",
            "requirements.txt",
            "package.json",
            ".gitattributes",
            ".github/workflows/test.yml",
        ]
    ]
    for directory in ["foundry", "scripts", "tests", "web", "sources", "docs"]:
        paths.extend(
            path
            for path in (ROOT / directory).rglob("*")
            if path.is_file() and "__pycache__" not in path.parts
        )
    output = ROOT / "docs/validation/artifacts.json"
    inventory = {
        path.relative_to(ROOT).as_posix(): {"bytes": path.stat().st_size, "sha256": digest(path)}
        for path in sorted(set(paths))
        if path != output
    }
    result = {
        "schema": 1,
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "independent_reports_recomputed": reports,
        "files": inventory,
        "scope": "Exact retained source/font/evidence/media bytes and local documentation targets; this command does not execute browser or broker actions.",
    }
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps({"independent_reports": len(reports), "files": len(inventory)}))


if __name__ == "__main__":
    main()
