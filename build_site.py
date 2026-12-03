#!/usr/bin/env python3
"""Build African Open Datasets as a static site for GitHub Pages.

    python build_site.py --out site [--jiji-dir ../JIJI_Replica/data/jiji/export]

BASE_URL  path prefix: empty locally, "/AOD" on a GitHub project site (flag: --base)
SITE_URL  full public address, used in the API json and the suggestion form redirect (flag: --site-url)
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
from jinja2 import Environment, FileSystemLoader, select_autoescape

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from app.catalog import build_catalog  # noqa: E402

# Display names for Jiji categories. Unlisted slugs fall back to the slug itself, title-cased.
JIJI_NAMES = {
    "mobile-phones-tablets": "Mobile Phones & Tablets",
    "electronics": "Electronics",
    "vehicles": "Vehicles",
    "real-estate": "Real Estate",
}
JIJI_CATEGORY = "Marketplace"

PUBLIC_KEYS = ["id", "name", "source", "description", "country", "category", "file_type",
               "file_size_kb", "row_count", "missing_values", "last_updated", "has_cleaned"]


def git_date(path):
    """Date of the last commit that touched this file (file mtime is meaningless in CI)."""
    try:
        out = subprocess.run(
            ["git", "-C", str(ROOT), "log", "-1", "--format=%cs", "--", str(Path(path).resolve())],
            capture_output=True, text=True, timeout=30,
        ).stdout.strip()
        return out or None
    except Exception:
        return None


def preview_from_csv(path, n=10):
    try:
        df = pd.read_csv(path, nrows=n)
    except Exception:
        return None
    rows = []
    for rec in df.itertuples(index=False):
        row = []
        for v in rec:
            if v is None or pd.isna(v):
                row.append(None)
            else:
                s = str(v)
                row.append(s if len(s) <= 80 else s[:77] + "…")
        rows.append(row)
    return {"columns": [str(c) for c in df.columns], "rows": rows}


def file_sort_key(p):
    """2026.csv, 2026_part2.csv, 2025.csv ... newest year first, 'unknown' last."""
    year, _, part = p.stem.partition("_part")
    return (0, -int(year), int(part or 1)) if year.isdigit() else (1, 0, 0)


def file_label(stem):
    year, _, part = stem.partition("_part")
    if year.isdigit():
        return f"Listings created in {year}" + (f" (part {part})" if part else "")
    if stem == "unknown":
        return "Listings without a creation date"
    return stem


def jiji_datasets(jiji_dir):
    """One dataset per Jiji category folder, with one downloadable file per year/part."""
    base = Path(jiji_dir) if jiji_dir else None
    if not base or not base.is_dir():
        print("No Jiji export folder found, skipping Jiji datasets.")
        return []
    out = []
    for cat_dir in sorted(p for p in base.iterdir() if p.is_dir()):
        slug = cat_dir.name
        data_files = sorted((f for f in cat_dir.glob("*.csv") if f.name != "price_changes.csv"), key=file_sort_key)
        if not data_files:
            continue
        files, total_rows, total_missing, newest = [], 0, 0, ""
        for f in data_files:
            df = pd.read_csv(f, dtype=str)
            total_rows += len(df)
            total_missing += int(df.isnull().sum().sum())
            if "last_seen" in df.columns and df["last_seen"].notna().any():
                newest = max(newest, df["last_seen"].dropna().max()[:10])
            files.append({"name": f.name, "path": f, "label": file_label(f.stem), "rows": len(df),
                          "size_kb": round(f.stat().st_size / 1024, 1)})
            del df
        price = cat_dir / "price_changes.csv"
        if price.exists():
            files.append({"name": price.name, "path": price, "label": "Price changes between scrapes",
                          "rows": len(pd.read_csv(price)), "size_kb": round(price.stat().st_size / 1024, 1)})
        pretty = JIJI_NAMES.get(slug, slug.replace("-", " ").title())
        out.append({
            "id": f"jiji-{slug}",
            "name": f"Jiji Ethiopia: {pretty}",
            "source": "Jiji.com.et",
            "description": (f"Marketplace listings from Jiji.com.et in the {pretty} category: title, price, region, "
                            "subcategory, attributes and listing creation date. A date_source of 'observed' means the "
                            "date was read from the listing itself; 'estimated' means it was inferred from the listing id."),
            "country": "Ethiopia",
            "category": JIJI_CATEGORY,
            "file_type": "CSV",
            "file_path": None,
            "file_size_kb": round(sum(f["size_kb"] for f in files), 1),
            "row_count": total_rows,
            "missing_values": total_missing,
            "last_updated": newest or git_date(data_files[0]) or "",
            "has_cleaned": False,
            "cleaned_path": None,
            "files": files,
            "preview": preview_from_csv(data_files[0]),
        })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="site")
    ap.add_argument("--jiji-dir", default=None, help="folder holding <category>/<year>.csv from the Jiji scraper")
    ap.add_argument("--base", default=os.environ.get("BASE_URL", ""))
    ap.add_argument("--site-url", default=os.environ.get("SITE_URL", "https://imr-u.github.io/AOD"))
    args = ap.parse_args()
    base, site_url = args.base.rstrip("/"), args.site_url.rstrip("/")

    out = Path(args.out)
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    # --- catalog: existing datasets + Jiji ---
    catalog = build_catalog()
    for d in catalog:
        d["last_updated"] = git_date(d["file_path"]) or d["last_updated"]
        d["preview"] = preview_from_csv(d["file_path"]) if d["file_type"] == "CSV" else None
        d["files"] = None
    catalog += jiji_datasets(args.jiji_dir)
    catalog.sort(key=lambda d: (d["category"], d["name"]))

    # --- copy data files, record their public URLs ---
    for d in catalog:
        dest = out / "files" / d["id"]
        dest.mkdir(parents=True, exist_ok=True)
        d["download_url"] = d["clean_url"] = None
        if d["files"]:
            for f in d["files"]:
                shutil.copy2(f["path"], dest / f["name"])
                f["url"] = f"/files/{d['id']}/{f['name']}"
        else:
            raw_name = os.path.basename(d["file_path"])
            shutil.copy2(d["file_path"], dest / raw_name)
            d["download_url"] = f"/files/{d['id']}/{raw_name}"
            if d["has_cleaned"]:
                clean_name = f"{d['id']}_cleaned.{d['file_type'].lower()}"
                shutil.copy2(d["cleaned_path"], dest / clean_name)
                d["clean_url"] = f"/files/{d['id']}/{clean_name}"

    # --- pages ---
    env = Environment(loader=FileSystemLoader(ROOT / "app" / "templates"), autoescape=select_autoescape(["html"]))
    env.globals.update(base=base, site_url=site_url)

    (out / "index.html").write_text(env.get_template("index.html").render(
        datasets=catalog,
        categories=sorted({d["category"] for d in catalog}),
        filetypes=sorted({d["file_type"] for d in catalog}),
        countries=sorted({d["country"] for d in catalog}),
    ), encoding="utf-8")

    detail = env.get_template("dataset.html")
    for d in catalog:
        page = out / "datasets" / d["id"]
        page.mkdir(parents=True, exist_ok=True)
        (page / "index.html").write_text(detail.render(dataset=d), encoding="utf-8")

    (out / "404.html").write_text(env.get_template("404.html").render(), encoding="utf-8")

    # --- JSON API (no server paths, no previews) ---
    api = []
    for d in catalog:
        item = {k: d.get(k) for k in PUBLIC_KEYS}
        item["page"] = f"{site_url}/datasets/{d['id']}/"
        if d["files"]:
            item["files"] = [{"name": f["name"], "label": f["label"], "rows": f["rows"],
                              "size_kb": f["size_kb"], "url": site_url + f["url"]} for f in d["files"]]
        else:
            item["download"] = site_url + d["download_url"]
            item["download_cleaned"] = site_url + d["clean_url"] if d["clean_url"] else None
        api.append(item)
    (out / "api").mkdir()
    (out / "api" / "datasets.json").write_text(json.dumps(api, indent=2, ensure_ascii=False), encoding="utf-8")

    shutil.copytree(ROOT / "app" / "static", out / "static")
    (out / ".nojekyll").write_text("")
    print(f"Built {len(catalog)} datasets into {out}/ (base='{base}')")


if __name__ == "__main__":
    main()