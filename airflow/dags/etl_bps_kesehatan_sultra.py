from datetime import datetime, timezone
import os
import re
import requests
import pandas as pd
from sqlalchemy import create_engine
from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator


def get_pg_engine():
    host = os.environ["SULTRA_DB_HOST"]
    port = os.environ["SULTRA_DB_PORT"]
    db = os.environ["SULTRA_DB_NAME"]
    user = os.environ["SULTRA_DB_USER"]
    pwd = os.environ["SULTRA_DB_PASS"]
    return create_engine(f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}")


def extract_load_fasilitas():
    api_key = os.environ["BPS_API_KEY"]
    url = f"https://webapi.bps.go.id/v1/api/view/domain/7400/model/statictable/lang/ind/id/4644/key/{api_key}/"
    res = requests.get(url, timeout=30).json()
    html_table = res["data"]["table"]

    raw_rows = [
        [" ".join(re.sub(r"<[^>]+>", "", c).split()) for c in re.findall(r"<t[dh][^>]*>.*?</t[dh]>", r, re.S)]
        for r in re.findall(r"<tr[^>]*>.*?</tr>", html_table, re.S)
    ]
    extracted_at = datetime.now(timezone.utc).isoformat()
    records = []

    for r in raw_rows:
        if len(r) == 9 and r[0] not in ("", "Kabupaten/Kota") and not r[0].startswith(("Catatan", "Sumber", "Jumlah Rumah Sakit")):
            wilayah = r[0]
            records.append({
                "kabupaten_kota": wilayah,
                "tahun": 2022,
                "rumah_sakit_umum": r[1],
                "rumah_sakit_khusus": r[3],
                "puskesmas_rawat_inap": r[5],
                "puskesmas_non_rawat_inap": r[7],
                "sumber_api": "BPS_7400_STATIC_4644",
                "extracted_at": extracted_at,
            })
            records.append({
                "kabupaten_kota": wilayah,
                "tahun": 2023,
                "rumah_sakit_umum": r[2],
                "rumah_sakit_khusus": r[4],
                "puskesmas_rawat_inap": r[6],
                "puskesmas_non_rawat_inap": r[8],
                "sumber_api": "BPS_7400_STATIC_4644",
                "extracted_at": extracted_at,
            })

    df = pd.DataFrame(records)
    engine = get_pg_engine()
    df.to_sql("raw_fasilitas_kesehatan", engine, schema="raw_bps", if_exists="replace", index=False)
    print(f"Berhasil memuat {len(df)} baris ke raw_bps.raw_fasilitas_kesehatan")


def extract_load_tenaga_kesehatan():
    api_key = os.environ["BPS_API_KEY"]
    url = f"https://webapi.bps.go.id/v1/api/list/model/data/domain/7400/var/819/th/122;123/key/{api_key}/"
    res = requests.get(url, timeout=30).json()
    dc = res.get("datacontent", {})
    extracted_at = datetime.now(timezone.utc).isoformat()
    records = []

    for v in res.get("vervar", []):
        for tv in res.get("turvar", []):
            for th in res.get("tahun", []):
                for tt in res.get("turtahun", []):
                    key = f"{v['val']}819{tv['val']}{th['val']}{tt['val']}"
                    records.append({
                        "kode_wilayah": str(v["val"]),
                        "kabupaten_kota": v["label"],
                        "kode_profesi": str(tv["val"]),
                        "jenis_tenaga_kesehatan": tv["label"],
                        "tahun": int(th["label"]),
                        "jumlah_tenaga_kesehatan": dc.get(key),
                        "sumber_api": "BPS_7400_VAR_819",
                        "extracted_at": extracted_at,
                    })

    df = pd.DataFrame(records)
    engine = get_pg_engine()
    df.to_sql("raw_tenaga_kesehatan", engine, schema="raw_bps", if_exists="replace", index=False)
    print(f"Berhasil memuat {len(df)} baris ke raw_bps.raw_tenaga_kesehatan")


def extract_load_jumlah_penduduk():
    api_key = os.environ["BPS_API_KEY"]
    url = f"https://webapi.bps.go.id/v1/api/list/model/data/domain/7400/var/371/th/122;123/key/{api_key}/"
    res = requests.get(url, timeout=30).json()
    dc = res.get("datacontent", {})
    extracted_at = datetime.now(timezone.utc).isoformat()
    records = []

    for v in res.get("vervar", []):
        for tv in res.get("turvar", []):
            for th in res.get("tahun", []):
                for tt in res.get("turtahun", []):
                    key = f"{v['val']}371{tv['val']}{th['val']}{tt['val']}"
                    records.append({
                        "kode_wilayah": str(v["val"]),
                        "kabupaten_kota": v["label"],
                        "tahun": int(th["label"]),
                        "jumlah_penduduk": dc.get(key),
                        "sumber_api": "BPS_7400_VAR_371",
                        "extracted_at": extracted_at,
                    })

    df = pd.DataFrame(records)
    engine = get_pg_engine()
    df.to_sql("raw_jumlah_penduduk", engine, schema="raw_bps", if_exists="replace", index=False)
    print(f"Berhasil memuat {len(df)} baris ke raw_bps.raw_jumlah_penduduk")


with DAG(
    dag_id="etl_bps_kesehatan_sultra",
    description="Ekstraksi WebAPI BPS Sultra (7400) ke PostgreSQL schema raw_bps",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    tags=["bps", "sultra", "kesehatan"],
) as dag:
    t1_fasilitas = PythonOperator(
        task_id="extract_load_fasilitas_kesehatan",
        python_callable=extract_load_fasilitas,
    )
    t2_nakes = PythonOperator(
        task_id="extract_load_tenaga_kesehatan",
        python_callable=extract_load_tenaga_kesehatan,
    )
    t3_penduduk = PythonOperator(
        task_id="extract_load_jumlah_penduduk",
        python_callable=extract_load_jumlah_penduduk,
    )

    t1_fasilitas >> t2_nakes >> t3_penduduk
