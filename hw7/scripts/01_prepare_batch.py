import json
import sys
from pathlib import Path

import pyarrow.compute as pc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.config import (
    BATCH_FILE,
    BRONZE_TABLE_ID,
    DATA_DIR,
    LOGS_DIR,
    SILVER_TABLE_ID,
    get_iceberg_catalog,
)


def prepare_vacancies_batch(limit: int = 150) -> Path:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    catalog = get_iceberg_catalog()
    silver_table = catalog.load_table(SILVER_TABLE_ID)
    bronze_table = catalog.load_table(BRONZE_TABLE_ID)

    silver_df = silver_table.scan(
        selected_fields=("vacancy_id", "published_at", "name")
    ).to_pandas()
    silver_total = len(silver_df)

    silver_ids = set(silver_df["vacancy_id"].astype("int64").tolist())
    bronze_arrow = bronze_table.scan(
        selected_fields=("vacancy_id", "snapshot_date", "description")
    ).to_arrow()
    bronze_id_int = pc.cast(bronze_arrow["vacancy_id"], "int64")
    bronze_arrow = bronze_arrow.set_column(
        bronze_arrow.schema.get_field_index("vacancy_id"), "vacancy_id", bronze_id_int
    )
    bronze_df = bronze_arrow.to_pandas()
    bronze_df = bronze_df[bronze_df["vacancy_id"].isin(silver_ids)].copy()
    bronze_df.sort_values(
        by=["vacancy_id", "snapshot_date"], ascending=[True, False], inplace=True
    )
    bronze_df.drop_duplicates(subset=["vacancy_id"], keep="first", inplace=True)

    merged_df = silver_df.merge(
        bronze_df[["vacancy_id", "description"]], on="vacancy_id", how="inner"
    )
    merged_df["description"] = merged_df["description"].fillna("").astype(str)
    merged_df = merged_df[merged_df["description"].str.strip().str.len() > 0].copy()
    after_join = len(merged_df)

    merged_df.sort_values(
        by=["published_at", "vacancy_id"], ascending=[False, False], inplace=True
    )

    dedup_df = merged_df.drop_duplicates(subset=["description"], keep="first").copy()
    after_dedup = len(dedup_df)

    batch_df = dedup_df.head(limit).copy()
    if len(batch_df) < 150:
        raise RuntimeError(f"Отобрано меньше 150 вакансий: {len(batch_df)}")

    with BATCH_FILE.open("w", encoding="utf-8") as f:
        for row in batch_df.itertuples(index=False):
            record = {
                "vacancy_id": int(row.vacancy_id),
                "name": str(row.name),
                "description": str(row.description),
                "published_at": str(row.published_at),
            }
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    summary = {
        "silver_total": int(silver_total),
        "after_bronze_description_join": int(after_join),
        "after_description_dedup": int(after_dedup),
        "duplicates_removed_by_description": int(after_join - after_dedup),
        "batch_size": len(batch_df),
        "published_at_max": str(batch_df["published_at"].iloc[0]),
        "published_at_min": str(batch_df["published_at"].iloc[-1]),
        "first_vacancy_id": int(batch_df["vacancy_id"].iloc[0]),
        "last_vacancy_id": int(batch_df["vacancy_id"].iloc[-1]),
    }
    summary_path = LOGS_DIR / "01_prepare_batch_summary.json"
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return BATCH_FILE


if __name__ == "__main__":
    prepare_vacancies_batch(150)
