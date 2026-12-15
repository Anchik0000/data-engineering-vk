import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.config import (
    ANSWERS_EXPORT_CSV,
    ANSWERS_TABLE_ID,
    BATCH_FILE,
    LOGS_DIR,
    OUTPUT_DIR,
    get_iceberg_catalog,
)


def verify_and_export() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    batch_rows = [
        json.loads(line)
        for line in BATCH_FILE.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    expected_ids = [int(r["vacancy_id"]) for r in batch_rows]
    expected_set = set(expected_ids)

    catalog = get_iceberg_catalog()
    table = catalog.load_table(ANSWERS_TABLE_ID)
    df = table.scan().to_pandas()

    expected_cols = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
    assert list(df.columns) == expected_cols, f"Несовпадение колонок: {list(df.columns)}"

    actual_ids = df["vacancy_id"].astype("int64").tolist()
    actual_set = set(actual_ids)
    duplicates = df[df.duplicated(subset=["vacancy_id"], keep=False)]["vacancy_id"].tolist()
    missing = sorted(expected_set - actual_set)
    unexpected = sorted(actual_set - expected_set)

    allowed_grades = {"junior", "middle", "senior", "lead", "unknown"}
    allowed_formats = {"офис", "гибрид", "удалённо", "не указано"}
    bad_grades = sorted(set(df["grade"]) - allowed_grades)
    bad_formats = sorted(set(df["work_format"]) - allowed_formats)

    assert len(df) == len(expected_ids), f"Ожидалось {len(expected_ids)} строк, получено {len(df)}"
    assert not duplicates, f"Найдены дубли по vacancy_id: {duplicates}"
    assert not missing, f"Потеряны вакансии: {missing}"
    assert not unexpected, f"Лишние вакансии: {unexpected}"
    assert not bad_grades, f"Недопустимые грейды: {bad_grades}"
    assert not bad_formats, f"Недопустимые форматы работы: {bad_formats}"

    df_sorted = df.sort_values(by="vacancy_id", ascending=False).reset_index(drop=True)
    df_sorted.to_csv(ANSWERS_EXPORT_CSV, index=False, encoding="utf-8")

    snapshots = table.inspect.snapshots().to_pandas()
    summary = {
        "expected_count": len(expected_ids),
        "actual_count": len(df_sorted),
        "missing_count": len(missing),
        "duplicates_count": len(duplicates),
        "columns": list(df_sorted.columns),
        "grade_distribution": df_sorted["grade"].value_counts().to_dict(),
        "work_format_distribution": df_sorted["work_format"].value_counts().to_dict(),
        "iceberg_snapshots_count": len(snapshots),
        "export_csv": str(ANSWERS_EXPORT_CSV),
    }
    (LOGS_DIR / "04_verification_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    verify_and_export()
