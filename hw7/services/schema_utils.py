import json
from datetime import datetime
from functools import lru_cache
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from services.config import SCHEMAS_DIR


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


@lru_cache(maxsize=4)
def _load_validator(filename: str) -> Draft202012Validator:
    schema_path = SCHEMAS_DIR / filename
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def validate_vacancy_event(payload: dict[str, Any]) -> None:
    _load_validator("vacancies.schema.json").validate(payload)


def validate_answer_event(payload: dict[str, Any]) -> None:
    _load_validator("answers.schema.json").validate(payload)
