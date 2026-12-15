import html
import re
from functools import lru_cache

import pymorphy3

_MORPH = pymorphy3.MorphAnalyzer()
_TAG_RE = re.compile(r"<[^>]+>")
_WORD_RE = re.compile(r"[a-zа-яё0-9]+", re.IGNORECASE)

_LEAD_PATTERNS = [
    re.compile(r"\b(team\s*lead|tech\s*lead|lead|тимлид|техлид|лид)\b", re.IGNORECASE),
    re.compile(
        r"\b(ведущий\s+(?:программист|разработчик|инженер|специалист|консультант)|"
        r"руководитель\s+(?:группы|команды|отдела|направления)|"
        r"главный\s+(?:программист|разработчик)|архитектор)\b",
        re.IGNORECASE,
    ),
]
_SENIOR_PATTERNS = [
    re.compile(r"\b(senior|сеньор|синьор|сеньер)\b", re.IGNORECASE),
    re.compile(r"\bстарший\s+(?:программист|разработчик|инженер|специалист)\b", re.IGNORECASE),
]
_MIDDLE_PATTERNS = [
    re.compile(r"\b(middle|мидл|миддл)\b", re.IGNORECASE),
]
_JUNIOR_PATTERNS = [
    re.compile(r"\b(junior|джун|джуниор|trainee|intern)\b", re.IGNORECASE),
    re.compile(
        r"\b(младший\s+(?:программист|разработчик|инженер|специалист)|"
        r"стажёр|стажер|начинающий\s+(?:программист|разработчик|специалист))\b",
        re.IGNORECASE,
    ),
]

_GRADE_LEMMAS = {
    "lead": {"lead", "тимлид", "техлид", "лид", "руководитель", "архитектор"},
    "senior": {"senior", "сеньор", "синьор", "старший"},
    "middle": {"middle", "мидл", "миддл"},
    "junior": {"junior", "джуниор", "джун", "стажёр", "стажер", "младший"},
}

_NO_REMOTE_RE = re.compile(
    r"(?:без\s+удален|без\s+удалён|удаленк\w*\s+нет|удалёнк\w*\s+нет|не\s+удален|не\s+удалён)",
    re.IGNORECASE,
)
_HYBRID_RE = re.compile(
    r"\b(гибрид\w*|hybrid|комбинирован\w*\s+(?:график|формат))\b",
    re.IGNORECASE,
)
_REMOTE_RE = re.compile(
    r"\b(удалённ\w*|удаленн\w*|удалёнк\w*|удаленк\w*|дистанционн\w*|remote|"
    r"работа\s+из\s+дома|из\s+дома)\b",
    re.IGNORECASE,
)
_OFFICE_RE = re.compile(
    r"\b(офис\w*|office|на\s+территории\s+работодателя|в\s+офисе)\b",
    re.IGNORECASE,
)


@lru_cache(maxsize=10000)
def _lemmatize_word(word: str) -> str:
    return _MORPH.parse(word)[0].normal_form


def normalize_text(raw: str) -> str:
    unescaped = html.unescape(raw or "")
    no_tags = _TAG_RE.sub(" ", unescaped)
    return re.sub(r"\s+", " ", no_tags).strip().lower()


def lemmatize_text(clean_text: str) -> str:
    tokens = _WORD_RE.findall(clean_text)
    return " ".join(_lemmatize_word(tok) for tok in tokens)


def detect_grade(name: str, description: str) -> str:
    clean_name = normalize_text(name)
    clean_desc = normalize_text(description)
    lemma_name = lemmatize_text(clean_name)
    lemma_desc = lemmatize_text(clean_desc)

    for raw_text, lemma_text in ((clean_name, lemma_name), (clean_desc, lemma_desc)):
        for grade, patterns in (
            ("lead", _LEAD_PATTERNS),
            ("senior", _SENIOR_PATTERNS),
            ("middle", _MIDDLE_PATTERNS),
            ("junior", _JUNIOR_PATTERNS),
        ):
            if any(p.search(raw_text) or p.search(lemma_text) for p in patterns):
                return grade

        words = set(lemma_text.split())
        for grade in ("lead", "senior", "middle", "junior"):
            if grade == "lead" and "руководитель" in words:
                continue
            if grade == "senior" and "старший" in words:
                continue
            if grade == "junior" and "младший" in words:
                continue
            if words & _GRADE_LEMMAS[grade]:
                return grade

    return "unknown"


def detect_work_format(name: str, description: str) -> str:
    full_raw = f"{normalize_text(name)} {normalize_text(description)}"
    full_lemma = lemmatize_text(full_raw)

    if _HYBRID_RE.search(full_raw) or _HYBRID_RE.search(full_lemma):
        return "гибрид"

    has_remote = bool(_REMOTE_RE.search(full_raw) or _REMOTE_RE.search(full_lemma))
    has_no_remote = bool(_NO_REMOTE_RE.search(full_raw))
    has_office = bool(_OFFICE_RE.search(full_raw) or _OFFICE_RE.search(full_lemma))

    if has_remote and not has_no_remote:
        if has_office:
            return "гибрид"
        return "удалённо"

    if has_office or has_no_remote:
        return "офис"

    return "не указано"


def classify_vacancy(name: str, description: str) -> tuple[str, str]:
    return detect_grade(name, description), detect_work_format(name, description)
