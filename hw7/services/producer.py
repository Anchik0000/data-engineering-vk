import json
import logging
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.config import (
    BATCH_FILE,
    KAFKA_BOOTSTRAP_SERVERS,
    LOGS_DIR,
    TOPIC_VACANCIES,
)
from services.schema_utils import now_iso, validate_vacancy_event


def _setup_logger() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("producer")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(LOGS_DIR / "producer.log", mode="w", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def run_producer(batch_path: Path = BATCH_FILE) -> None:
    logger = _setup_logger()
    if not batch_path.exists():
        raise FileNotFoundError(f"Не найден файл батча: {batch_path}")

    records = [
        json.loads(line)
        for line in batch_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    logger.info("Загружено %d вакансий из %s", len(records), batch_path)

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
        }
    )

    delivered = 0
    errors = []

    def _on_delivery(err, msg) -> None:
        nonlocal delivered
        if err is not None:
            errors.append(str(err))
            logger.error("Ошибка доставки: %s", err)
            return
        delivered += 1
        if delivered % 25 == 0 or delivered == len(records):
            logger.info(
                "Доставлено %d/%d | topic=%s partition=%d offset=%d key=%s",
                delivered,
                len(records),
                msg.topic(),
                msg.partition(),
                msg.offset(),
                msg.key().decode("utf-8") if msg.key() else "",
            )

    t0 = time.time()
    for row in records:
        payload = {
            "vacancy_id": int(row["vacancy_id"]),
            "name": str(row["name"]),
            "description": str(row["description"]),
            "sent_at": now_iso(),
        }
        validate_vacancy_event(payload)

        producer.produce(
            topic=TOPIC_VACANCIES,
            key=str(payload["vacancy_id"]).encode("utf-8"),
            value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            callback=_on_delivery,
        )
        producer.poll(0)

    producer.flush(timeout=30)
    elapsed = time.time() - t0

    if errors:
        raise RuntimeError(f"Ошибки при отправке в Kafka: {errors[:3]}")

    logger.info(
        "Отправка завершена: %d вакансий за %.2f с (%.1f сообщ/с)",
        delivered,
        elapsed,
        delivered / max(elapsed, 1e-6),
    )


if __name__ == "__main__":
    run_producer()
