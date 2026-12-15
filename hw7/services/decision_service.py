import json
import logging
import signal
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.classifier import classify_vacancy
from services.config import (
    GROUP_DECISION_SERVICE,
    INFERENCE_PAUSE_SECONDS,
    KAFKA_BOOTSTRAP_SERVERS,
    LOGS_DIR,
    MODEL_NAME,
    TOPIC_ANSWERS,
    TOPIC_VACANCIES,
)
from services.schema_utils import now_iso, validate_answer_event

_RUNNING = True


def _handle_signal(signum, _frame) -> None:
    global _RUNNING
    _RUNNING = False


def _setup_logger() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("decision_service")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(LOGS_DIR / "decision_service.log", mode="a", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


def run_decision_service() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger = _setup_logger()
    logger.info(
        "=== Запуск Decision Service (model=%s, pause=%.2fs, group=%s) ===",
        MODEL_NAME,
        INFERENCE_PAUSE_SECONDS,
        GROUP_DECISION_SERVICE,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": GROUP_DECISION_SERVICE,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
        }
    )

    consumer.subscribe([TOPIC_VACANCIES])
    processed = 0
    started_at = time.time()

    try:
        while _RUNNING:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Ошибка consumer: %s", msg.error())
                continue

            vacancy = json.loads(msg.value().decode("utf-8"))
            vacancy_id = int(vacancy["vacancy_id"])
            name = str(vacancy["name"])
            description = str(vacancy["description"])

            time.sleep(INFERENCE_PAUSE_SECONDS)

            grade, work_format = classify_vacancy(name, description)
            answer = {
                "vacancy_id": vacancy_id,
                "grade": grade,
                "work_format": work_format,
                "model": MODEL_NAME,
                "answered_at": now_iso(),
            }
            validate_answer_event(answer)

            delivery_err = []

            def _cb(err, _m, err_list=delivery_err) -> None:
                if err is not None:
                    err_list.append(str(err))

            producer.produce(
                topic=TOPIC_ANSWERS,
                key=str(vacancy_id).encode("utf-8"),
                value=json.dumps(answer, ensure_ascii=False).encode("utf-8"),
                callback=_cb,
            )
            producer.flush(timeout=15)
            if delivery_err:
                raise RuntimeError(f"Ошибка доставки в answers: {delivery_err[0]}")

            consumer.commit(message=msg, asynchronous=False)
            processed += 1
            elapsed = time.time() - started_at
            rate_per_min = processed / (elapsed / 60.0)
            logger.info(
                "[#%03d] partition=%d offset=%d vacancy_id=%d grade=%s work_format=%s | speed=%.2f vac/min",
                processed,
                msg.partition(),
                msg.offset(),
                vacancy_id,
                grade,
                work_format,
                rate_per_min,
            )
    finally:
        logger.info(
            "Остановка Decision Service. Обработано в этой сессии: %d сообщений.",
            processed,
        )
        producer.flush(timeout=10)
        consumer.close()


if __name__ == "__main__":
    run_decision_service()
