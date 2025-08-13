import os, json, time, uuid, random
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaTimeoutError
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.getenv("KAFKA_TOPIC", "cdr-raw-topic")
RATE = float(os.getenv("GEN_RATE_PER_SEC", "0.2"))

DIRECTIONS = ["MO", "MT"]
RESULTS = ["SUCCESS", "FAIL"]

def iso_utc(dt: datetime) -> str:
    """Return an ISO 8601 UTC string with a 'Z' suffix for JSON."""
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

def make_msisdn() -> str:
    return "90" + "".join(str(random.randint(0, 9)) for _ in range(10))


def make_cdr() -> dict:
    start = datetime.now(timezone.utc) - timedelta(seconds=random.randint(0, 60))
    setup = random.randint(1, 5)

    result = random.choice(RESULTS)

    if result == "SUCCESS":
        conv = random.randint(10, 600)
    else:
        conv = 0

    end = start + timedelta(seconds=setup + conv)

    a_number = make_msisdn()
    b_number = make_msisdn()

    return {
        "startTime": iso_utc(start),
        "endTime": iso_utc(end),
        "imsi": "".join(str(random.randint(0, 9)) for _ in range(15)),
        "imei": "".join(str(random.randint(0, 9)) for _ in range(15)),
        "cellId": random.randint(1, 1000),
        "lacId": random.randint(1, 1000),
        "anumber": a_number,
        "bnumber": b_number,
        "setupDuration": setup,
        "conversationDuration": conv,
        "direction": random.choice(DIRECTIONS),
        "result": result,
    }


def new_producer() -> KafkaProducer:
    max_retries = 30
    retry_delay_sec = 5

    for i in range(1, max_retries + 1):
        try:
            logging.info(f"Attempt {i}/{max_retries}: Connecting to Kafka at {BOOTSTRAP}...")
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                acks="all",
                retries=5,
                linger_ms=10,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
                request_timeout_ms=30000,
                api_version=(2, 0, 0)
            )
            future = producer.send(TOPIC, value={"_test_connection": True, "timestamp": iso_utc(datetime.now())})
            future.get(timeout=15)
            logging.info("Successfully connected and sent test message to Kafka!")
            return producer
        except (NoBrokersAvailable, KafkaTimeoutError) as e:
            logging.warning(f"Kafka connection/timeout error (attempt {i}/{max_retries}): {e}")
            if i < max_retries:
                time.sleep(retry_delay_sec)
            else:
                logging.error(f"All {max_retries} connection attempts failed. Exiting.")
                raise
        except Exception as e:
            logging.error(f"An unexpected error occurred during Kafka connection (attempt {i}/{max_retries}): {e}")
            if i < max_retries:
                time.sleep(retry_delay_sec)
            else:
                logging.error(f"All {max_retries} connection attempts failed due to unexpected error. Exiting.")
                raise

if __name__ == "__main__":
    producer = new_producer()
    interval = 1.0 / RATE if RATE > 0 else 0.5
    logging.info(f"[CDR-GEN] Producing to '{TOPIC}' at {RATE}/sec (bootstrap={BOOTSTRAP})")

    try:
        while True:
            cdr = make_cdr()
            key = cdr["imsi"]
            trace_id = str(uuid.uuid4())

            producer.send(
                TOPIC,
                key=key,
                value=cdr,
                headers=[("traceId", trace_id.encode("utf-8"))]
            )
            time.sleep(interval)
    except KeyboardInterrupt:
        logging.info("\n[CDR-GEN] Stopped by user.")
    except Exception as e:
        logging.error(f"An error occurred during CDR generation: {e}")
    finally:
        logging.info("Flushing producer and closing connection...")
        producer.flush()
        producer.close()
        logging.info("Producer closed.")
