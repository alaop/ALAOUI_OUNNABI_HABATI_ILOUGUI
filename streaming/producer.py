"""Producteur Kafka pour la simulation complementaire."""

import argparse
import json
import os
import time

from simulator.sensor_simulator import (
    SENSOR_IDS,
    SensorSimulator,
)


def build_parser():
    parser = argparse.ArgumentParser(
        description="Simulation complementaire Kafka."
    )

    parser.add_argument(
        "--broker",
        default=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "127.0.0.1:9092",
        ),
    )

    parser.add_argument(
        "--cycles",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=None,
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
    )

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.cycles <= 0:
        parser.error("Le nombre de cycles doit etre positif.")

    if not 0 <= args.interval < float("inf"):
        parser.error("Intervalle invalide.")

    simulator = SensorSimulator(args.seed)
    producer = None
    count = 0

    if not args.dry_run:

        if os.getenv(
            "DATAMLOPS_ENABLE_COMPLEMENTARY_PRODUCER"
        ) != "1":
            parser.error(
                "Producteur complementaire desactive."
            )

        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=args.broker,
            acks="all",
            retries=3,
            key_serializer=lambda value: value.encode(
                "utf-8"
            ),
            value_serializer=lambda value: json.dumps(
                value,
                allow_nan=False,
            ).encode("utf-8"),
        )

    try:
        for cycle in range(args.cycles):

            for sensor_id in SENSOR_IDS:

                record = simulator.generate(sensor_id)

                if producer is None:
                    print(
                        json.dumps(
                            record,
                            allow_nan=False,
                        )
                    )

                else:
                    producer.send(
                        "raw_data",
                        key=sensor_id,
                        value=record,
                    ).get(timeout=10)

                count += 1

            if cycle + 1 < args.cycles:
                time.sleep(args.interval)

    finally:
        if producer is not None:
            producer.close(timeout=10)

    return count


if __name__ == "__main__":
    main()
