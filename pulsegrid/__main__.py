import argparse

from confluent_kafka import KafkaException

from .broker import run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--paced", action="store_true", help="one tick per second")
    args = parser.parse_args()
    try:
        result = run(args.seed, args.paced)
    except (ValueError, RuntimeError, TimeoutError, KafkaException) as exc:
        parser.exit(1, f"Verification failed: {exc}\n")
    print(f"Verified {len(result.seen)} events from {len(result.routes)} vehicles, "
          f"0 rejected. Partition counts: {dict(result.counts)}")


if __name__ == "__main__":
    main()
