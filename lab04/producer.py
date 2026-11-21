"""Lab 04 - plays the online shop: writes random user sessions to a Kinesis stream."""
import argparse                                 # reads the command-line arguments
import json                                     # records are JSON
import random                                   # random sessions
import time                                     # one record every --interval seconds

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

load_dotenv()
parser = argparse.ArgumentParser(description="Write random user sessions to a Kinesis stream")
parser.add_argument("--stream", required=True)
parser.add_argument("--records", type=int, default=60, help="how many sessions")
parser.add_argument("--interval", type=float, default=0.2, help="seconds between two sessions")
parser.add_argument("--seed", type=int, default=335, help="same seed, same sessions")

CITIES = [("New York", "USA"), ("Miami", "USA"), ("Chicago", "USA"), ("Seattle", "USA"),
          ("Antalya", "Turkiye"), ("Istanbul", "Turkiye"), ("Berlin", "Germany"),
          ("Tokyo", "Japan"), ("Sao Paulo", "Brazil")]


def session(rng: random.Random, n: int) -> dict:
    city, country = rng.choice(CITIES)
    return {
        "session_id": f"s{n:04d}",
        "customer_number": rng.randint(100, 999),
        "city": city,
        "country": country,
        "credit_limit": rng.choice([500, 1000, 3000, 9000]),
        "browse_history": [
            {"product_code": f"Product{rng.randint(1, 8)}",
             "quantity": rng.randint(1, 5),
             "in_shopping_cart": rng.random() < 0.4}
            for _ in range(rng.randint(1, 4))
        ],
    }


def main():
    args = parser.parse_args()
    rng = random.Random(args.seed)
    kinesis = boto3.client("kinesis")
    for n in range(1, args.records + 1):
        record = session(rng, n)
        kinesis.put_record(StreamName=args.stream, Data=json.dumps(record).encode("utf-8"),
                           PartitionKey=record["session_id"])
        time.sleep(args.interval)
    print(f"{args.records} sessions produced to {args.stream}", flush=True)


if __name__ == "__main__":
    main()
