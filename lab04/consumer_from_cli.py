"""Lab 04 - read every record of a Kinesis data stream, shard by shard."""
import argparse                                 # reads the command-line arguments
import json                                     # records are JSON
import time                                     # polls once a second

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

load_dotenv()
parser = argparse.ArgumentParser(description="Print the records of a Kinesis stream")
parser.add_argument("--stream", required=True, help="the stream's name")
parser.add_argument("--seconds", type=float, default=0, help="stop after this long; 0 = never")
parser.add_argument("--iterator", default="TRIM_HORIZON",
                    help="TRIM_HORIZON = from the oldest record; LATEST = only new ones")


def shard_iterators(kinesis, stream, iterator_type):
    """A bookmark for every shard: {shard id: iterator}."""
    bookmarks = {}
    for shard in kinesis.list_shards(StreamName=stream)["Shards"]:
        bookmarks[shard["ShardId"]] = kinesis.get_shard_iterator(
            StreamName=stream, ShardId=shard["ShardId"], ShardIteratorType=iterator_type,
        )["ShardIterator"]
    return bookmarks


def main():
    args = parser.parse_args()
    kinesis = boto3.client("kinesis")
    bookmarks = shard_iterators(kinesis, args.stream, args.iterator)
    print(f"reading {args.stream}: {len(bookmarks)} shards, from {args.iterator}", flush=True)
    stop_at = time.time() + args.seconds if args.seconds else float("inf")
    count = 0
    while time.time() < stop_at:
        for shard_id, iterator in bookmarks.items():
            response = kinesis.get_records(ShardIterator=iterator, Limit=200)
            for record in response["Records"]:
                data = json.loads(record["Data"].decode("utf-8"))
                count += 1
                print(f"{shard_id} #{record['SequenceNumber'][-6:]}: {data}", flush=True)
            bookmarks[shard_id] = response["NextShardIterator"]   # move the bookmark on
        time.sleep(1)                           # poll once a second
    print(f"{count} records read")


if __name__ == "__main__":
    main()
