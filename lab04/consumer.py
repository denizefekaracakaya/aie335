"""Lab 04 - the streaming ETL: read the source stream, transform, route to two streams."""
import argparse                                 # reads the command-line arguments
import json                                     # records are JSON
import time                                     # polls once a second

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

from etl import route, transform                # YOUR code, Exercise 9

load_dotenv()
parser = argparse.ArgumentParser(description="Streaming ETL between Kinesis streams")
parser.add_argument("--source_stream", required=True)
parser.add_argument("--dest_streams", required=True, help='JSON: {"USA": ..., "International": ...}')
parser.add_argument("--seconds", type=float, default=0, help="stop after this long; 0 = never")


def main():
    args = parser.parse_args()
    dest_streams = json.loads(args.dest_streams)
    kinesis = boto3.client("kinesis")

    bookmarks = {}                              # one shard iterator per shard, from the oldest record
    for shard in kinesis.list_shards(StreamName=args.source_stream)["Shards"]:
        bookmarks[shard["ShardId"]] = kinesis.get_shard_iterator(
            StreamName=args.source_stream, ShardId=shard["ShardId"],
            ShardIteratorType="TRIM_HORIZON")["ShardIterator"]

    counts = {"read": 0, "sent": 0, "failed": 0}
    stop_at = time.time() + args.seconds if args.seconds else float("inf")
    while time.time() < stop_at:
        for shard_id, iterator in bookmarks.items():
            response = kinesis.get_records(ShardIterator=iterator, Limit=200)
            for record in response["Records"]:
                counts["read"] += 1
                try:
                    user_session = transform(json.loads(record["Data"].decode("utf-8")))   # T
                    stream = route(user_session, dest_streams)
                    kinesis.put_record(StreamName=stream,                                  # L
                                       Data=json.dumps(user_session).encode("utf-8"),
                                       PartitionKey=str(user_session["session_id"]))
                    counts["sent"] += 1
                    print(f"{user_session['session_id']} {user_session['country']:<8} -> {stream}",
                          flush=True)
                except Exception as err:        # one bad record must not stop the stream
                    counts["failed"] += 1
                    print(f"FAILED {record['SequenceNumber'][-6:]}: {type(err).__name__} {err}",
                          flush=True)
            bookmarks[shard_id] = response["NextShardIterator"]
        time.sleep(1)
    print(counts)


if __name__ == "__main__":
    main()
