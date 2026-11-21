"""Lab 04, Part E - the streaming ETL with a checkpoint (E2) and a dead-letter bucket (E3)."""
import argparse                                 # reads the command-line arguments
import json                                     # records and the checkpoint are JSON
import time                                     # polls once a second
from pathlib import Path                        # where the checkpoint file is

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

from etl import route, transform                # the T of Exercise 9

load_dotenv()
parser = argparse.ArgumentParser(description="Streaming ETL with a checkpoint and a dead-letter bucket")
parser.add_argument("--source_stream", required=True)
parser.add_argument("--dest_streams", required=True, help='JSON: {"USA": ..., "International": ...}')
parser.add_argument("--seconds", type=float, default=0, help="stop after this long; 0 = never")
parser.add_argument("--checkpoint", default=str(Path(__file__).parent / "checkpoint.json"))


def load_checkpoint(path: Path) -> dict:
    """{shard id: last processed sequence number}; empty on the first run."""
    return json.loads(path.read_text()) if path.exists() else {}


def save_checkpoint(path: Path, checkpoint: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(checkpoint, indent=2))
    tmp.rename(path)                            # all or nothing: never half a checkpoint


def dead_letter(s3, bucket: str, shard_id: str, record: dict, err: Exception) -> str:
    """E3: the failed record, untouched, with the error as metadata."""
    key = f"errors/{shard_id}/{record['SequenceNumber']}.json"
    s3.put_object(Bucket=bucket, Key=key, Body=record["Data"],
                  Metadata={"error": f"{type(err).__name__}: {err}"[:1000], "shard": shard_id})
    return key


def main():
    args = parser.parse_args()
    dest_streams = json.loads(args.dest_streams)
    kinesis, s3 = boto3.client("kinesis"), boto3.client("s3")
    account = boto3.client("sts").get_caller_identity()["Account"]
    errors_bucket = f"lab04-{account}-errors"
    s3.create_bucket(Bucket=errors_bucket)      # no error if it is already ours (us-east-1)

    path = Path(args.checkpoint)
    checkpoint = load_checkpoint(path)
    bookmarks = {}
    for shard in kinesis.list_shards(StreamName=args.source_stream)["Shards"]:
        shard_id = shard["ShardId"]
        if shard_id in checkpoint:              # E2: start right AFTER the last processed record
            it = kinesis.get_shard_iterator(StreamName=args.source_stream, ShardId=shard_id,
                                            ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                                            StartingSequenceNumber=checkpoint[shard_id])
        else:                                   # first run: from the oldest record
            it = kinesis.get_shard_iterator(StreamName=args.source_stream, ShardId=shard_id,
                                            ShardIteratorType="TRIM_HORIZON")
        bookmarks[shard_id] = it["ShardIterator"]
    print("starting from", {s: ("after " + checkpoint[s][-6:]) if s in checkpoint else "TRIM_HORIZON"
                            for s in bookmarks}, flush=True)

    counts = {"read": 0, "sent": 0, "dead_letter": 0}
    stop_at = time.time() + args.seconds if args.seconds else float("inf")
    while time.time() < stop_at:
        for shard_id, iterator in bookmarks.items():
            response = kinesis.get_records(ShardIterator=iterator, Limit=200)
            for record in response["Records"]:
                counts["read"] += 1
                try:
                    user_session = transform(json.loads(record["Data"].decode("utf-8")))
                    kinesis.put_record(StreamName=route(user_session, dest_streams),
                                       Data=json.dumps(user_session).encode("utf-8"),
                                       PartitionKey=str(user_session["session_id"]))
                    counts["sent"] += 1
                except Exception as err:        # E3: keep the bad record for a person to look at
                    key = dead_letter(s3, errors_bucket, shard_id, record, err)
                    counts["dead_letter"] += 1
                    print(f"DEAD LETTER s3://{errors_bucket}/{key}: {type(err).__name__} {err}", flush=True)
                checkpoint[shard_id] = record["SequenceNumber"]   # processed (sent or dead-lettered)
            bookmarks[shard_id] = response["NextShardIterator"]
            save_checkpoint(path, checkpoint)   # after every poll of a shard
        time.sleep(1)
    print(counts)


if __name__ == "__main__":
    main()
