"""Lab 04 - write ONE record to a Kinesis data stream."""
import argparse                                 # reads the command-line arguments
import json                                     # the record is JSON

import boto3                                    # the AWS SDK for Python
from dotenv import load_dotenv                  # reads .env into the environment

load_dotenv()                                   # where AWS is: .env, not the code
parser = argparse.ArgumentParser(description="Write one JSON record to a Kinesis stream")
parser.add_argument("--stream", required=True, help="the stream's name")
parser.add_argument("--json_string", required=True, help="the record, as a JSON string")


def main():
    args = parser.parse_args()
    record = json.loads(args.json_string)       # check that it is JSON, and read it
    kinesis = boto3.client("kinesis")
    response = kinesis.put_record(
        StreamName=args.stream,
        Data=json.dumps(record).encode("utf-8"),    # a record is bytes: JSON, encoded
        PartitionKey=str(record["session_id"]),     # decides the shard
    )
    print(f"produced to {response['ShardId']}, sequence number {response['SequenceNumber']}")


if __name__ == "__main__":
    main()
