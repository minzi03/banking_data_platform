"""Preflight the last committed Spark Kafka checkpoint before starting any query."""

import json
from uuid import UUID


def validate_logs(metadata, commit, offsets, topic):
    UUID(json.loads(metadata)["id"])
    if not commit.startswith("v1\n"):
        raise ValueError("Expected a Spark v1 commit")
    json.loads(commit.splitlines()[1])
    lines = offsets.splitlines()
    if len(lines) != 3 or lines[0] != "v1":
        raise ValueError("Expected a single Kafka source in the Spark v1 offset log")
    json.loads(lines[1])
    source = json.loads(lines[2])
    if (
        set(source) != {topic}
        or not source[topic]
        or not all(p.isdecimal() and type(v) is int and v >= 0 for p, v in source[topic].items())
    ):
        raise ValueError(f"Missing or invalid committed offsets for {topic}")


def require_checkpoint(spark, config):
    """Use the same file system and credentials as Spark. Never repair or delete state."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path
    root = path(config["checkpoint_location"])
    fs = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())

    def read(name):
        stream = fs.open(path(root, name))
        try:
            return jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        finally:
            stream.close()

    commits = path(root, "commits")
    if not fs.exists(commits):
        raise ValueError(f"No checkpoint commits for {config['topic']}")
    names = [item.getPath().getName() for item in fs.listStatus(commits) if item.isFile()]
    latest = max((int(n) for n in names if n.isdecimal()), default=None)
    if latest is None:
        raise ValueError(f"No checkpoint commits for {config['topic']}")
    validate_logs(read("metadata"), read(f"commits/{latest}"), read(f"offsets/{latest}"), config["topic"])
    print(f"Validated checkpoint for {config['topic']} at batch {latest}")
