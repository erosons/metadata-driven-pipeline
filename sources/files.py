"""File-based sources: local SAS datasets (`sas`) and files on an SFTP server (`sftp`)."""
import glob
import os
import posixpath
import tempfile
from fnmatch import fnmatch
from pathlib import Path

import pandas as pd

from .base import SourceError, read_file, require, sas_format, secret


def _concat(frames: list) -> pd.DataFrame:
    return pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]


def read_sas(source: dict, schema: dict) -> pd.DataFrame:
    paths = sorted(glob.glob(source["path"]))
    if not paths:
        raise SourceError(f"no SAS files match {source['path']}")
    fmt = source.get("format") or sas_format(paths[0])
    return _concat([read_file(Path(p), fmt, source.get("encoding", "utf-8")) for p in paths])


def _connect_sftp(source: dict):
    paramiko = require("paramiko", "paramiko")
    client = paramiko.SSHClient()
    known_hosts = source.get("known_hosts_path") or os.path.expanduser("~/.ssh/known_hosts")
    if os.path.exists(known_hosts):
        client.load_host_keys(known_hosts)
    if source.get("strict_host_key_checking", True):
        client.set_missing_host_key_policy(paramiko.RejectPolicy())  # unknown host = refuse
    else:
        client.set_missing_host_key_policy(paramiko.WarningPolicy())
    client.connect(
        hostname=source["host"], port=source.get("port", 22), username=source["username"],
        password=secret(source.get("password_env")),
        key_filename=os.path.expanduser(source["private_key_path"]) if source.get("private_key_path") else None,
        passphrase=secret(source.get("private_key_passphrase_env")),
        allow_agent=False, look_for_keys=False, timeout=30,
    )
    return client


def read_sftp(source: dict, schema: dict) -> pd.DataFrame:
    client = _connect_sftp(source)
    try:
        sftp = client.open_sftp()
        remote_dir, pattern = posixpath.split(source["remote_path"])
        names = sorted(n for n in sftp.listdir(remote_dir or ".") if fnmatch(n, pattern))
        if not names:
            raise SourceError(f"no files match {source['remote_path']} on {source['host']}")
        frames = []
        with tempfile.TemporaryDirectory() as tmp:
            for name in names:
                local = Path(tmp) / name
                sftp.get(posixpath.join(remote_dir, name), str(local))
                frames.append(read_file(local, source["format"]))
        return _concat(frames)
    finally:
        client.close()


def describe(source: dict) -> dict:
    if source["type"] == "sas":
        return {"path": source["path"]}
    return {"host": source["host"], "remote_path": source["remote_path"], "format": source["format"]}
