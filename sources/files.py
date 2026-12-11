"""`sas` (local .sas7bdat / .xpt files) and `sftp` (files on an SFTP server)."""
import glob
import os
import posixpath
import tempfile
from fnmatch import fnmatch
from pathlib import Path
from typing import Literal, Optional

import pandas as pd
from pydantic import Field, model_validator

from .base import (Connector, EnvName, SourceError, Strict, read_file, register, require,
                   sas_format, secret)


def _concat(frames: list) -> pd.DataFrame:
    return pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]


class SasConfig(Strict):
    type: Literal["sas"]
    path: str                                                # file or glob
    format: Optional[Literal["sas7bdat", "xport"]] = None    # inferred from the extension
    encoding: str = "utf-8"


@register
class SasConnector(Connector):
    type = "sas"
    name = "SAS dataset"
    Config = SasConfig

    def read(self, schema: dict) -> pd.DataFrame:
        c = self.config
        paths = sorted(glob.glob(c.path))
        if not paths:
            raise SourceError(f"no SAS files match {c.path}")
        fmt = c.format or sas_format(paths[0])
        return _concat([read_file(Path(p), fmt, c.encoding) for p in paths])

    def describe(self) -> dict:
        return {"path": self.config.path}


class SftpConfig(Strict):
    type: Literal["sftp"]
    host: str
    port: int = Field(22, ge=1, le=65535)
    username: str
    password_env: Optional[EnvName] = None
    private_key_path: Optional[str] = None
    private_key_passphrase_env: Optional[EnvName] = None
    remote_path: str                              # file or glob, e.g. /outbound/orders_*.csv
    format: Literal["csv", "parquet", "json", "sas7bdat", "xport"]
    known_hosts_path: Optional[str] = None        # defaults to ~/.ssh/known_hosts
    strict_host_key_checking: bool = True

    @model_validator(mode="after")
    def one_auth(self):
        if bool(self.password_env) == bool(self.private_key_path):
            raise ValueError("set exactly one of password_env or private_key_path")
        return self


@register
class SftpConnector(Connector):
    type = "sftp"
    name = "SFTP files"
    Config = SftpConfig

    def _connect(self):
        c = self.config
        paramiko = require("paramiko", "paramiko")
        client = paramiko.SSHClient()
        known_hosts = c.known_hosts_path or os.path.expanduser("~/.ssh/known_hosts")
        if os.path.exists(known_hosts):
            client.load_host_keys(known_hosts)
        if c.strict_host_key_checking:
            client.set_missing_host_key_policy(paramiko.RejectPolicy())  # unknown host = refuse
        else:
            client.set_missing_host_key_policy(paramiko.WarningPolicy())
        client.connect(
            hostname=c.host, port=c.port, username=c.username,
            password=secret(c.password_env),
            key_filename=os.path.expanduser(c.private_key_path) if c.private_key_path else None,
            passphrase=secret(c.private_key_passphrase_env),
            allow_agent=False, look_for_keys=False, timeout=30,
        )
        return client

    def read(self, schema: dict) -> pd.DataFrame:
        c = self.config
        client = self._connect()
        try:
            sftp = client.open_sftp()
            remote_dir, pattern = posixpath.split(c.remote_path)
            names = sorted(n for n in sftp.listdir(remote_dir or ".") if fnmatch(n, pattern))
            if not names:
                raise SourceError(f"no files match {c.remote_path} on {c.host}")
            frames = []
            with tempfile.TemporaryDirectory() as tmp:
                for name in names:
                    local = Path(tmp) / name
                    sftp.get(posixpath.join(remote_dir, name), str(local))
                    frames.append(read_file(local, c.format))
            return _concat(frames)
        finally:
            client.close()

    def describe(self) -> dict:
        c = self.config
        return {"host": c.host, "remote_path": c.remote_path, "format": c.format}
