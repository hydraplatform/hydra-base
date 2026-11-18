"""
Server settings. Values come from environment variables first, then the
``[hydra_server]`` section of hydra.ini. Secrets (database URL, any signing
or HWI trust keys) are read only from the environment and have no defaults.

Settings: host, port, json_path, rpc_path, max_body_bytes (default 200 MB),
session_ttl, cookie flags (secure / samesite), login rate limits, workers.

STATUS: interface only.
"""
from dataclasses import dataclass


@dataclass
class Settings:
    host: str = '127.0.0.1'
    port: int = 8080
    json_path: str = 'json'
    rpc_path: str = 'rpc'
    max_body_bytes: int = 200 * 1024 * 1024


def load_settings() -> Settings:
    raise NotImplementedError
