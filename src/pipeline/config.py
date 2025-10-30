from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    chunk_size: int = 10000
    es_batch_size: int = 2000


SETTINGS = Settings()
