from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "DataFlow"
    database_url: str = "sqlite:///./dataflow.db"
    cors_origins: str = "http://localhost:5173"
    app_env: str = "development"
    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[3] / ".env", extra="ignore"
    )


settings = Settings()
