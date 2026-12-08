from pathlib import Path
from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "DataFlow"
    database_url: str = "sqlite:///./dataflow.db"
    cors_origins: str = "http://localhost:5173"
    app_env: str = "development"
    admin_token: SecretStr | None = None
    dataflow_api_token: SecretStr | None = None
    rest_allowed_hosts: str = ""

    @field_validator("admin_token", "dataflow_api_token", mode="before")
    @classmethod
    def blank_secrets_are_unset(cls, value):
        return None if value == "" else value

    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[3] / ".env", extra="ignore"
    )


settings = Settings()
