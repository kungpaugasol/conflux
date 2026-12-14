"""Runtime configuration for the intelligence service."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="INTEL_", env_file=".env", extra="ignore")

    environment: str = "development"
    host: str = "0.0.0.0"
    http_port: int = 8081
    grpc_port: int = 50051
    grpc_workers: int = 8
    gateway_url: str = "http://gateway-go:8080"


settings = Settings()
