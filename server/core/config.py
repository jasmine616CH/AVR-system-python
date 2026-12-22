from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    app_env: str = "development"
    app_name: str = "AVR Python Capability Service"
    api_v1_prefix: str = "/api/v1"
    internal_service_key: str = Field(default="", repr=False)
    vehicle_mqtt_enabled: bool = False
    vehicle_business_write_enabled: bool = True
    route_csv_enabled: bool = True
    route_csv_directory: Path = Path(__file__).resolve().parents[2] / 'data' / 'route_csv'
    database_url: str = Field(default="", repr=False)
    redis_url: str = Field(default="", repr=False)
    mqtt_host: str = Field(default="127.0.0.1", min_length=1)
    mqtt_port: int = Field(default=1883, ge=1, le=65535)
    mqtt_username: str = ""
    mqtt_password: str = Field(default="", repr=False)
    mqtt_client_id: str = Field(default="avr-python-vehicle-ingest", min_length=1)
    mqtt_tls: bool = False
    mqtt_ca_file: str = ""
    mqtt_cert_file: str = ""
    mqtt_key_file: str = ""
    telemetry_stale_s: float = Field(default=15.0, ge=1, le=3600, allow_inf_nan=False)
    queue_size: int = Field(default=4096, ge=1, le=100000, validation_alias="INGEST_QUEUE_SIZE")
    max_payload_bytes: int = Field(default=16384, ge=1, le=1048576)

    @model_validator(mode="after")
    def validate_vehicle_settings(self):
        if self.vehicle_mqtt_enabled and not self.vehicle_business_write_enabled:
            raise ValueError("Vehicle telemetry requires the shared vehicle business schema")
        if self.vehicle_mqtt_enabled and not all(
            value.strip() for value in (self.database_url, self.redis_url, self.internal_service_key)
        ):
            raise ValueError("Vehicle MQTT requires DATABASE_URL, REDIS_URL and INTERNAL_SERVICE_KEY")
        if not self.mqtt_host.strip() or not self.mqtt_client_id.strip():
            raise ValueError("MQTT_HOST and MQTT_CLIENT_ID cannot be blank")
        if self.mqtt_password and not self.mqtt_username:
            raise ValueError("MQTT_USERNAME is required with MQTT_PASSWORD")
        if bool(self.mqtt_cert_file) != bool(self.mqtt_key_file):
            raise ValueError("MQTT_CERT_FILE and MQTT_KEY_FILE must be paired")
        if (self.mqtt_ca_file or self.mqtt_cert_file) and not self.mqtt_tls:
            raise ValueError("MQTT_TLS is required with certificate files")
        return self

    @field_validator("api_v1_prefix")
    @classmethod
    def normalize_api_prefix(cls, value: str) -> str:
        prefix = "/" + value.strip("/")
        if prefix == "/":
            raise ValueError("API prefix cannot be empty")
        return prefix


@lru_cache
def get_settings() -> Settings:
    return Settings()
