import os
import pytest
from source.DynamicConfigurationLoading import get_config, TGConfig

def test_default_config():
    """Test that default config has expected values."""
    # Temporarily unset env vars to test defaults if needed, 
    # but TGConfig reads from .env by default. 
    # We will just verify structure.
    config = TGConfig(_env_file="non_existent_env") 
    assert config.LOG_LEVEL == "INFO"
    assert config.RAG_HOST == "localhost"

def test_env_loading(monkeypatch):
    """Test that environment variables override defaults."""
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("RAG_PORT", "9090")
    
    # Reload config (pydantic settings read env on init)
    config = TGConfig()
    
    assert config.LOG_LEVEL == "DEBUG"
    assert config.RAG_PORT == 9090
