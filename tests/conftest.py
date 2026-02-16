import pytest
import pytest_asyncio
import tempfile
import os
import asyncio
from source.Database.DBHelperSQLite import SQLiteRepository

@pytest.fixture(scope="session")
def event_loop():
    """Create an instance of the default event loop for each test case."""
    policy = asyncio.get_event_loop_policy()
    loop = policy.new_event_loop()
    yield loop
    loop.close()

@pytest_asyncio.fixture
async def db_repo():
    """
    Creates a temporary database file for testing.
    We cannot use :memory: easily because DBHelperSQLite re-connects,
    and :memory: is cleared on disconnect.
    """
    # Create a temp file
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd) # Close the file descriptor, we just need the path
    
    try:
        repo = await SQLiteRepository.create(path=path)
        yield repo
    finally:
        # Cleanup
        if os.path.exists(path):
            os.remove(path)
