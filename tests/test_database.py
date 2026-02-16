import pytest
import asyncio
from source.Database.DBHelperSQLite import SQLiteRepository

@pytest.mark.asyncio
async def test_create_user(db_repo: SQLiteRepository):
    """Test user creation."""
    user_id = 12345
    name = "Test User"
    
    await db_repo.create_user(user_id, name)
    
    user = await db_repo.get_user(user_id)
    assert user.id == user_id
    assert user.name == name
    assert user.channels == []

@pytest.mark.asyncio
async def test_add_remove_channels(db_repo: SQLiteRepository):
    """Test adding and removing channels for a user."""
    user_id = 999
    await db_repo.create_user(user_id, "Channel Tester")
    
    # Create channels first
    chan1_id = 100
    chan2_id = 101
    await db_repo.create_channel(chan1_id, "Channel 1")
    await db_repo.create_channel(chan2_id, "Channel 2")
    
    # Subscribe user to channels
    await db_repo.update_user_channels(user_id, add=[chan1_id, chan2_id])
    
    user = await db_repo.get_user(user_id)
    assert len(user.channels) == 2
    assert chan1_id in user.channels
    assert chan2_id in user.channels
    
    # Check subscriber count
    ch1 = await db_repo.get_channel(chan1_id)
    assert ch1.subscribers == 1
    
    # Unsubscribe
    unusb_list = await db_repo.update_user_channels(user_id, remove=[chan1_id])
    
    user = await db_repo.get_user(user_id)
    assert len(user.channels) == 1
    assert chan2_id in user.channels
    
    # Check if channel deletion logic triggers (subscriber became 0)
    # The logic in decrement_channel deletes it if subs <= 1 before decrement? 
    # Let's check the implementation logic:
    # if subscribers <= 1: DELETE
    # So if it was 1, it becomes 0 and deletes.
    assert chan1_id in unusb_list
    
    # Verify channel is gone from DB
    with pytest.raises(ValueError, match="Channel not found"):
        await db_repo.get_channel(chan1_id)

@pytest.mark.asyncio
async def test_duplicate_user(db_repo: SQLiteRepository):
    """Test that creating a duplicate user raises ValueError."""
    await db_repo.create_user(1, "User")
    with pytest.raises(ValueError):
        await db_repo.create_user(1, "User Again")

@pytest.mark.asyncio
async def test_delete_user_cascades(db_repo: SQLiteRepository):
    """Test that deleting a user unsubscribes them from channels."""
    user_id = 555
    chan_id = 777
    
    await db_repo.create_user(user_id, "Deletable")
    await db_repo.create_channel(chan_id, "Survivor")
    await db_repo.update_user_channels(user_id, add=[chan_id])
    
    # Delete user
    unsub_list = await db_repo.delete_user(user_id)
    
    # User should be gone
    with pytest.raises(ValueError):
        await db_repo.get_user(user_id)
        
    # Channel should be deleted because it had only 1 subscriber
    assert chan_id in unsub_list
