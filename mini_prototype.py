import asyncio
import json
import uuid
from datetime import datetime
import redis.asyncio as aioredis

# Configuration
REDIS_URL = "redis://localhost:6079"
TRAFFIC_CHANNEL = "city:traffic"
ECONOMY_CHANNEL = "city:economy"

async def supervisor_logger():
    """
    The Orchestrator/Supervisor task.
    Listens to ALL city channels and logs the raw communication stream.
    """
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    pubsub = r.pubsub()
    
    # Subscribe to all channels using a wildcard pattern
    await pubsub.psubscribe("city:*")
    print("[Supervisor] Online. Intercepting and logging all city communications...\n")
    
    try:
        async for message in pubsub.listen():
            if message["type"] == "pmessage":
                channel = message["channel"]
                data = json.loads(message["data"])
                
                print(f"--- [SUPERVISOR LOG] ---")
                print(f"Timestamp: {data['timestamp']}")
                print(f"Channel:   {channel}")
                print(f"Sender:    {data['sender']}")
                print(f"Type:      {data['message_type']} (Priority: {data['priority']})")
                print(f"Payload:   {data['payload']}")
                print(f"------------------------\n")
    except asyncio.CancelledError:
        print("[Supervisor] Shutting down logger.")
    finally:
        await pubsub.punsubscribe("city:*")
        await r.close()

async def traffic_agent():
    """
    Simulates the Traffic Agent.
    Listens for updates from Economy and reacts asynchronously.
    """
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    pubsub = r.pubsub()
    await pubsub.subscribe(ECONOMY_CHANNEL)
    
    print("[Traffic Agent] Listening for Economy updates...")
    
    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                data = json.loads(message["data"])
                
                # React if the Economy agent announces a factory boom
                if data["payload"].get("event") == "FACTORY_BOOM":
                    print("[Traffic Agent] Received FACTORY_BOOM alert. Calculating road stress...")
                    await asyncio.sleep(1) # Simulate quick calculation lag
                    
                    # Send a response back
                    response_msg = {
                        "id": str(uuid.uuid4()),
                        "sender": "TrafficAgent",
                        "message_type": "INFORM",
                        "priority": "MEDIUM",
                        "payload": {"action": "PRE_ADJUSTING_TRAFFIC_LIGHTS", "target_zone": "Industrial District"},
                        "timestamp": datetime.now().isoformat()
                    }
                    await r.publish(TRAFFIC_CHANNEL, json.dumps(response_msg))
                    print("[Traffic Agent] Sent traffic mitigation plan to message bus.")
                    
    except asyncio.CancelledError:
        print("[Traffic Agent] Shutting down.")
    finally:
        await pubsub.unsubscribe(ECONOMY_CHANNEL)
        await r.close()

async def economy_agent():
    """
    Simulates the Economy Agent.
    Periodically broadcasts economic shocks or updates to the city.
    """
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    await asyncio.sleep(2) # Give other agents a moment to boot up
    
    print("[Economy Agent] Initialized market tracking...")
    
    try:
        # Trigger an economic event
        print("[Economy Agent] Market shock detected: Industrial Boom!")
        boom_msg = {
            "id": str(uuid.uuid4()),
            "sender": "EconomyAgent",
            "message_type": "ALERT",
            "priority": "HIGH",
            "payload": {"event": "FACTORY_BOOM", "gdp_growth_estimate": "+2.4%"},
            "timestamp": datetime.now().isoformat()
        }
        
        # Broadcast to the economy channel
        await r.publish(ECONOMY_CHANNEL, json.dumps(boom_msg))
        
        # Keep the task alive to prevent early termination during the demo
        while True:
            await asyncio.sleep(1)
            
    except asyncio.CancelledError:
        print("[Economy Agent] Shutting down.")
    finally:
        await r.close()

async def main():
    # Run all three distinct system components concurrently using asyncio tasks
    supervisor_task = asyncio.create_task(supervisor_logger())
    traffic_task = asyncio.create_task(traffic_agent())
    economy_task = asyncio.create_task(economy_agent())
    
    # Run the mini-simulation loop for 8 seconds, then clean up
    await asyncio.sleep(8)
    
    print("Stopping simulation tasks...")
    supervisor_task.cancel()
    traffic_task.cancel()
    economy_task.cancel()
    await asyncio.gather(supervisor_task, traffic_task, economy_task, return_exceptions=True)

if __name__ == "__main__":
    asyncio.run(main())