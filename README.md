# Distributed Workload

A Python package for distributed workload processing with visual progress tracking.

## Features

- 🚀 Distribute work across multiple clients
- 📊 Real-time visual progress tracking
- 💾 Progress persistence and resume capability
- 🔄 Automatic retry and reconnection
- ❤️ Optional heartbeat monitoring
- 🎯 Multiple work ordering strategies (forward, reverse, random)

## Installation

### From GitHub
```bash
pip install git+https://github.com/mannu691/orchestrator-py.git
```

### From source
```bash
git clone https://github.com/mannu691/orchestrator-py.git
cd orchestrator-py
pip install -e .
```
## Server

```python
from distributed_workload import Server, OrderType

# Define workload
workload = {
    0: {"task": "process_0"},
    1: {"task": "process_1"},
    2: {"task": "process_2"},
}

# Create server
server = Server(
    workload=workload,
    server_id="my_custom_job",
    order=OrderType.RANDOM,
    persist=True,
    heartbeat_timeout=30
)

# Run server
import asyncio
asyncio.run(server.start(host="0.0.0.0", port=8765))
```

## Client
```python
from distributed_workload import Client
import asyncio

async def my_handler(work):
    """Process work unit"""
    print(f"Processing: {work}")
    
    # Do work here
    result = process_data(work)
    
    # Return None to continue, or a value to signal completion
    if result == "found":
        return {"status": "complete", "result": result}
    return None

# Create client
client = Client(
    server_url="ws://localhost:8765",
    handler=my_handler,
    client_name="MyWorker"
)

# Run client
asyncio.run(client.run())
```

MIT License - see LICENSE file for details