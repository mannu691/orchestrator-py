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
pip install git+https://github.com/yourusername/distributed-workload.git
```

### From source
```bash
git clone https://github.com/yourusername/distributed-workload.git
cd distributed-workload
pip install -e .
```

## Quick Start

### Start a Server
```bash
dw-server --id my_job --workload-size 100 --persist --order forward
```

### Start Clients
```bash
# Terminal 1
dw-client --name Worker-1 --handler search

# Terminal 2
dw-client --name Worker-2 --handler search

# Terminal 3
dw-client --name Worker-3 --handler search
```

## Usage

### Server Options
```bash
dw-server --help
```

**Required:**
- `--id`: Server ID (used for persistence filename)

**Optional:**
- `--host`: Server host (default: localhost)
- `--port`: Server port (default: 8765)
- `--order`: Work order: forward, reverse, random (default: forward)
- `--seed`: Random seed for random order
- `--heartbeat`: Heartbeat timeout in seconds
- `--retries`: Max retry attempts (default: 3)
- `--persist`: Enable progress persistence
- `--workload-size`: Number of work units (default: 10)
- `--chunk-size`: Size of each chunk (default: 1000)

### Client Options
```bash
dw-client --help
```

- `--server`: Server URL (default: ws://localhost:8765)
- `--name`: Client name for identification
- `--handler`: Handler type: search, sum, primes (default: search)
- `--verbose`: Enable verbose logging
- `--debug`: Enable debug mode

## Programming API

### Custom Server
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

### Custom Client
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

## Examples

See the `examples/` directory for custom handler implementations.

## License

MIT License - see LICENSE file for details