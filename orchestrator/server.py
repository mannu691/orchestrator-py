import asyncio
import uuid
import json
import signal
import time
import random
import sys
from datetime import datetime
from websockets.asyncio.server import serve
from collections import defaultdict
from enum import Enum


class OrderType(Enum):
    """Work ordering strategies"""

    FORWARD = "forward"
    REVERSE = "reverse"
    RANDOM = "random"


class StatusBar:
    """Terminal status bar with per-unit character visualization"""

    def __init__(self, total_work, work_ids):
        self.total = total_work
        self.work_ids = work_ids
        self.work_status = {
            wid: "░" for wid in work_ids
        }  # '░' pending, '▒' running, '█' completed, '✗' failed
        self.start_time = time.time()
        self.completed_count = 0
        self.running_count = 0
        self.failed_count = 0

        # Create status line template
        self._render_header()

    def _render_header(self):
        """Render the header section (stays at top)"""
        # Clear screen and move cursor to top
        print("\033[2J\033[H", end="")

        # Print header
        print("=" * 80)
        print("DISTRIBUTED WORKLOAD SERVER - STATUS")
        print("=" * 80)

    def update(self, work_id, status):
        """Update status of a specific work unit

        Args:
            work_id: ID of work unit
            status: '░' (pending), '▒' (running), '█' (completed), '✗' (failed)
        """
        old_status = self.work_status.get(work_id)
        self.work_status[work_id] = status

        # Update counts
        if old_status == "█" and status != "█":
            self.completed_count -= 1
        elif old_status != "█" and status == "█":
            self.completed_count += 1

        if old_status == "▒" and status != "▒":
            self.running_count -= 1
        elif old_status != "▒" and status == "▒":
            self.running_count += 1

        if old_status == "✗" and status != "✗":
            self.failed_count -= 1
        elif old_status != "✗" and status == "✗":
            self.failed_count += 1

    def render(self):
        """Render the complete status display"""
        # Move cursor to top and render header
        print("\033[H", end="")
        self._render_header()

        # Calculate progress
        progress = self.completed_count / self.total if self.total > 0 else 0
        elapsed = time.time() - self.start_time
        eta = (elapsed / progress - elapsed) if progress > 0 else 0

        # Format time
        elapsed_str = self._format_time(elapsed)
        eta_str = self._format_time(eta) if progress > 0 else "N/A"

        # Stats line
        remaining = self.total - self.completed_count - self.failed_count
        print(
            f"Progress: {self.completed_count}/{self.total} ({progress*100:.1f}%) | "
            f"Running: {self.running_count} | Remaining: {remaining} | Failed: {self.failed_count}"
        )
        print(f"Time: {elapsed_str} | ETA: {eta_str}")
        print()

        # Work units visualization
        print("Work Units: (░=pending ▒=running █=completed ✗=failed)")

        # Display work units in rows of 40 characters
        chars_per_row = 40
        for idx, work_id in enumerate(self.work_ids):
            if idx > 0 and idx % chars_per_row == 0:
                print()
            print(self.work_status[work_id], end="")

        print()
        print("=" * 80)
        print("LOGS:")
        print("-" * 80)

        # Ensure output is flushed
        sys.stdout.flush()

    def _format_time(self, seconds):
        """Format seconds into HH:MM:SS"""
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        secs = int(seconds % 60)
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"


class Server:
    def __init__(
        self,
        workload,
        server_id,
        order=OrderType.FORWARD,
        random_seed=None,
        debug=False,
        heartbeat_timeout=None,
        max_retries=3,
        persist=False,
    ):
        self.workload = workload
        self.server_id = server_id
        self.order = order
        self.persist = persist
        self.persist_file = f"{server_id}_progress.json"
        self.running = {}  # client_id -> (work_id, assignment_time)
        self.completed = []
        self.failed = []
        self.retry_count = defaultdict(int)  # work_id -> retry_count
        self._shutdown = asyncio.Event()
        self.debug = debug
        self.heartbeat_timeout = heartbeat_timeout
        self.heartbeat_enabled = heartbeat_timeout is not None
        self.max_retries = max_retries
        self.clients = {}  # client_id -> websocket
        self.client_heartbeats = {}  # client_id -> last_heartbeat_time
        self.final_result = None

        # Order the work according to strategy
        work_ids = list(workload.keys())
        if order == OrderType.FORWARD:
            self.remaining = work_ids
        elif order == OrderType.REVERSE:
            self.remaining = list(reversed(work_ids))
        elif order == OrderType.RANDOM:
            if random_seed is not None:
                random.seed(random_seed)
            self.remaining = work_ids.copy()
            random.shuffle(self.remaining)

        # Load progress if persisting and file exists
        if self.persist:
            self._load_progress()

        # Initialize status bar with ordered work IDs (maintain original order)
        all_work_ids = work_ids.copy()  # Use original ordered list
        self.status_bar = StatusBar(len(workload), all_work_ids)

        # Update status bar for already completed/failed work
        for work_id in self.completed:
            self.status_bar.update(work_id, "█")
        for work_id in self.failed:
            self.status_bar.update(work_id, "✗")

    def _load_progress(self):
        """Load progress from persistence file"""
        import os

        if not os.path.exists(self.persist_file):
            return

        try:
            with open(self.persist_file, "r") as f:
                data = json.load(f)

            saved_completed = data.get("completed", [])
            saved_failed = data.get("failed", [])

            # Remove completed and failed items from remaining
            self.completed = saved_completed
            self.failed = saved_failed
            self.remaining = [
                wid
                for wid in self.remaining
                if wid not in saved_completed and wid not in saved_failed
            ]

            print(f"\n[PERSISTENCE] Loaded progress from {self.persist_file}")
            print(
                f"[PERSISTENCE] Completed: {len(self.completed)}, Failed: {len(self.failed)}, Remaining: {len(self.remaining)}"
            )
            print()

        except Exception as e:
            print(f"\n[PERSISTENCE][ERROR] Failed to load progress: {e}\n")

    def _save_progress(self):
        """Save progress to persistence file"""
        if not self.persist:
            return

        try:
            data = {
                "server_id": self.server_id,
                "completed": self.completed,
                "failed": self.failed,
                "timestamp": datetime.now().isoformat(),
            }

            with open(self.persist_file, "w") as f:
                json.dump(data, f, indent=2)

        except Exception as e:
            self._log(f"Failed to save progress: {e}", level="ERROR")

    def shutdown(self):
        """Gracefully shutdown the server"""
        if not self._shutdown.is_set():
            self._shutdown.set()

    async def monitor_heartbeats(self):
        """Monitor client heartbeats and reassign stale work"""
        if not self.heartbeat_enabled:
            return

        while not self._shutdown.is_set():
            await asyncio.sleep(5)  # Check every 5 seconds
            current_time = time.time()

            stale_clients = []
            for client_id, last_heartbeat in list(self.client_heartbeats.items()):
                if current_time - last_heartbeat > self.heartbeat_timeout:
                    stale_clients.append(client_id)

            for client_id in stale_clients:
                await self._handle_client_timeout(client_id)

    async def _handle_client_timeout(self, client_id):
        """Handle client timeout by reassigning work"""
        if client_id in self.running:
            work_id, _ = self.running[client_id]
            del self.running[client_id]

            # Update status bar
            self.status_bar.update(work_id, "░")

            # Check retry limit
            self.retry_count[work_id] += 1
            if self.retry_count[work_id] < self.max_retries:
                self.remaining.append(work_id)
                self._log(
                    f"[{client_id}][Timeout] - Reassigning work {work_id} (retry {self.retry_count[work_id]})"
                )
            else:
                self.failed.append(work_id)
                self.status_bar.update(work_id, "✗")
                self._log(
                    f"[{client_id}][Timeout] - Work {work_id} exceeded max retries"
                )

        # Remove client
        if client_id in self.clients:
            del self.clients[client_id]
        if client_id in self.client_heartbeats:
            del self.client_heartbeats[client_id]

        self.status_bar.render()

    def _log(self, message, level="INFO"):
        """Log message with timestamp"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        print(f"[{timestamp}][{level}] {message}")
        sys.stdout.flush()

    async def handler(self, websocket):
        """Handle websocket connections from clients"""
        client_id = str(uuid.uuid4())[:8]  # Shorter ID for readability
        self.clients[client_id] = websocket

        if self.heartbeat_enabled:
            self.client_heartbeats[client_id] = time.time()

        self._log(f"[{client_id}][Connected]")
        self.status_bar.render()

        try:
            async for message in websocket:
                # Update heartbeat
                if self.heartbeat_enabled:
                    self.client_heartbeats[client_id] = time.time()

                try:
                    payload = json.loads(message)
                except json.JSONDecodeError:
                    await websocket.send(
                        json.dumps({"msg": "error", "error": "Invalid JSON"})
                    )
                    continue

                if self.debug:
                    self._log(f"[{client_id}][Received] - {json.dumps(payload)}")

                result = await self._handle_message(client_id, payload)
                await websocket.send(json.dumps(result))

                self.status_bar.render()

        except Exception as e:
            self._log(f"[{client_id}][Error] - {str(e)}")
            await self._handle_client_disconnect(client_id)
        finally:
            await self._handle_client_disconnect(client_id)

    async def _handle_message(self, client_id, payload):
        """Handle incoming messages from clients"""
        msg_type = payload.get("msg")

        if msg_type == "give_work":
            return await self._handle_give_work(client_id)

        elif msg_type == "exhausted":
            return await self._handle_exhausted(client_id)

        elif msg_type == "completed":
            return await self._handle_completed(client_id, payload)

        elif msg_type == "error":
            return await self._handle_error(client_id, payload)

        elif msg_type == "heartbeat":
            return {"msg": "heartbeat_ack"}

        else:
            return {"msg": "error", "error": "Unknown message type"}

    async def _handle_give_work(self, client_id):
        """Assign work to a client"""
        if len(self.remaining) == 0:
            return {"msg": "no_work"}

        work_id = self.remaining.pop(0)  # Take from front (ordered)
        work = self.workload[work_id]
        self.running[client_id] = (work_id, time.time())

        # Update status bar
        self.status_bar.update(work_id, "▒")

        self._log(f"[{client_id}][Work Given] - {work_id}")

        response = {"msg": "work_given", "work_id": work_id, "work": work}

        # Include heartbeat config if enabled
        if self.heartbeat_enabled:
            # Give client 80% of timeout as their interval (some leeway)
            response["heartbeat_interval"] = int(self.heartbeat_timeout * 0.8)

        return response

    async def _handle_exhausted(self, client_id):
        """Mark work as completed by a client"""
        if client_id not in self.running:
            return {"msg": "error", "error": "No work assigned"}

        work_id, _ = self.running[client_id]
        del self.running[client_id]
        self.completed.append(work_id)

        # Update status bar
        self.status_bar.update(work_id, "█")

        # Save progress if persisting
        self._save_progress()

        self._log(f"[{client_id}][Work Exhausted] - {work_id}")

        return {"msg": "ack"}

    async def _handle_completed(self, client_id, payload):
        """Handle completion of all work"""
        result = payload.get("result", {})
        self.final_result = result

        self._log(f"[{client_id}][Completed] - {json.dumps(result)}")

        self.shutdown()
        return {"msg": "ack"}

    async def _handle_error(self, client_id, payload):
        """Handle error from client"""
        error_msg = payload.get("error", "Unknown error")

        if client_id in self.running:
            work_id, _ = self.running[client_id]
            del self.running[client_id]

            # Retry logic
            self.retry_count[work_id] += 1
            if self.retry_count[work_id] < self.max_retries:
                self.remaining.insert(0, work_id)  # Put at front for immediate retry
                self.status_bar.update(work_id, "░")
                self._log(
                    f"[{client_id}][Client Error] - {error_msg} (retry {self.retry_count[work_id]})"
                )
            else:
                self.failed.append(work_id)
                self.status_bar.update(work_id, "✗")
                self._save_progress()  # Save when work fails
                self._log(
                    f"[{client_id}][Client Error] - {error_msg} (max retries exceeded)"
                )

        return {"msg": "ack"}

    async def _handle_client_disconnect(self, client_id):
        """Handle client disconnection"""
        if client_id in self.running:
            work_id, _ = self.running[client_id]
            del self.running[client_id]

            # Reassign work
            self.retry_count[work_id] += 1
            if self.retry_count[work_id] < self.max_retries:
                self.remaining.insert(0, work_id)
                self.status_bar.update(work_id, "░")
            else:
                self.failed.append(work_id)
                self.status_bar.update(work_id, "✗")
                self._save_progress()  # Save when work fails

        if client_id in self.clients:
            del self.clients[client_id]
        if client_id in self.client_heartbeats:
            del self.client_heartbeats[client_id]

        self._log(f"[{client_id}][Disconnected]")
        self.status_bar.render()

    async def start(self, host="localhost", port=8765):
        """Start the server"""
        loop = asyncio.get_running_loop()

        # Setup signal handlers
        try:
            loop.add_signal_handler(signal.SIGINT, self._shutdown.set)
            loop.add_signal_handler(signal.SIGTERM, self._shutdown.set)
        except NotImplementedError:
            # Windows doesn't support signal handlers in asyncio
            pass

        # Initial render
        self.status_bar.render()
        self._log("Starting Distributed Workload Server")
        self._log(f"Server ID: {self.server_id}")
        self._log(f"Total Workloads: {len(self.workload)}")
        self._log(f"Server: ws://{host}:{port}")
        self._log(f"Order: {self.order.value}")
        if self.heartbeat_enabled:
            self._log(f"Heartbeat Timeout: {self.heartbeat_timeout}s")
        else:
            self._log("Heartbeat: Disabled")
        self._log(f"Max Retries: {self.max_retries}")
        self._log(f"Persist: {'Enabled' if self.persist else 'Disabled'}")
        if self.persist:
            self._log(f"Progress File: {self.persist_file}")
        self._log("-" * 80)

        # Start heartbeat monitor
        monitor_task = asyncio.create_task(self.monitor_heartbeats())

        try:
            async with serve(self.handler, host, port) as server:
                await self._shutdown.wait()
        finally:
            monitor_task.cancel()

            # Final summary
            self._log("=" * 80)
            self._log("SERVER SHUTDOWN")
            self._log(f"Completed: {len(self.completed)}/{len(self.workload)}")
            self._log(f"Failed: {len(self.failed)}")
            self._log(f"Remaining: {len(self.remaining)}")
            self._log(f"In Progress: {len(self.running)}")

            if self.final_result:
                self._log(f"Final Result: {json.dumps(self.final_result, indent=2)}")

            # Final save on shutdown
            if self.persist:
                self._save_progress()
                self._log(f"Progress saved to {self.persist_file}")

