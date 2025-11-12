import asyncio
import json
import sys
import traceback
from datetime import datetime
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, WebSocketException

class Client:
    """Robust distributed workload client with server-driven heartbeat"""

    def __init__(
        self,
        server_url,
        handler,
        client_name=None,
        max_reconnect_attempts=5,
        reconnect_delay=2,
    ):
        self.server_url = server_url
        self.handler = handler
        self.client_name = client_name or f"Client-{id(self) % 10000:04d}"
        self.max_reconnect_attempts = max_reconnect_attempts
        self.reconnect_delay = reconnect_delay
        self.work_completed = 0
        self.current_work_id = None
        self._shutdown = False

        # Server-provided heartbeat config
        self.heartbeat_enabled = False
        self.heartbeat_interval = None
        self._heartbeat_task = None

    def _log(self, message, level="INFO"):
        """Log with timestamp and client name"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        prefix = f"[{timestamp}][{self.client_name}][{level}]"
        print(f"{prefix} {message}")

    async def _send_heartbeat(self, websocket):
        """Send periodic heartbeats to server"""
        if not self.heartbeat_enabled:
            return

        try:
            while not self._shutdown:
                await asyncio.sleep(self.heartbeat_interval)
                try:
                    await websocket.send(json.dumps({"msg": "heartbeat"}))
                    response = await asyncio.wait_for(websocket.recv(), timeout=5)
                    data = json.loads(response)
                    if data.get("msg") != "heartbeat_ack":
                        self._log("Unexpected heartbeat response", "WARN")
                except asyncio.TimeoutError:
                    self._log("Heartbeat timeout", "WARN")
                except Exception as e:
                    self._log(f"Heartbeat error: {e}", "ERROR")
                    break
        except asyncio.CancelledError:
            pass

    async def _request_work(self, websocket):
        """Request work from server"""
        await websocket.send(json.dumps({"msg": "give_work"}))
        response = await websocket.recv()
        return json.loads(response)

    async def _report_exhausted(self, websocket):
        """Report work completion to server"""
        await websocket.send(json.dumps({"msg": "exhausted"}))
        response = await websocket.recv()
        return json.loads(response)

    async def _report_completed(self, websocket, result):
        """Report final completion to server"""
        await websocket.send(json.dumps({"msg": "completed", "result": result}))
        response = await websocket.recv()
        return json.loads(response)

    async def _report_error(self, websocket, error_msg):
        """Report error to server"""
        try:
            await websocket.send(json.dumps({"msg": "error", "error": error_msg}))
            response = await asyncio.wait_for(websocket.recv(), timeout=5)
            return json.loads(response)
        except Exception as e:
            self._log(f"Failed to report error: {e}", "ERROR")

    def _configure_heartbeat(self, work_response):
        """Configure heartbeat based on server response"""
        if "heartbeat_interval" in work_response:
            self.heartbeat_enabled = True
            self.heartbeat_interval = work_response["heartbeat_interval"]
            self._log(f"Heartbeat enabled: {self.heartbeat_interval}s interval")
        else:
            self.heartbeat_enabled = False
            self._log("Heartbeat disabled by server")

    async def _start_heartbeat(self, websocket):
        """Start heartbeat task if enabled"""
        if self.heartbeat_enabled and self._heartbeat_task is None:
            self._heartbeat_task = asyncio.create_task(self._send_heartbeat(websocket))

    async def _stop_heartbeat(self):
        """Stop heartbeat task"""
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None

    async def _process_work(self, websocket):
        """Main work processing loop"""
        first_work = True

        while not self._shutdown:
            # Request work
            try:
                work_response = await self._request_work(websocket)
            except ConnectionClosed:
                self._log("Connection closed while requesting work", "ERROR")
                raise

            # On first work assignment, configure heartbeat
            if first_work:
                self._configure_heartbeat(work_response)
                await self._start_heartbeat(websocket)
                first_work = False

            # Check response
            if work_response.get("msg") == "no_work":
                self._log("No work remaining - shutting down gracefully")
                return True  # Graceful completion

            if work_response.get("msg") == "error":
                error = work_response.get("error", "Unknown error")
                self._log(f"Server error: {error}", "ERROR")
                await asyncio.sleep(1)
                continue

            if work_response.get("msg") != "work_given":
                self._log(f"Unexpected response: {work_response}", "ERROR")
                await asyncio.sleep(1)
                continue

            # Extract work details
            work = work_response.get("work")
            self.current_work_id = work_response.get("work_id")

            if not work:
                self._log("Received empty work", "ERROR")
                continue

            # Process work
            self._log(f"Processing work {self.current_work_id}: {work}")

            try:
                result = await self.handler(work)

                # Check if handler returned a final result
                if result is not None:
                    self._log(f"Handler returned final result: {result}")
                    await self._report_completed(websocket, result)
                    return True  # Task completed
                else:
                    # Work exhausted, request more
                    self.work_completed += 1
                    self._log(f"Work exhausted (completed {self.work_completed} units)")
                    await self._report_exhausted(websocket)
                    self.current_work_id = None

            except Exception as e:
                error_msg = f"Handler error: {str(e)}"
                self._log(error_msg, "ERROR")

                # Print traceback for debugging
                if "--verbose" in sys.argv or "--debug" in sys.argv:
                    traceback.print_exc()

                # Report error to server
                await self._report_error(websocket, error_msg)

                # Don't break - continue to next work item
                self.current_work_id = None
                await asyncio.sleep(1)

        return False

    async def _connect_and_run(self):
        """Connect to server and run work loop"""
        self._log(f"Connecting to {self.server_url}")

        async with connect(self.server_url) as websocket:
            self._log("Connected successfully")

            try:
                completed = await self._process_work(websocket)
                return completed
            finally:
                self._shutdown = True
                await self._stop_heartbeat()

    async def run(self):
        """Run client with automatic reconnection"""
        attempt = 0

        while attempt < self.max_reconnect_attempts:
            try:
                completed = await self._connect_and_run()

                if completed:
                    self._log("All work completed successfully!")
                    return
                else:
                    self._log("Work loop ended without completion")
                    return

            except ConnectionClosed as e:
                attempt += 1
                self._log(f"Connection closed: {e}", "ERROR")

                if attempt < self.max_reconnect_attempts:
                    delay = self.reconnect_delay * attempt  # Exponential backoff
                    self._log(
                        f"Reconnecting in {delay}s (attempt {attempt}/{self.max_reconnect_attempts})"
                    )
                    await asyncio.sleep(delay)
                else:
                    self._log("Max reconnection attempts reached", "ERROR")
                    raise

            except WebSocketException as e:
                attempt += 1
                self._log(f"WebSocket error: {e}", "ERROR")

                if attempt < self.max_reconnect_attempts:
                    delay = self.reconnect_delay * attempt
                    self._log(
                        f"Reconnecting in {delay}s (attempt {attempt}/{self.max_reconnect_attempts})"
                    )
                    await asyncio.sleep(delay)
                else:
                    self._log("Max reconnection attempts reached", "ERROR")
                    raise

            except KeyboardInterrupt:
                self._log("Interrupted by user")
                self._shutdown = True
                raise

            except Exception as e:
                self._log(f"Unexpected error: {e}", "ERROR")
                traceback.print_exc()
                raise
