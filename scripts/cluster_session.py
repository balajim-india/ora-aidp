"""
Cluster Session Singleton
============================
Thread-safe singleton that owns the AIDP WebSocket session.
All code execution goes through this - callers never hold session references.

Usage:
    from cluster_session import cluster

    # Initialize once
    await cluster.connect(cluster_id="2ff36c98-...")

    # Execute from anywhere (thread-safe)
    result = await cluster.execute("print('hello')")

    # Clean up
    await cluster.close()

The singleton handles:
- Session recycling every 5 minutes
- Lock-based thread safety (execute blocks during recycle)
- Auto-reconnect on dead connection
- First-byte timeout detection
"""

import asyncio
import threading
import time
import json
import uuid
from typing import Optional, Dict, List

from aidp_executor import AIDPSession


class ClusterSession:
    """Singleton wrapper around AIDPSession. Thread-safe."""

    _instance: Optional['ClusterSession'] = None
    _init_lock = threading.Lock()

    def __new__(cls):
        with cls._init_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._session: Optional[AIDPSession] = None
        self._lock = threading.Lock()
        self._cluster_id: Optional[str] = None
        self._recycle_thread: Optional[threading.Thread] = None
        self._running = False
        self._recycle_count = 0
        self._last_recycle = 0
        self._initialized = True

    async def connect(self, cluster_id: str, **kwargs):
        """Initialize the session. Call once at startup."""
        self._cluster_id = cluster_id
        self._session = AIDPSession(cluster_id=cluster_id, **kwargs)
        # Don't use AIDPSession's built-in recycle - we manage it here
        await self._session.connect()
        self._running = True
        self._last_recycle = time.time()

        # Start our own recycle thread
        self._recycle_thread = threading.Thread(target=self._recycle_loop, daemon=True)
        self._recycle_thread.start()

    async def execute(self, code: str, timeout: float = 300, first_byte_timeout: float = 60) -> dict:
        """Execute code on the cluster. Thread-safe.

        Lock is only held briefly to send the command. Response waiting
        is lock-free so multiple execute() calls can be in-flight simultaneously.
        The recycle thread acquires the lock to prevent sends during recycle.
        """
        import threading

        # Wait if recycle is in progress
        if not self._lock.acquire(timeout=60):
            return {"status": "error", "outputs": [{"type": "error",
                     "ename": "LockTimeout",
                     "evalue": "Could not acquire cluster lock (recycle in progress?)"}]}

        try:
            # Check session health
            if not self._session or not self._session._ws_alive:
                self._lock.release()
                print(f"[cluster] Session dead, waiting for recycle...")
                for _ in range(30):
                    await asyncio.sleep(1)
                    if self._session and self._session._ws_alive:
                        break
                if not self._lock.acquire(timeout=30):
                    return {"status": "error", "outputs": [{"type": "error",
                             "ename": "LockTimeout",
                             "evalue": "Could not re-acquire lock after recycle"}]}

            # Send the execute request (brief lock)
            session = self._session
            msg_id = str(uuid.uuid4())
            session._outputs[msg_id] = []
            event = threading.Event()
            result_holder = {}
            session._pending[msg_id] = {"event": event, "result": result_holder}

            try:
                from aidp_executor import make_execute_request
                msg = make_execute_request(msg_id, session.session_id, code)
                session.ws.send_binary(msg)
            except Exception as e:
                session._pending.pop(msg_id, None)
                session._outputs.pop(msg_id, None)
                session._ws_alive = False
                return {"status": "error", "outputs": [{"type": "error",
                         "ename": "SendError", "evalue": str(e)[:200]}]}
        finally:
            try:
                self._lock.release()
            except RuntimeError:
                pass

        # Wait for response (NO LOCK - multiple calls can wait concurrently)
        start = time.time()
        got_first_byte = False
        while not event.is_set() and (time.time() - start) < timeout:
            await asyncio.sleep(0.1)
            if not got_first_byte and (time.time() - start) > first_byte_timeout:
                if msg_id in session._outputs and len(session._outputs[msg_id]) > 0:
                    got_first_byte = True
                else:
                    session._pending.pop(msg_id, None)
                    session._outputs.pop(msg_id, None)
                    return {"status": "error", "outputs": [{"type": "error",
                             "ename": "FirstByteTimeout",
                             "evalue": f"No output within {first_byte_timeout}s"}]}
            if not got_first_byte and msg_id in session._outputs and len(session._outputs[msg_id]) > 0:
                got_first_byte = True

        if not event.is_set():
            session._pending.pop(msg_id, None)
            session._outputs.pop(msg_id, None)
            return {"status": "error", "outputs": [{"type": "error",
                     "ename": "TimeoutError",
                     "evalue": f"Execution timed out after {timeout}s"}]}

        return result_holder.get("result", {"status": "error", "outputs": []})

    async def upload(self, local_content: str, remote_path: str) -> bool:
        """Upload content to a file on the cluster filesystem. Thread-safe."""
        import base64
        b64 = base64.b64encode(local_content.encode("utf-8")).decode("ascii")
        CHUNK = 45000

        if len(b64) <= CHUNK:
            result = await self.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
print('OK')
""", timeout=30)
        else:
            chunks = [b64[i:i+CHUNK] for i in range(0, len(b64), CHUNK)]
            await self.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=30)
            for chunk in chunks[1:]:
                await self.execute(f"""
import base64, builtins
with builtins.open('{remote_path}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=30)
            result = {"status": "ok"}

        return result.get("status") == "ok"

    async def download(self, remote_path: str) -> Optional[str]:
        """Read a file from the cluster filesystem. Thread-safe."""
        result = await self.execute(f"""
import builtins
with builtins.open('{remote_path}', 'r') as f:
    print(f.read())
""", timeout=30)
        if result.get("status") == "ok":
            from context_tools import _unwrap_aidp_text
            from aidp_executor import format_outputs
            return _unwrap_aidp_text(format_outputs(result.get("outputs", [])))
        return None

    async def file_exists(self, remote_path: str) -> bool:
        """Check if a file exists on the cluster. Thread-safe."""
        result = await self.execute(f"import os; print(os.path.exists('{remote_path}'))", timeout=15)
        if result.get("status") == "ok":
            from context_tools import _unwrap_aidp_text
            from aidp_executor import format_outputs
            output = _unwrap_aidp_text(format_outputs(result.get("outputs", [])))
            return "True" in output
        return False

    async def close(self):
        """Shut down the session."""
        self._running = False
        if self._session:
            await self._session.close()
            self._session = None

    def _recycle_loop(self):
        """Background thread: health ping every 15s, recycle every 5 minutes."""
        RECYCLE_INTERVAL = 300  # 5 minutes
        PING_INTERVAL = 15     # ping every 15s

        while self._running:
            time.sleep(PING_INTERVAL)
            if not self._running:
                break

            now = time.time()
            needs_recycle = False

            # Health ping: try to execute a trivial command
            if self._session and self._session._ws_alive:
                try:
                    if self._lock.acquire(timeout=1):
                        try:
                            # Quick ping - if this hangs, we know the session is dead
                            loop = asyncio.new_event_loop()
                            result = loop.run_until_complete(
                                self._session._execute_locked("print('pong')", timeout=10, first_byte_timeout=8))
                            loop.close()
                            if result.get("status") != "ok":
                                print(f"[cluster] Health ping failed: {result.get('status')}")
                                needs_recycle = True
                        finally:
                            self._lock.release()
                    # If couldn't acquire lock, someone else is using it - that's fine, session is alive
                except Exception as e:
                    print(f"[cluster] Health ping error: {e}")
                    needs_recycle = True
            else:
                needs_recycle = True

            # Scheduled recycle every 5 min
            if not needs_recycle and (now - self._last_recycle) >= RECYCLE_INTERVAL:
                print(f"[cluster] Scheduled 5-min recycle...")
                needs_recycle = True

            if needs_recycle:
                self._do_recycle()

    def _do_recycle(self):
        """Recycle the session. Acquires lock to block all execute() calls."""
        if not self._lock.acquire(timeout=30):
            print(f"[cluster] Recycle: could not acquire lock, will retry")
            return

        try:
            self._recycle_count += 1
            old_id = self._session.session_id if self._session else "none"
            print(f"[cluster] Recycling session #{self._recycle_count} (was {old_id})...")

            # Tear down old
            if self._session:
                self._session._running = False
                self._session._ws_alive = False
                if self._session.ws:
                    try:
                        self._session.ws.close()
                    except Exception:
                        pass

                # Delete old session via REST
                if self._session.session_id and self._session.signer:
                    try:
                        import requests
                        delete_url = (
                            f"{self._session.aidp_endpoint}/20240831/dataLakes/{self._session.lake_ocid}"
                            f"/workspaces/{self._session.workspace_id}/notebook/api/sessions/{self._session.session_id}"
                        )
                        requests.delete(delete_url, auth=self._session.signer, timeout=10)
                    except Exception:
                        pass

            time.sleep(2)

            # Create new session
            loop = asyncio.new_event_loop()
            try:
                self._session = AIDPSession(cluster_id=self._cluster_id)
                loop.run_until_complete(self._session.connect())
                self._last_recycle = time.time()
                print(f"[cluster] Recycled! New session: {self._session.session_id}")
            except Exception as e:
                print(f"[cluster] Recycle failed: {e}")
                # Retry once
                time.sleep(5)
                try:
                    self._session = AIDPSession(cluster_id=self._cluster_id)
                    loop.run_until_complete(self._session.connect())
                    self._last_recycle = time.time()
                    print(f"[cluster] Recycled on retry: {self._session.session_id}")
                except Exception as e2:
                    print(f"[cluster] Recycle retry failed: {e2}")
            finally:
                loop.close()
        finally:
            self._lock.release()

    @property
    def session_id(self):
        return self._session.session_id if self._session else None

    @property
    def cluster_id(self):
        return self._cluster_id


# Global singleton
cluster = ClusterSession()
