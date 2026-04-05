"""
Cluster Session Singleton + Stateless Pool
==========================================
Two-tier WebSocket access to the AIDP cluster:

1. ClusterSession (singleton) — main executor:
   - Single WebSocket, asyncio.Lock
   - Serializes code execution (kernel state is shared)
   - Lock window: acquire → ws.send → await response → release
   - asyncio.Lock: waiting coroutines yield to each other (event loop stays alive)
   - Async recycle task: cooperative, no threading.Thread, no asyncio.new_event_loop()

2. StatelessPool — concurrent I/O:
   - 3 independent WebSocket sessions
   - No lock, no shared state
   - File I/O (exists, upload, download), path checks, catalog queries route here
   - asyncio.Queue for fair round-robin across pool sessions

Usage:
    from cluster_session import cluster

    await cluster.connect(cluster_id="2ff36c98-...")

    # Code execution (serialized)
    result = await cluster.execute("print('hello')")

    # Stateless I/O (concurrent, pool)
    exists = await cluster.file_exists("/tmp/foo.txt")
    ok = await cluster.upload("content", "/tmp/foo.txt")
    text = await cluster.download("/tmp/foo.txt")

    # Explicit stateless (for tools)
    result = await cluster.run_stateless("import os; print(os.listdir('/'))")

    await cluster.close()
"""

import asyncio
import time
import json
import base64
from typing import Optional, List

from aidp_executor import AIDPSession


# ─── Stateless Pool ─────────────────────────────────────────────────────


class StatelessPool:
    """Pool of independent WebSocket sessions for concurrent stateless I/O.

    Each session has its own Python namespace — no shared kernel state.
    Operations: file exists/read/write, path checks, catalog queries.
    """

    def __init__(self, cluster_id: str, size: int = 3):
        self._cluster_id = cluster_id
        self._size = size
        self._queue: Optional[asyncio.Queue] = None

    async def start(self):
        self._queue = asyncio.Queue()
        for i in range(self._size):
            # Each pool session uses a unique path so AIDP creates independent kernels
            s = AIDPSession(cluster_id=self._cluster_id,
                            session_name=f"aidp_pool_session_{i}")
            await s.connect()
            await self._queue.put(s)
        print(f"[pool] Started {self._size} stateless sessions")

    async def run(self, code: str, timeout: float = 30) -> dict:
        """Run code on any available pool session. Concurrent, no ordering guarantee."""
        session = await self._queue.get()
        try:
            if not session._ws_alive:
                try:
                    await session.close()
                except Exception:
                    pass
                session = AIDPSession(cluster_id=self._cluster_id)
                await session.connect()
            return await session._execute_locked(code, timeout, first_byte_timeout=15)
        finally:
            await self._queue.put(session)

    async def stop(self):
        if not self._queue:
            return
        sessions = []
        while not self._queue.empty():
            sessions.append(await self._queue.get())
        for s in sessions:
            try:
                await s.close()
            except Exception:
                pass


# ─── Cluster Session Singleton ───────────────────────────────────────────


class ClusterSession:
    """Singleton: owns the AIDP main executor + stateless pool.

    Main executor: asyncio.Lock serializes one WS round-trip at a time.
    Stateless pool: 3 sessions for concurrent file I/O / path checks.
    Recycle: asyncio.Task (cooperative, no threading, no isolated loops).
    """

    _instance: Optional['ClusterSession'] = None
    _init_lock = asyncio.Lock()

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._session: Optional[AIDPSession] = None
        self._lock = asyncio.Lock()          # asyncio.Lock: cooperative wait, no event loop freeze
        self._cluster_id: Optional[str] = None
        self._recycle_task: Optional[asyncio.Task] = None
        self._pool: Optional[StatelessPool] = None
        self._running = False
        self._recycle_count = 0
        self._last_recycle = 0
        self._initialized = True

    async def connect(self, cluster_id: str, **kwargs):
        """Initialize the session and pool. Call once at startup."""
        self._cluster_id = cluster_id
        self._session = AIDPSession(cluster_id=cluster_id, **kwargs)
        await self._session.connect()
        self._running = True
        self._last_recycle = time.time()

        # Start stateless pool (3 concurrent sessions)
        self._pool = StatelessPool(cluster_id=cluster_id, size=3)
        await self._pool.start()

        # Start async recycle task (replaces threading.Thread)
        if self._recycle_task and not self._recycle_task.done():
            self._recycle_task.cancel()
            try:
                await self._recycle_task
            except asyncio.CancelledError:
                pass
        self._recycle_task = asyncio.create_task(self._recycle_loop_async())

    async def execute(self, code: str, timeout: float = 300, first_byte_timeout: float = 60) -> dict:
        """Execute code on the main kernel. Serialized via asyncio.Lock.

        Lock window: acquire → ws.send → await response → release.
        With asyncio.Lock, waiting coroutines yield cooperatively — the event
        loop stays alive for Opus API calls, asyncio tasks, etc.
        """
        async with self._lock:
            if not self._session or not self._session._ws_alive:
                return {"status": "error", "outputs": [{"type": "error",
                         "ename": "SessionDead",
                         "evalue": "Session not connected. Recycle should restore it."}]}
            return await self._session._execute_locked(code, timeout, first_byte_timeout)

    async def run_stateless(self, code: str, timeout: float = 30) -> dict:
        """Run stateless I/O code on the pool. Concurrent, no lock.

        Use for: file exists/read/write, path checks, catalog queries,
        inspect_package_source, explore_path, describe_table, etc.
        Do NOT use for: code that depends on main kernel state (variables, imports).
        """
        if self._pool:
            return await self._pool.run(code, timeout)
        # Fallback if pool not started (shouldn't happen)
        return await self.execute(code, timeout)

    async def upload(self, local_content: str, remote_path: str) -> bool:
        """Upload content to a file on the cluster filesystem. Uses stateless pool."""
        b64 = base64.b64encode(local_content.encode("utf-8")).decode("ascii")
        CHUNK = 45000

        if len(b64) <= CHUNK:
            result = await self.run_stateless(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
print('OK')
""", timeout=30)
        else:
            chunks = [b64[i:i+CHUNK] for i in range(0, len(b64), CHUNK)]
            await self.run_stateless(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=30)
            for chunk in chunks[1:]:
                await self.run_stateless(f"""
import base64, builtins
with builtins.open('{remote_path}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=30)
            result = {"status": "ok"}

        return result.get("status") == "ok"

    async def download(self, remote_path: str) -> Optional[str]:
        """Read a file from the cluster filesystem. Uses stateless pool."""
        result = await self.run_stateless(f"""
import builtins
with builtins.open('{remote_path}', 'r') as f:
    print(f.read())
""", timeout=30)
        if result.get("status") == "ok":
            from context_tools import _unwrap_aidp_text
            from aidp_executor import format_outputs
            raw = format_outputs(result.get("outputs", []))
            # _unwrap_aidp_text handles the AIDP JSON wrapper; deduplicate duplicates
            unwrapped = _unwrap_aidp_text(raw)
            # If unwrap didn't work (multiple JSON chunks), try first chunk only
            if unwrapped.startswith('[{"type"') or unwrapped.startswith('[{"type":'):
                outputs = result.get("outputs", [])
                if outputs:
                    first = outputs[0].get("text", "")
                    unwrapped = _unwrap_aidp_text(first)
            return unwrapped
        return None

    async def file_exists(self, remote_path: str) -> bool:
        """Check if a file exists on the cluster. Uses stateless pool."""
        result = await self.run_stateless(
            f"import os; print(os.path.exists('{remote_path}'))", timeout=15)
        if result.get("status") == "ok":
            from context_tools import _unwrap_aidp_text
            from aidp_executor import format_outputs
            output = _unwrap_aidp_text(format_outputs(result.get("outputs", [])))
            return "True" in output
        return False

    async def close(self):
        """Shut down executor, pool, and recycle task."""
        self._running = False
        if self._recycle_task and not self._recycle_task.done():
            self._recycle_task.cancel()
            try:
                await self._recycle_task
            except asyncio.CancelledError:
                pass
        if self._pool:
            await self._pool.stop()
            self._pool = None
        if self._session:
            await self._session.close()
            self._session = None

    # ─── Async Recycle Loop ───────────────────────────────────────────

    async def _recycle_loop_async(self):
        """Async task: health ping every 30s, scheduled recycle every 5 min.

        Runs as asyncio.create_task() — cooperative, no threading.Thread,
        no asyncio.new_event_loop(). Acquires asyncio.Lock cooperatively.
        """
        RECYCLE_INTERVAL = 300   # 5 minutes
        PING_INTERVAL = 30       # ping every 30s

        while self._running:
            await asyncio.sleep(PING_INTERVAL)
            if not self._running:
                break

            now = time.time()
            needs_recycle = False

            # Health ping — acquires lock cooperatively (no event loop freeze)
            if self._session and self._session._ws_alive:
                try:
                    async with self._lock:
                        result = await self._session._execute_locked(
                            "print('pong')", timeout=10, first_byte_timeout=8)
                    if result.get("status") != "ok":
                        print(f"[cluster] Health ping failed ({result.get('status')}), recycling...")
                        needs_recycle = True
                except Exception as e:
                    print(f"[cluster] Ping error: {e}, recycling...")
                    needs_recycle = True
            else:
                print(f"[cluster] Session dead, recycling...")
                needs_recycle = True

            # Scheduled 5-min recycle
            if not needs_recycle and (now - self._last_recycle) >= RECYCLE_INTERVAL:
                print(f"[cluster] Scheduled 5-min recycle...")
                needs_recycle = True

            if needs_recycle:
                await self._do_recycle_async()

    async def _do_recycle_async(self):
        """Tear down and recreate the main executor session.

        Acquires asyncio.Lock — blocks execute() calls during recycle.
        Pool sessions are independent and not recycled here.
        """
        async with self._lock:
            self._recycle_count += 1
            old_id = self._session.session_id if self._session else "none"
            print(f"[cluster] Recycling session #{self._recycle_count} (was {old_id})...")

            # Tear down old session
            if self._session:
                self._session._running = False
                self._session._ws_alive = False
                if self._session.ws:
                    try:
                        self._session.ws.close()
                    except Exception:
                        pass
                # REST delete in executor (blocking HTTP)
                if self._session.session_id and self._session.signer:
                    old_session = self._session
                    loop = asyncio.get_event_loop()
                    await loop.run_in_executor(None, self._delete_session_rest, old_session)

            await asyncio.sleep(2)

            # Create new session
            for attempt in range(2):
                try:
                    self._session = AIDPSession(cluster_id=self._cluster_id,
                                                session_name="aidp_executor_session")
                    await self._session.connect()
                    self._last_recycle = time.time()
                    print(f"[cluster] Recycled! New session: {self._session.session_id}")
                    return
                except Exception as e:
                    print(f"[cluster] Recycle attempt {attempt + 1} failed: {e}")
                    if attempt == 0:
                        await asyncio.sleep(5)
            print(f"[cluster] All recycle attempts failed — session may be unavailable")

    @staticmethod
    def _delete_session_rest(session: AIDPSession):
        """Synchronous REST DELETE for old session. Runs in executor thread."""
        import requests
        try:
            url = (
                f"{session.aidp_endpoint}/20240831/dataLakes/{session.lake_ocid}"
                f"/workspaces/{session.workspace_id}/notebook/api/sessions/{session.session_id}"
            )
            requests.delete(url, auth=session.signer, timeout=10)
        except Exception:
            pass

    @property
    def session_id(self):
        return self._session.session_id if self._session else None

    @property
    def cluster_id(self):
        return self._cluster_id


# Global singleton
cluster = ClusterSession()
