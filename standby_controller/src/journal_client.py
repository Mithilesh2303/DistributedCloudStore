import asyncio
import logging
import time
from typing import Any, Callable, Dict, List, Optional
import httpx

logger = logging.getLogger("standby.journal_client")


class JournalClient:
    """
    Client for logging metadata mutations to distributed Journal Nodes (Quorum Journaling)
    when the Standby Controller is promoted to ACTIVE.
    """

    def __init__(
        self,
        journal_node_urls: List[str],
        on_commit: Optional[Callable[[int], None]] = None,
    ):
        self.journal_nodes = [u.rstrip("/") for u in journal_node_urls]
        self.client = httpx.AsyncClient(timeout=4.0)
        self._current_txid = 0
        self._lock = asyncio.Lock()
        self._on_commit = on_commit

    @property
    def current_txid(self) -> int:
        return self._current_txid

    async def initialize(self, min_txid: int = 0):
        """Contact JournalNodes to synchronize starting txid."""
        highest_txid = min_txid
        for node in self.journal_nodes:
            try:
                resp = await self.client.get(f"{node}/v1/journal/latest_txid")
                if resp.status_code == 200:
                    highest_txid = max(highest_txid, resp.json().get("latest_txid", 0))
            except Exception as e:
                logger.warning("Could not reach journal node %s during init: %s", node, e)
        self._current_txid = highest_txid
        logger.info("Standby JournalClient initialized at txid %d", self._current_txid)

    async def close(self):
        await self.client.aclose()

    async def log_edit(self, op: str, data: Dict[str, Any]) -> int:
        async with self._lock:
            self._current_txid += 1
            txid = self._current_txid

        entry = {
            "txid": txid,
            "op": op,
            "timestamp": time.time(),
            "data": data,
        }
        if not self.journal_nodes:
            if self._on_commit:
                self._on_commit(txid)
            return txid

        payload = {"edits": [entry]}
        quorum_needed = (len(self.journal_nodes) // 2) + 1

        async def send_to_node(node_url: str) -> bool:
            try:
                resp = await self.client.post(f"{node_url}/v1/journal/edits", json=payload)
                return resp.status_code == 200
            except Exception as err:
                logger.warning("Failed to write edit txid=%d to %s: %s", txid, node_url, err)
                return False

        results = await asyncio.gather(*(send_to_node(node) for node in self.journal_nodes))
        success_count = sum(1 for r in results if r)
        if success_count < quorum_needed:
            raise RuntimeError(
                f"Journal quorum write failure: received {success_count}/{quorum_needed} ACKs for txid {txid}"
            )

        if self._on_commit:
            self._on_commit(txid)
        return txid

