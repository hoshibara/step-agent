"""MemoryStore 契约测试（任务 5.2；REQ-PST-001/007 协议行为）。"""

from __future__ import annotations

import pytest
from store_contract import StoreContractTests

from stepagent.persistence.memory import MemoryStore


class TestMemoryStore(StoreContractTests):
    @pytest.fixture
    def store(self) -> MemoryStore:
        return MemoryStore()
