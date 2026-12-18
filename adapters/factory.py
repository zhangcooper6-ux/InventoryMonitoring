from typing import Dict, Type
from adapters.base_adapter import BaseWarehouseAdapter
from adapters.mabang_adapter import MabangAdapter
from adapters.yuancang_adapter import YuancangAdapter
from adapters.zto_adapter import ZtoApAdapter
from adapters.locad_adapter import LocadAdapter

class AdapterFactory:
    """仓储与ERP适配器工厂"""
    _registry: Dict[str, Type[BaseWarehouseAdapter]] = {
        "MABANG": MabangAdapter,
        "YUANCANG": YuancangAdapter,
        "ZTO_AP": ZtoApAdapter,
        "LOCAD": LocadAdapter,
    }

    @classmethod
    def register(cls, system_name: str, adapter_cls: Type[BaseWarehouseAdapter]):
        cls._registry[system_name.upper()] = adapter_cls

    @classmethod
    def get_adapter(cls, system_name: str, **kwargs) -> BaseWarehouseAdapter:
        adapter_cls = cls._registry.get(system_name.upper())
        if not adapter_cls:
            raise ValueError(f"No adapter registered for system '{system_name}'")
        return adapter_cls(**kwargs)
