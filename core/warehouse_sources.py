"""Supplier identities shared by sync endpoints, scheduled jobs and selectors."""
from config.settings import settings


def warehouse_sources():
    return [
        {"system_code": "YUANCANG", "system_name": "元仓", "supplier_code": "SUP_USMILE_01", "supplier_name": "元仓-Usmile", "enabled": settings.yuancang.enabled},
        {"system_code": "ZTO_AP", "system_name": "中通亚太", "supplier_code": settings.zto_ap.supplier_code, "supplier_name": "中通亚太-Usmile", "enabled": settings.zto_ap.enabled},
        {"system_code": "LOCAD", "system_name": "Locad", "supplier_code": settings.locad.supplier_code, "supplier_name": settings.locad.supplier_name, "enabled": settings.locad.enabled},
    ]


def resolve_target_supplier(system_code, supplier_code=None):
    system_code = system_code.strip().upper()
    sources = {s["system_code"]: s for s in warehouse_sources()}
    supplier = (supplier_code or "").strip()
    locad_supplier = sources["LOCAD"]["supplier_code"]
    if system_code == "LOCAD":
        if supplier and supplier != locad_supplier:
            raise ValueError(f"LOCAD 必须使用供应商 {locad_supplier}")
        return locad_supplier
    if supplier == locad_supplier:
        raise ValueError(f"供应商 {locad_supplier} 仅用于 LOCAD")
    if system_code not in sources:
        raise ValueError(f"不支持的海外仓系统: {system_code}")
    # Preserve the historical ZTO default-supplier correction.
    if not supplier or (system_code == "ZTO_AP" and supplier == "SUP_USMILE_01"):
        return sources[system_code]["supplier_code"]
    return supplier
