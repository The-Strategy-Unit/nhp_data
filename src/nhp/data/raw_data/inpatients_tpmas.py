"""Generate inpatient TPMAs"""

import importlib
import os
import pkgutil

from nhp.data.raw_data import tpmas


def generate_inpatients_tpmas() -> None:
    """Generate Inpatients TPMAs"""
    import_errors = False

    for i in ["activity_avoidance", "efficiency"]:
        path = os.path.join(tpmas.__path__[0], "ip", i)
        for _, name, _ in pkgutil.walk_packages([path]):
            try:
                m = f"{tpmas.__name__}.ip.{i}.{name}"
                importlib.import_module(m)
                print(f"Imported: {m}")
            except ImportError:
                import_errors = True
                print(f"Error: {m}")

    if import_errors:
        raise ImportError("Error importing modules")

    all_tpmas = [
        v2
        for v1 in tpmas.__registered_TPMAs.values()  # pylint: disable=protected-access
        for v2 in v1.values()
    ]

    for tpma in all_tpmas:
        tpma.save()


def main():
    generate_inpatients_tpmas()
