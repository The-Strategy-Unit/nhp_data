from nhp.data.table_names.table_names import TableNames
from nhp.data.table_names.udal import udal

environment = "udal"


_selected_table_names: TableNames
match environment:
    case "udal":
        _selected_table_names = udal
    case _:
        raise ValueError(f"Unknown environment: {environment}")

table_names = _selected_table_names
