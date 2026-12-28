"""PySpark standardisation, validation and merge. Shared by the local run and the Glue job."""
import json
from pathlib import Path
from pyspark.sql import Window, functions as F

TS_FORMATS = ["yyyy-MM-dd'T'HH:mm:ssX", "yyyy-MM-dd'T'HH:mm:ssXXX", "dd/MM/yyyy HH:mm:ss"]

def load_contract(source, root=None):
    root = Path(root) if root else Path(__file__).resolve().parent.parent / "contracts"
    return json.loads((root / f"{source}.json").read_text())

def map_columns(columns, contract):
    """Return ({raw: canonical}, missing required fields)."""
    mapping = {}
    for c in columns:
        n = c.strip().lower().replace(" ", "_")
        n = contract["aliases"].get(n, n)
        if n in contract["fields"] and n not in mapping.values():
            mapping[c] = n
    return mapping, sorted(set(contract["fields"]) - set(mapping.values()))

def validate(df, contract):
    """Input: canonical string columns plus _file_id, _row. Output adds typed values and reject_reason."""
    reason = []
    for name, kind in contract["fields"].items():
        if kind == "sensitive":
            continue
        v = F.trim(F.col(name))
        reason.append(F.when(v.isNull() | (v == ""), F.lit(f"missing_{name}")))
        if name in contract["accepted"]:
            lookup = F.create_map(*[F.lit(x) for kv in contract["accepted"][name].items() for x in kv])
            typed = F.element_at(lookup, F.lower(v))
        elif kind == "timestamp":
            typed = F.coalesce(*[F.try_to_timestamp(v, F.lit(f)) for f in TS_FORMATS])
        elif kind in ("int", "signed_int"):
            typed = F.expr(f"try_cast(trim(`{name}`) as int)")
        elif kind == "money":
            typed = F.expr(f"try_cast(trim(`{name}`) as decimal(12,2))")
        else:
            typed = v
        df = df.withColumn(f"_t_{name}", typed)
        t = F.col(f"_t_{name}")
        reason.append(F.when(t.isNull(), F.lit(f"invalid_{name}")))
        if kind == "int":
            reason.append(F.when(t <= 0, F.lit(f"non_positive_{name}")))
        if kind == "money":
            reason.append(F.when(t < 0, F.lit(f"negative_{name}")))
    if contract["source"] == "orders":
        reason.append(F.when(F.col("_t_discount") > F.col("_t_quantity") * F.col("_t_unit_price"), F.lit("discount_exceeds_gross")))
    return df.withColumn("reject_reason", F.coalesce(*reason))

def shape(df, contract):
    """Keep typed, non-sensitive columns and derive amounts and partition."""
    cols = [F.col(f"_t_{n}").alias(n) for n, k in contract["fields"].items() if k != "sensitive"]
    out = df.select(*cols, "_file_id", "_row")
    if contract["source"] == "orders":
        out = out.withColumn("gross_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)")) \
                 .withColumn("net_amount", (F.col("gross_amount") - F.col("discount")).cast("decimal(14,2)"))
    if contract["partition_column"]:
        out = out.withColumn(contract["partition_column"], F.date_format(contract["time_column"], "yyyy-MM"))
    return out

def merge(df, contract):
    """One row per business key. Mutable records: latest arrival wins. Events: first arrival wins."""
    order = [F.col("_file_id"), F.col("_row")]
    if contract["mutable"]:
        order = [c.desc() for c in order]
    w = Window.partitionBy(contract["key"]).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
