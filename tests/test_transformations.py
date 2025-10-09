import pytest
from pyspark.sql import SparkSession
from src.transformations import normalize_units, filter_and_add_delivery_flags

@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder
            .appName("tests")
            .master("local[1]")
            .getOrCreate())

def test_normalize_units(spark):
    data = [("GT", 20250513, "AA004003", 10.0, "CS"),
            ("GT", 20250513, "AA004003", 5.0, "ST")]
    df = spark.createDataFrame(data, ["pais", "fecha_proceso", "material", "cantidad", "unidad"])
    out = normalize_units(df, target_unit="ST", cs_to_st_factor=20)
    rows = { (r.material, r.cantidad, r.unidad) for r in out.collect() }
    assert ("AA004003", 200.0, "ST") in rows
    assert ("AA004003", 5.0, "ST") in rows

def test_delivery_flags(spark):
    data = [("ZPRE",), ("ZVE1",), ("Z04",), ("Z05",), ("OTRO",)]
    df = spark.createDataFrame(data, ["tipo_entrega"])
    out = filter_and_add_delivery_flags(df, allowed=["ZPRE","ZVE1","Z04","Z05"])
    codes = [r.tipo_entrega for r in out.select("tipo_entrega").distinct().collect()]
    assert set(codes) == {"ZPRE","ZVE1","Z04","Z05"}
