from pyspark.sql.functions import col
from src.utils.io_utils import create_spark_session, read_csv, write_output, stop_spark

import argparse
from src.utils.config_loader import load_config


def process_data(spark, cfg):
    """Lee, filtra y valida los datos según la configuración YAML."""
    app_cfg = cfg["app"]
    input_path = app_cfg["input_path"]
    output_path = app_cfg["output_base_path"]

    print(f"📥 Leyendo datos desde: {input_path}")
    df = spark.read.option("header", True).csv(input_path)

    # Convertir fechas del YAML a enteros (YYYYMMDD)
    start_date = int(str(app_cfg["start_date"]).replace("-", ""))
    end_date = int(str(app_cfg["end_date"]).replace("-", ""))
    country = str(app_cfg["country"])

    print(f"🔎 Aplicando filtros -> país: {country}, rango: {start_date} - {end_date}")

    filtered_df = df.filter(
        (col("pais") == country)
        & (col("fecha_proceso").cast("int") >= start_date)
        & (col("fecha_proceso").cast("int") <= end_date)
    )

    total_rows = df.count()
    valid_rows = filtered_df.count()
    invalid_rows = total_rows - valid_rows

    print(f"TOTAL rows post-filtros: {total_rows}")
    print(f"VALID rows: {valid_rows}")
    print(f"INVALID rows: {invalid_rows}")

    if valid_rows > 0:
        #write_parquet(filtered_df, output_path)
        write_output(filtered_df, output_path)
    else:
        print("⚠️ No hay filas válidas para escribir.")


def main():
    parser = argparse.ArgumentParser(description="Tech Challenge - Global Mobility Data Pipeline")
    parser.add_argument("--config", required=True, help="Ruta al archivo YAML de configuración")
    args = parser.parse_args()

    cfg = load_config(args.config)
    spark = create_spark_session()

    try:
        process_data(spark, cfg)
    finally:
        spark.stop()
        print("✅ SparkSession detenida correctamente.")


if __name__ == "__main__":
    main()
