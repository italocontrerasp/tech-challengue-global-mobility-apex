import os
from pyspark.sql import SparkSession


def create_spark_session():
    """
    Crea una SparkSession configurada para entornos Windows,
    evitando errores con Hadoop nativo (UnsatisfiedLinkError).
    """
    spark = (
        SparkSession.builder
        .appName("TechChallengeGlobalMobility")
        # Carpeta temporal local
        .config("spark.local.dir", "C:\\temp\\spark")
        # Evita cacheos conflictivos del FileSystem local
        .config("spark.hadoop.fs.file.impl.disable.cache", "true")
        # Desactiva commits nativos que fallan en Windows
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true")
        # Usa protocolo de escritura seguro compatible con Windows
        #.config("spark.sql.parquet.output.committer.class", "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
        # Reduce logs verbosos
        .config("spark.sql.debug.maxToStringFields", "200")
        .getOrCreate()
    )

    print("✅ SparkSession creada correctamente en entorno Windows")
    return spark


def read_csv(spark, path: str):
    """
    Lee un archivo CSV con encabezado y lo devuelve como DataFrame de Spark.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"❌ No se encontró el archivo de entrada en: {path}")

    print(f"📥 Leyendo datos desde: {path}")
    df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    return df


def write_parquet(df, out_path: str):
    """
    Escribe un DataFrame de Spark como archivos Parquet (sobrescribiendo si existe).
    Incluye configuraciones seguras para evitar errores de Hadoop en Windows.
    """
    try:
        os.makedirs(out_path, exist_ok=True)
        print(f"💾 Guardando salida en: {out_path}")

        (
            df.coalesce(1)  # opcional: genera un solo archivo parquet
            .write.mode("overwrite")
            .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
            .parquet(out_path)
        )

        print(f"✅ Datos escritos correctamente en formato Parquet -> {out_path}")

    except Exception as e:
        print(f"⚠️ Error al escribir los archivos: {e}")


def write_output(df, out_path: str):
    """
    Escribe el DataFrame final usando Pandas para evitar errores nativos de Hadoop en Windows.
    """
    try:
        import os
        import shutil

        os.makedirs(out_path, exist_ok=True)
        output_file = os.path.join(out_path, "output.csv")

        print(f"💾 Guardando salida (via pandas) en: {output_file}")

        # Convertir DataFrame Spark a Pandas
        pdf = df.toPandas()
        pdf.to_csv(output_file, index=False, encoding="utf-8")

        print(f"✅ Datos escritos correctamente en formato CSV (pandas) -> {output_file}")

    except Exception as e:
        print(f"⚠️ Error al escribir el archivo con pandas: {e}")


def stop_spark(spark):
    """
    Detiene la sesión Spark de forma segura.
    """
    try:
        spark.stop()
        print("✅ SparkSession detenida correctamente.")
    except Exception as e:
        print(f"⚠️ Error al detener Spark: {e}")
