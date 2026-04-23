import argparse
import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, regexp_replace, trim, when


def _trim_and_nullify_strings(df):
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            c = field.name
            df = df.withColumn(c, trim(col(c)))
            df = df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
    return df


def _cast_int(df, column_name):
    if column_name not in df.columns:
        return df
    cleaned = regexp_replace(col(column_name).cast("string"), r"[^0-9\-]", "")
    return df.withColumn(column_name, when(cleaned == "", None).otherwise(cleaned.cast("int")))


def _cast_int_to(df, source_column, target_column):
    if source_column not in df.columns:
        return df
    cleaned = regexp_replace(col(source_column).cast("string"), r"[^0-9\-]", "")
    return df.withColumn(
        target_column, when(cleaned == "", None).otherwise(cleaned.cast("int"))
    )


def _cast_double(df, column_name):
    if column_name not in df.columns:
        return df
    cleaned = regexp_replace(col(column_name).cast("string"), r"[^0-9\.\-]", "")
    return df.withColumn(
        column_name, when(cleaned == "", None).otherwise(cleaned.cast("double"))
    )


def _clean_univalle(df):
    df = _cast_int(df, "a_o")
    df = _cast_int(df, "total")
    df = _cast_int(df, "total_estudiantes")
    return df


def _clean_unal(df):
    df = _cast_int(df, "year")
    df = _cast_int_to(df, "semestre", "semestre_num")
    df = _cast_int(df, "edad")
    df = _cast_int(df, "cod_dep_nac")
    df = _cast_int(df, "cod_ciu_nac")
    df = _cast_double(df, "lon_ciu_nac")
    df = _cast_double(df, "lat_ciu_nac")
    df = _cast_int(df, "cod_dep_proc")
    df = _cast_int(df, "cod_ciu_proc")
    df = _cast_double(df, "lon_ciu_proc")
    df = _cast_double(df, "lat_ciu_proc")
    return df


def _read_raw(spark, input_path):
    lower = input_path.lower()
    if lower.endswith(".csv"):
        return (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("encoding", "UTF-8")
            .csv(input_path)
        )
    return spark.read.option("multiLine", False).json(input_path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        required=True,
        help="Ruta al archivo raw exportado por Scrapy (CSV o JSONL).",
    )
    parser.add_argument(
        "--output",
        default=os.path.join("output", "clean"),
        help="Carpeta de salida para datos limpios (JSONL).",
    )
    args = parser.parse_args()

    print("=================================")
    print("INICIANDO LIMPIEZA CON PYSPARK")
    print("=================================")

    os.environ.pop("SPARK_HOME", None)
    os.environ.pop("PYSPARK_SUBMIT_ARGS", None)

    spark = (
        SparkSession.builder.appName("ETL Datos.gov.co")
        .master("local[*]")
        .config("spark.hadoop.fs.permissions.enabled", "false")
        .config("spark.hadoop.io.native.lib.available", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = _read_raw(spark, args.input)

    if "_dataset_id" not in df.columns:
        df = df.withColumn("_dataset_id", lit(None))
    if "_dataset_nombre" not in df.columns:
        df = df.withColumn("_dataset_nombre", lit(None))

    df = _trim_and_nullify_strings(df)

    df_univalle = df.filter(col("_dataset_id").isin(["96ss-2484", "5f3a-r7ic"]))
    df_unal = df.filter(col("_dataset_id").isin(["5pqr-ifsd", "3j5e-x7c4"]))

    cleaned = []
    if df_univalle.columns:
        cleaned.append(_clean_univalle(df_univalle))
    if df_unal.columns:
        cleaned.append(_clean_unal(df_unal))

    df_clean = cleaned[0] if len(cleaned) == 1 else cleaned[0].unionByName(cleaned[1], allowMissingColumns=True)

    if "_fetched_at" in df_clean.columns:
        dedup_cols = [c for c in df_clean.columns if c != "_fetched_at"]
        df_clean = df_clean.dropDuplicates(dedup_cols)
    else:
        df_clean = df_clean.dropDuplicates()

    os.makedirs(args.output, exist_ok=True)
    output_dir = os.path.abspath(args.output)

    dataset_ids = [r["_dataset_id"] for r in df_clean.select("_dataset_id").distinct().collect()]
    for dataset_id in dataset_ids:
        safe_id = str(dataset_id) if dataset_id is not None else "unknown"
        df_dataset = df_clean.filter(col("_dataset_id") == dataset_id)

        out_jsonl = os.path.join(output_dir, f"{safe_id}.jsonl")
        with open(out_jsonl, "w", encoding="utf-8") as f:
            for line in df_dataset.toJSON().toLocalIterator():
                f.write(line)
                f.write("\n")

        meta_cols = [c for c in ["_dataset_id", "_dataset_nombre", "_fetched_at"] if c in df_dataset.columns]
        other_cols = sorted([c for c in df_dataset.columns if c not in meta_cols])
        fieldnames = meta_cols + other_cols

        out_csv = os.path.join(output_dir, f"{safe_id}.csv")
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            for row in df_dataset.select(fieldnames).toLocalIterator():
                writer.writerow(row.asDict(recursive=True))

    print(f"Salida escrita en: {output_dir}")
    print("=================================")
    print("ETL FINALIZADO CORRECTAMENTE")
    print("=================================")

    spark.stop()


if __name__ == "__main__":
    main()
