import argparse
import csv
import os
import re
import unicodedata

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, regexp_replace, trim, when


def _normalize_col(name: str) -> str:
    name = (
        unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode("ascii")
    )
    name = name.strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name or "col"


def _normalize_columns(df):
    for old in df.columns:
        df = df.withColumnRenamed(old, _normalize_col(old))
    return df


def _trim_and_nullify_strings(df):
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            c = field.name
            df = df.withColumn(c, trim(col(c)))
            df = df.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
    return df


def _nullify_common_tokens(df):
    tokens = ["nd/ne", "sin informacion", "no aplica"]
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            c = field.name
            lowered = trim(col(c))
            lowered = regexp_replace(lowered, r"\s+", " ")
            df = df.withColumn(
                c,
                when(
                    lowered.isNull()
                    | (lowered == "")
                    | (lowered.isin(tokens))
                    | (lowered.isin([t.title() for t in tokens])),
                    None,
                ).otherwise(col(c)),
            )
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
    df = df.withColumn(column_name, regexp_replace(col(column_name).cast("string"), ",", "."))
    cleaned = regexp_replace(col(column_name).cast("string"), r"[^0-9\.\-]", "")
    return df.withColumn(
        column_name, when(cleaned == "", None).otherwise(cleaned.cast("double"))
    )


def _clean_univalle_graduados(df):
    df = _cast_int(df, "ano")
    df = _cast_int(df, "total")
    df = _cast_int_to(df, "semestre", "semestre_num")
    return df


def _clean_univalle_matriculados(df):
    df = _cast_int(df, "ano")
    df = _cast_int(df, "total_estudiantes")
    df = _cast_int_to(df, "semestre", "semestre_num")
    return df


def _clean_unal_matriculados(df):
    df = _cast_int(df, "year")
    df = _cast_int(df, "semestre")
    df = _cast_int(df, "edad")
    df = _cast_int(df, "cod_dep_nac")
    df = _cast_int(df, "cod_ciu_nac")
    df = _cast_double(df, "lon_ciu_nac")
    df = _cast_double(df, "lat_ciu_nac")
    df = _cast_int(df, "cod_dep_proc")
    df = _cast_int(df, "cod_ciu_proc")
    df = _cast_double(df, "lon_ciu_proc")
    df = _cast_double(df, "lat_ciu_proc")
    df = _cast_int(df, "codn_nac")
    df = _cast_int(df, "pbm")
    return df


def _clean_unal_graduados(df):
    df = _cast_int(df, "year")
    df = _cast_int(df, "semestre")
    df = _cast_int(df, "edad")
    df = _cast_int(df, "cod_dep_nac")
    df = _cast_int(df, "cod_ciu_nac")
    df = _cast_double(df, "lon_ciu_nac")
    df = _cast_double(df, "lat_ciu_nac")
    df = _cast_int(df, "codn_nac")
    return df


def _read_csv(spark, input_path):
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .csv(input_path)
    )


def _write_csv(df, out_csv):
    os.makedirs(os.path.dirname(out_csv), exist_ok=True)
    fieldnames = list(df.columns)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in df.toLocalIterator():
            writer.writerow(row.asDict(recursive=True))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input_dir",
        required=False,
        default=os.path.join("extraccion", "data", "raw"),
        help="Carpeta con CSVs descargados por los spiders.",
    )
    parser.add_argument(
        "--output",
        required=False,
        default=os.path.join("output", "clean"),
        help="Carpeta de salida para datos limpios.",
    )
    args = parser.parse_args()

    os.environ.pop("SPARK_HOME", None)
    os.environ.pop("PYSPARK_SUBMIT_ARGS", None)

    spark = (
        SparkSession.builder.appName("clean_raw_etl")
        .master("local[*]")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    input_paths = []
    if os.path.isdir(args.input_dir):
        for name in os.listdir(args.input_dir):
            if name.lower().endswith(".csv"):
                input_paths.append(os.path.join(args.input_dir, name))
    else:
        input_paths = [args.input_dir]

    os.makedirs(args.output, exist_ok=True)
    output_dir = os.path.abspath(args.output)

    for input_path in sorted(input_paths):
        df = _read_csv(spark, input_path)
        df = _normalize_columns(df)
        df = _trim_and_nullify_strings(df)
        df = _nullify_common_tokens(df)
        df = df.dropDuplicates()

        base = os.path.basename(input_path)
        resource_id = os.path.splitext(base)[0].lower()
        df = df.withColumn("resource_id", lit(resource_id))

        if resource_id == "96ss-2484":
            df_clean = _clean_univalle_graduados(df)
        elif resource_id == "5f3a-r7ic":
            df_clean = _clean_univalle_matriculados(df)
        elif resource_id == "5pqr-ifsd":
            df_clean = _clean_unal_matriculados(df)
        elif resource_id == "3j5e-x7c4":
            df_clean = _clean_unal_graduados(df)
        else:
            df_clean = df

        out_csv = os.path.join(output_dir, f"{resource_id}_clean.csv")
        _write_csv(df_clean, out_csv)

    print(output_dir)
    spark.stop()


if __name__ == "__main__":
    main()

