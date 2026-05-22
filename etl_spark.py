import argparse
import csv
import os
import re
import unicodedata

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, regexp_replace, trim, when


def _normalize_col(name: str) -> str:
    name = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode("ascii")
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


def _read_raw(spark, input_path):
    lower = input_path.lower()
    if lower.endswith(".csv"):
        return (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("multiLine", True)
            .option("escape", '"')
            .option("encoding", "UTF-8")
            .csv(input_path)
        )
    return spark.read.option("multiLine", False).json(input_path)


def _write_csv(df, out_csv):
    os.makedirs(os.path.dirname(out_csv), exist_ok=True)
    fieldnames = list(df.columns)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in df.toLocalIterator():
            writer.writerow(row.asDict(recursive=True))


def _list_clean_csvs(clean_dir):
    paths = []
    for name in os.listdir(clean_dir):
        if name.lower().endswith("_clean.csv"):
            paths.append(os.path.join(clean_dir, name))
    return sorted(paths)


def _integrate_cleaned(clean_dir, integrated_output_csv):
    clean_dir = os.path.abspath(clean_dir)
    input_paths = _list_clean_csvs(clean_dir)
    if not input_paths:
        raise FileNotFoundError(f"No se encontraron *_clean.csv en: {clean_dir}")

    readers = []
    counts = []
    cols_sets = []
    for path in input_paths:
        f = open(path, "r", encoding="utf-8", newline="")
        reader = csv.DictReader(f)
        readers.append((f, path, reader))
        cols_sets.append(set(reader.fieldnames or []))

    common_cols = sorted(set.intersection(*cols_sets))
    all_cols = sorted(set.union(*cols_sets))
    if "resource_id" not in common_cols:
        common_cols = ["resource_id"] + common_cols
    if "resource_id" not in all_cols:
        all_cols = ["resource_id"] + all_cols
    common_cols = ["resource_id"] + [c for c in common_cols if c != "resource_id"]
    all_cols = ["resource_id"] + [c for c in all_cols if c != "resource_id"]

    print("=================================")
    print("INTEGRACION DATASETS LIMPIOS")
    print("=================================")
    print(f"Archivos: {len(input_paths)}")
    print(f"Columnas comunes ({len(common_cols)}): {common_cols}")
    print(f"Columnas totales ({len(all_cols)}): {all_cols}")

    os.makedirs(os.path.dirname(integrated_output_csv), exist_ok=True)
    total_written = 0
    with open(integrated_output_csv, "w", encoding="utf-8", newline="") as out_f:
        writer = csv.DictWriter(out_f, fieldnames=all_cols, extrasaction="ignore")
        writer.writeheader()
        for f, path, reader in readers:
            resource_id = os.path.splitext(os.path.basename(path))[0].replace("_clean", "").lower()
            row_count = 0
            for row in reader:
                row["resource_id"] = row.get("resource_id") or resource_id
                out_row = {c: row.get(c) for c in all_cols}
                writer.writerow(out_row)
                row_count += 1
            counts.append((resource_id, row_count))
            total_written += row_count
            f.close()

    print("Conteos por dataset:")
    for rid, c in counts:
        print(f"- {rid}: {c}")
    print(f"Total integrado: {total_written}")
    print(f"Dataset integrado guardado en: {os.path.abspath(integrated_output_csv)}")


def _is_empty_value(value):
    if value is None:
        return True
    s = str(value).strip()
    if s == "":
        return True
    return s.lower() in {"null", "none", "nan"}


def _clean_integrated_csv(in_csv, out_csv, required_cols=None, min_col_fill=0.0, strict=False):
    required_cols = required_cols or ["resource_id"]

    in_csv = os.path.abspath(in_csv)
    out_csv = os.path.abspath(out_csv)
    os.makedirs(os.path.dirname(out_csv), exist_ok=True)

    with open(in_csv, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames or []
        non_empty_counts = {c: 0 for c in fieldnames}
        rows_in = 0
        for row in reader:
            rows_in += 1
            for c in fieldnames:
                if not _is_empty_value(row.get(c)):
                    non_empty_counts[c] += 1

    kept_cols = []
    for c in fieldnames:
        if c in required_cols:
            kept_cols.append(c)
            continue
        fill = (non_empty_counts.get(c, 0) / rows_in) if rows_in else 0.0
        if fill >= float(min_col_fill) and non_empty_counts.get(c, 0) > 0:
            kept_cols.append(c)
    kept_cols = [c for c in kept_cols if c not in required_cols]
    kept_cols = list(required_cols) + kept_cols

    with open(in_csv, "r", encoding="utf-8", newline="") as in_f, open(
        out_csv, "w", encoding="utf-8", newline=""
    ) as out_f:
        reader = csv.DictReader(in_f)
        writer = csv.DictWriter(out_f, fieldnames=kept_cols, extrasaction="ignore")
        writer.writeheader()

        rows_out = 0
        for row in reader:
            if any(_is_empty_value(row.get(c)) for c in required_cols):
                continue

            cleaned = {c: ("" if _is_empty_value(row.get(c)) else row.get(c)) for c in kept_cols}
            if strict and any(_is_empty_value(cleaned.get(c)) for c in kept_cols):
                continue

            if all(_is_empty_value(cleaned.get(c)) for c in kept_cols if c not in required_cols):
                continue

            writer.writerow(cleaned)
            rows_out += 1

    removed_cols = [c for c in fieldnames if c not in kept_cols]
    print("=================================")
    print("LIMPIEZA DATASET INTEGRADO")
    print("=================================")
    print(f"Entrada: {in_csv}")
    print(f"Salida:  {out_csv}")
    print(f"Columnas entrada: {len(fieldnames)}")
    print(f"Columnas salida:  {len(kept_cols)}")
    print(f"Columnas eliminadas (vacias): {len(removed_cols)}")
    print(f"Filas entrada: {rows_in}")
    print(f"Filas salida:  {rows_out}")


def _first_existing_column(df, candidates):
    for c in candidates:
        if c in df.columns:
            return c
    return None


def _run_anova(input_csv, y_col, time_col=None, factor_col=None, interaction=False, out_csv=None):
    from statsmodels.formula.api import ols
    from statsmodels.stats.anova import anova_lm

    df = pd.read_csv(input_csv, encoding="utf-8", low_memory=False)
    df.columns = [_normalize_col(c) for c in df.columns]

    y = _normalize_col(y_col)
    if y not in df.columns:
        raise ValueError(f"No existe la columna Y: {y}")

    time_candidates = [_normalize_col(time_col)] if time_col else []
    time_candidates += ["periodo", "semestre_num", "semestre", "year", "ano"]
    time = _first_existing_column(df, time_candidates)
    if not time:
        raise ValueError("No se encontró una columna de tiempo (periodo/semestre/year/ano).")

    factor_candidates = [_normalize_col(factor_col)] if factor_col else []
    factor_candidates += ["nivelgral", "nivel", "facultad", "sede"]
    factor = _first_existing_column(df, factor_candidates)
    if not factor:
        raise ValueError("No se encontró una columna de factor (nivelgral/nivel/facultad/sede).")

    df[y] = pd.to_numeric(df[y], errors="coerce")
    df = df.dropna(subset=[y, time, factor])

    if df.empty:
        raise ValueError("No hay filas válidas después de filtrar nulls.")

    if df[time].nunique() < 2:
        raise ValueError(f"ANOVA requiere >=2 grupos en tiempo ({time}).")
    if df[factor].nunique() < 2:
        raise ValueError(f"ANOVA requiere >=2 grupos en factor ({factor}).")

    formula = f"{y} ~ C({time}) + C({factor})"
    if interaction:
        formula = f"{y} ~ C({time}) * C({factor})"

    model = ols(formula, data=df).fit()
    table = anova_lm(model, typ=2)
    table = table.reset_index().rename(columns={"index": "term"})

    print("=================================")
    print("ANOVA")
    print("=================================")
    print(f"Archivo: {os.path.abspath(input_csv)}")
    print(f"Modelo: {formula}")
    print(f"N filas: {len(df)}")
    print(table.to_string(index=False))

    if out_csv:
        os.makedirs(os.path.dirname(out_csv), exist_ok=True)
        table.to_csv(out_csv, index=False, encoding="utf-8")
        print(f"Resultados guardados en: {os.path.abspath(out_csv)}")


def _build_periodo_from_year_semestre(df, year_col="year", semestre_col="semestre"):
    year_col = _normalize_col(year_col)
    semestre_col = _normalize_col(semestre_col)
    if year_col in df.columns and semestre_col in df.columns:
        year = pd.to_numeric(df[year_col], errors="coerce").astype("Int64")
        sem = pd.to_numeric(df[semestre_col], errors="coerce").astype("Int64")
        return year.astype("string") + "-" + sem.astype("string")
    return None


def _anova_two_groups_from_series(df, y, group_col, out_csv=None, alpha=0.05):
    from statsmodels.formula.api import ols
    from statsmodels.stats.anova import anova_lm

    df = df[[y, group_col]].copy()
    df = df.dropna(subset=[y, group_col])
    df[y] = pd.to_numeric(df[y], errors="coerce")
    df = df.dropna(subset=[y])

    if df[group_col].nunique() != 2:
        raise ValueError(f"Se esperaban 2 grupos, pero hay: {df[group_col].nunique()}")

    model = ols(f"{y} ~ C({group_col})", data=df).fit()
    table = anova_lm(model, typ=2).reset_index().rename(columns={"index": "term"})

    p_value = float(table.loc[table["term"] == f"C({group_col})", "PR(>F)"].iloc[0])
    significativo = p_value < alpha

    print("=================================")
    print("ANOVA (2 grupos)")
    print("=================================")
    print(f"Modelo: {y} ~ C({group_col})")
    print(f"N filas: {len(df)}")
    print(f"p-value: {p_value}")
    print(f"¿Diferencia significativa (alpha={alpha})?: {significativo}")

    if out_csv:
        os.makedirs(os.path.dirname(out_csv), exist_ok=True)
        table.to_csv(out_csv, index=False, encoding="utf-8")
        print(f"Resultados guardados en: {os.path.abspath(out_csv)}")

    return p_value, significativo, table


def _anova_compare_instituciones(clean_dir, mode, out_csv=None, alpha=0.05):
    mode = mode.lower().strip()
    clean_dir = os.path.abspath(clean_dir)

    if mode == "matriculados":
        univalle_path = os.path.join(clean_dir, "5f3a-r7ic_clean.csv")
        unal_path = os.path.join(clean_dir, "5pqr-ifsd_clean.csv")
        univalle_value_col = "total_estudiantes"
        unal_is_individual = True
    elif mode == "graduados":
        univalle_path = os.path.join(clean_dir, "96ss-2484_clean.csv")
        unal_path = os.path.join(clean_dir, "3j5e-x7c4_clean.csv")
        univalle_value_col = "total"
        unal_is_individual = True
    else:
        raise ValueError("mode debe ser: matriculados | graduados")

    if not os.path.exists(univalle_path):
        raise FileNotFoundError(univalle_path)
    if not os.path.exists(unal_path):
        raise FileNotFoundError(unal_path)

    df_univalle = pd.read_csv(univalle_path, encoding="utf-8", low_memory=False)
    df_univalle.columns = [_normalize_col(c) for c in df_univalle.columns]

    if "periodo" not in df_univalle.columns:
        raise ValueError(f"{os.path.basename(univalle_path)} no tiene columna 'periodo'")
    if _normalize_col(univalle_value_col) not in df_univalle.columns:
        raise ValueError(f"{os.path.basename(univalle_path)} no tiene columna '{univalle_value_col}'")

    df_univalle[univalle_value_col] = pd.to_numeric(df_univalle[univalle_value_col], errors="coerce")
    df_univalle = df_univalle.dropna(subset=[univalle_value_col, "periodo"])
    uni_agg = df_univalle.groupby("periodo", as_index=False)[univalle_value_col].sum()
    uni_agg = uni_agg.rename(columns={univalle_value_col: "y"})
    uni_agg["institucion"] = "UNIVALLE"

    if unal_is_individual:
        chunks = []
        for chunk in pd.read_csv(unal_path, encoding="utf-8", low_memory=False, chunksize=200000):
            chunk.columns = [_normalize_col(c) for c in chunk.columns]
            periodo = None
            if "periodo" in chunk.columns:
                periodo = chunk["periodo"]
            else:
                periodo = _build_periodo_from_year_semestre(chunk, "year", "semestre")
            if periodo is None:
                raise ValueError(f"{os.path.basename(unal_path)} no tiene (periodo) ni (year+semestre)")
            tmp = pd.DataFrame({"periodo": periodo})
            tmp = tmp.dropna(subset=["periodo"])
            chunks.append(tmp.groupby("periodo", as_index=False).size().rename(columns={"size": "y"}))
        if not chunks:
            raise ValueError("No se pudieron leer datos UNAL.")
        unal_agg = pd.concat(chunks, ignore_index=True).groupby("periodo", as_index=False)["y"].sum()
    else:
        raise ValueError("Solo soportado UNAL individual por ahora.")

    unal_agg["institucion"] = "UNAL"

    df_cmp = pd.concat([uni_agg, unal_agg], ignore_index=True)

    print("=================================")
    print(f"ANOVA {mode.upper()} UNAL vs UNIVALLE")
    print("=================================")
    print(f"Univalle agregación: sum({univalle_value_col}) por periodo")
    print("UNAL agregación: conteo de registros por periodo")
    print(f"N periodos (UNIVALLE): {uni_agg['periodo'].nunique()}")
    print(f"N periodos (UNAL): {unal_agg['periodo'].nunique()}")

    return _anova_two_groups_from_series(df_cmp, y="y", group_col="institucion", out_csv=out_csv, alpha=alpha)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        required=False,
        help="Ruta al archivo raw exportado por Scrapy (CSV o JSONL).",
    )
    parser.add_argument(
        "--input_dir",
        required=False,
        default=os.path.join("extraccion", "data", "raw"),
        help="Carpeta con CSVs descargados por los spiders (por defecto: extraccion/data/raw).",
    )
    parser.add_argument(
        "--output",
        required=False,
        default=os.path.join("output", "clean"),
        help="Carpeta de salida para datos limpios.",
    )
    parser.add_argument(
        "--integrate",
        action="store_true",
        help="Si se activa, integra los *_clean.csv en un solo archivo.",
    )
    parser.add_argument(
        "--integrate_dir",
        required=False,
        default=None,
        help="Carpeta donde están los *_clean.csv a integrar (por defecto usa --output).",
    )
    parser.add_argument(
        "--integrated_output",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado.csv"),
        help="Ruta del CSV integrado.",
    )
    parser.add_argument(
        "--only_integrate",
        action="store_true",
        help="Si se activa, no recalcula limpieza y solo integra usando --integrate_dir.",
    )
    parser.add_argument(
        "--clean_integrated",
        action="store_true",
        help="Si se activa, limpia el CSV integrado (elimina columnas vacias y estandariza nulls).",
    )
    parser.add_argument(
        "--integrated_input",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado.csv"),
        help="Ruta del CSV integrado a limpiar.",
    )
    parser.add_argument(
        "--integrated_clean_output",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado_clean.csv"),
        help="Ruta del CSV integrado limpio.",
    )
    parser.add_argument(
        "--clean_strict",
        action="store_true",
        help="Elimina filas que tengan cualquier null/vacio en las columnas conservadas.",
    )
    parser.add_argument(
        "--clean_min_col_fill",
        required=False,
        default=None,
        help="Porcentaje mínimo (0-1) de valores no vacíos para conservar una columna al limpiar el integrado.",
    )
    parser.add_argument(
        "--anova",
        action="store_true",
        help="Ejecuta ANOVA usando statsmodels sobre un CSV.",
    )
    parser.add_argument(
        "--anova_input",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado_clean.csv"),
        help="Ruta del CSV para ANOVA.",
    )
    parser.add_argument(
        "--anova_y",
        required=False,
        default="total_estudiantes",
        help="Columna numérica (Y).",
    )
    parser.add_argument(
        "--anova_time",
        required=False,
        default="periodo",
        help="Columna de tiempo (X).",
    )
    parser.add_argument(
        "--anova_factor",
        required=False,
        default="nivelgral",
        help="Columna categórica (X).",
    )
    parser.add_argument(
        "--anova_interaction",
        action="store_true",
        help="Incluye interacción C(time)*C(factor).",
    )
    parser.add_argument(
        "--anova_output",
        required=False,
        default=os.path.join("output", "anova", "anova_results.csv"),
        help="Ruta para guardar la tabla ANOVA.",
    )
    parser.add_argument(
        "--anova_compare",
        required=False,
        default=None,
        help="Ejecuta ANOVA UNAL vs UNIVALLE con agregación por periodo. Valores: matriculados | graduados",
    )
    parser.add_argument(
        "--anova_compare_dir",
        required=False,
        default=os.path.join("output", "clean_from_raw"),
        help="Carpeta donde están los *_clean.csv (por defecto: output/clean_from_raw).",
    )
    args = parser.parse_args()

    if args.clean_integrated:
        min_fill = 0.0
        if args.clean_min_col_fill is not None:
            min_fill = float(args.clean_min_col_fill)
        elif args.clean_strict:
            min_fill = 0.9

        _clean_integrated_csv(
            in_csv=args.integrated_input,
            out_csv=args.integrated_clean_output,
            required_cols=["resource_id", "semestre", "facultad"],
            min_col_fill=min_fill,
            strict=args.clean_strict,
        )
        return

    if args.anova:
        _run_anova(
            input_csv=args.anova_input,
            y_col=args.anova_y,
            time_col=args.anova_time,
            factor_col=args.anova_factor,
            interaction=args.anova_interaction,
            out_csv=args.anova_output,
        )
        return

    if args.anova_compare:
        mode = args.anova_compare.lower().strip()
        out_csv = os.path.join("output", "anova", f"anova_{mode}_unal_vs_univalle.csv")
        _anova_compare_instituciones(
            clean_dir=args.anova_compare_dir,
            mode=mode,
            out_csv=out_csv,
            alpha=0.05,
        )
        return

    print("=================================")
    print("INICIANDO LIMPIEZA CON PYSPARK")

    os.environ.pop("SPARK_HOME", None)
    os.environ.pop("PYSPARK_SUBMIT_ARGS", None)

    spark = (
        SparkSession.builder.appName("ETL Datos.gov.co")
        .master("local[*]")
        .config("spark.hadoop.fs.permissions.enabled", "false")
        .config("spark.hadoop.io.native.lib.available", "false")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    os.makedirs(args.output, exist_ok=True)
    output_dir = os.path.abspath(args.output)

    if not args.only_integrate:
        input_paths = []
        if args.input:
            input_paths = [args.input]
        else:
            if os.path.isdir(args.input_dir):
                for name in os.listdir(args.input_dir):
                    if name.lower().endswith(".csv"):
                        input_paths.append(os.path.join(args.input_dir, name))
            else:
                input_paths = [args.input_dir]

        for input_path in input_paths:
            df = _read_raw(spark, input_path)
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

    if args.integrate:
        integrate_dir = args.integrate_dir or output_dir
        _integrate_cleaned(integrate_dir, args.integrated_output)

    print(f"Salida escrita en: {output_dir}")
    print("=================================")
    print("ETL FINALIZADO CORRECTAMENTE")
    print("=================================")

    spark.stop()


if __name__ == "__main__":
    import sys

    def _dispatch():
        if len(sys.argv) == 1:
            return main()
        if sys.argv[1].startswith("-"):
            return main()

        cmd = sys.argv[1].lower().strip()
        sys.argv = [sys.argv[0]] + sys.argv[2:]

        if cmd == "clean_raw":
            import clean_raw_etl

            return clean_raw_etl.main()
        if cmd == "integrate":
            import integrate_etl

            return integrate_etl.main()
        if cmd == "clean_integrated":
            import clean_integrated_etl

            return clean_integrated_etl.main()
        if cmd == "anova":
            import anova_general

            return anova_general.main()
        if cmd == "anova_compare":
            import anova_unal_univalle

            return anova_unal_univalle.main()

        raise SystemExit(
            "Comandos: clean_raw | integrate | clean_integrated | anova | anova_compare"
        )

    _dispatch()
