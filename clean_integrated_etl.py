import argparse
import csv
import os


def _is_empty_value(value):
    if value is None:
        return True
    s = str(value).strip()
    if s == "":
        return True
    return s.lower() in {"null", "none", "nan"}


def clean_integrated(in_csv, out_csv, required_cols, min_col_fill=0.0, strict=False):
    required_cols = list(required_cols or [])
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
    print(len(fieldnames), len(kept_cols), len(removed_cols), rows_in, rows_out)
    print(out_csv)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado.csv"),
        help="CSV integrado de entrada.",
    )
    parser.add_argument(
        "--output",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado_no_null.csv"),
        help="CSV integrado limpio de salida.",
    )
    parser.add_argument(
        "--required",
        required=False,
        default="resource_id,semestre,facultad",
        help="Columnas obligatorias separadas por coma.",
    )
    parser.add_argument(
        "--min_col_fill",
        required=False,
        default="0",
        help="Porcentaje mínimo (0-1) para conservar columna.",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Elimina filas con cualquier null/vacio en columnas conservadas.",
    )
    args = parser.parse_args()

    required_cols = [c.strip() for c in args.required.split(",") if c.strip()]
    clean_integrated(
        in_csv=args.input,
        out_csv=args.output,
        required_cols=required_cols,
        min_col_fill=float(args.min_col_fill),
        strict=args.strict,
    )


if __name__ == "__main__":
    main()

