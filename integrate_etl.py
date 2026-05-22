import argparse
import csv
import os


def _list_clean_csvs(clean_dir):
    paths = []
    for name in os.listdir(clean_dir):
        if name.lower().endswith("_clean.csv"):
            paths.append(os.path.join(clean_dir, name))
    return sorted(paths)


def integrate(clean_dir, integrated_output_csv, mode="all"):
    mode = (mode or "all").lower().strip()
    clean_dir = os.path.abspath(clean_dir)
    input_paths = _list_clean_csvs(clean_dir)
    if not input_paths:
        raise FileNotFoundError(f"No se encontraron *_clean.csv en: {clean_dir}")

    readers = []
    cols_sets = []
    for path in input_paths:
        f = open(path, "r", encoding="utf-8", newline="")
        reader = csv.DictReader(f)
        readers.append((f, path, reader))
        cols_sets.append(set(reader.fieldnames or []))

    if mode == "common":
        cols = sorted(set.intersection(*cols_sets))
    else:
        cols = sorted(set.union(*cols_sets))

    if "resource_id" not in cols:
        cols = ["resource_id"] + cols
    cols = ["resource_id"] + [c for c in cols if c != "resource_id"]

    os.makedirs(os.path.dirname(os.path.abspath(integrated_output_csv)), exist_ok=True)

    total_written = 0
    with open(integrated_output_csv, "w", encoding="utf-8", newline="") as out_f:
        writer = csv.DictWriter(out_f, fieldnames=cols, extrasaction="ignore")
        writer.writeheader()
        for f, path, reader in readers:
            resource_id = os.path.splitext(os.path.basename(path))[0].replace("_clean", "").lower()
            for row in reader:
                row["resource_id"] = row.get("resource_id") or resource_id
                out_row = {c: row.get(c) for c in cols}
                writer.writerow(out_row)
                total_written += 1
            f.close()

    print(total_written)
    print(os.path.abspath(integrated_output_csv))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--clean_dir",
        required=False,
        default=os.path.join("output", "clean_from_raw"),
        help="Carpeta donde están los *_clean.csv.",
    )
    parser.add_argument(
        "--output",
        required=False,
        default=os.path.join("output", "integrated", "dataset_integrado.csv"),
        help="Ruta del CSV integrado.",
    )
    parser.add_argument(
        "--mode",
        required=False,
        default="all",
        help="all | common",
    )
    args = parser.parse_args()

    integrate(args.clean_dir, args.output, mode=args.mode)


if __name__ == "__main__":
    main()

