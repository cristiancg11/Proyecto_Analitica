import os
import sys
import pandas as pd
from sqlalchemy import create_engine

# ==========================================
# CONFIGURACION DE LA BASE DE DATOS
# ==========================================
DB_USER = "postgres"           # Cambia esto por tu usuario de PostgreSQL
DB_PASSWORD = "1234"    # Cambia esto por tu contraseÃ±a
DB_HOST = "localhost"          # O la IP de tu servidor
DB_PORT = "5432"               # Puerto por defecto de PostgreSQL
DB_NAME = "postgres"      # Cambia esto por el nombre de tu base de datos
TABLE_NAME = "datos_educacion" # Nombre de la tabla donde se guardarÃ¡n los datos

def main():
    # 1. Ruta al archivo CSV limpio
    csv_path = os.path.join("output", "integrated", "dataset_integrado_clean.csv")
    
    if not os.path.exists(csv_path):
        print(f"Error: No se encontrÃ³ el archivo {csv_path}")
        sys.exit(1)

    print("=========================================")
    print("INICIANDO CARGA A POSTGRESQL")
    print("=========================================")
    print(f"Leyendo archivo: {csv_path}...")
    
    # 2. Leer el CSV con Pandas
    # Usamos low_memory=False porque el archivo tiene muchas columnas y puede haber tipos mixtos
    df = pd.read_csv(csv_path, low_memory=False)
    print(f"Archivo cargado en memoria. Filas: {len(df)}, Columnas: {len(df.columns)}")

    # 3. Crear el string de conexiÃ³n y el engine de SQLAlchemy
    # Formato: postgresql://usuario:password@host:puerto/nombre_bd
    connection_string = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    engine = create_engine(connection_string)

    # 4. Enviar los datos a PostgreSQL
    # if_exists='replace' borrarÃ¡ la tabla si ya existe y la volverÃ¡ a crear.
    # Usa 'append' si quieres agregar datos a una tabla existente.
    print(f"Conectando a PostgreSQL y guardando en la tabla '{TABLE_NAME}'...")
    print("Esto puede tardar un par de minutos, por favor espera...")
    
    # chunksize es importante para archivos grandes para no sobrecargar la memoria
    df.to_sql(name=TABLE_NAME, con=engine, if_exists='replace', index=False, chunksize=10000)
    
    print("=========================================")
    print("CARGA COMPLETADA EXITOSAMENTE")
    print("=========================================")

if __name__ == "__main__":
    main()
