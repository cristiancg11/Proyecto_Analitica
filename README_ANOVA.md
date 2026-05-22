# Guía: ANOVA y Post-test (Tukey) en este proyecto

Este documento explica paso a paso cómo ejecutar y entender:

- ANOVA para comparar UNAL vs UNIVALLE (matriculados y graduados)
- Post-test (Tukey HSD) para comparar grupos después del ANOVA

Los scripts de análisis están en:

- `anova_unal_univalle.py` (ANOVA + Tukey para UNAL vs UNIVALLE)
- Los resultados se guardan en `output/anova/`

## 1) Requisitos

Este proyecto usa:

- Python (tu venv `venv311`)
- `pandas`
- `scipy` (para `stats.f_oneway`)
- `statsmodels` (para `pairwise_tukeyhsd`)

Verifica que estás usando el python del venv:

```powershell
.\venv311\Scripts\python.exe --version
```

## 2) ¿Qué datos se usan para el ANOVA?

Para poder comparar UNAL vs UNIVALLE de forma correcta, primero se convierten ambos datasets a una misma forma:

- Se trabaja con una serie por periodo (semestre/año).
- Luego se comparan las medias entre instituciones usando ANOVA.

### 2.1 Matriculados (UNAL vs UNIVALLE)

Datasets:

- UNIVALLE matriculados: `5f3a-r7ic_clean.csv`
  - Trae la columna `total_estudiantes` (conteo agregado).
- UNAL matriculados: `5pqr-ifsd_clean.csv`
  - Trae registros individuales (un registro por estudiante matriculado).

Agregación para hacerlos comparables:

- UNIVALLE: `y = sum(total_estudiantes)` por `periodo`
- UNAL: `y = count(registros)` por `year-semestre` (se construye `periodo` como `YYYY-S`)

El ANOVA compara `y` entre `institucion ∈ {UNAL, UNIVALLE}`.

### 2.2 Graduados (UNAL vs UNIVALLE)

Datasets:

- UNIVALLE graduados: `96ss-2484_clean.csv`
  - Trae la columna `total` (conteo agregado).
- UNAL graduados: `3j5e-x7c4_clean.csv`
  - Trae registros individuales (un registro por graduado).

Agregación:

- UNIVALLE: `y = sum(total)` por `periodo`
- UNAL: `y = count(registros)` por `year-semestre`

## 3) Ejecutar el ANOVA

El script principal para estos 2 casos es:

- `anova_unal_univalle.py`

Desde la raíz del proyecto:

```powershell
.\venv311\Scripts\python.exe anova_unal_univalle.py --mode matriculados --clean_dir output\clean_from_raw
.\venv311\Scripts\python.exe anova_unal_univalle.py --mode graduados --clean_dir output\clean_from_raw
```

Esto genera:

- `output/anova/anova_matriculados_unal_vs_univalle.csv`
- `output/anova/anova_graduados_unal_vs_univalle.csv`

## 4) Interpretar el ANOVA (F y p-value)

El ANOVA produce dos valores principales:

- **Estadístico F (F-stat)**: mide cuánta variación hay entre grupos comparado con la variación dentro de los grupos.
  - Un F grande suele indicar que los grupos se diferencian bastante.
- **p-value**: probabilidad de observar un F así de extremo si no hubiese diferencia real entre las medias.

Regla de decisión (la más usada):

- Define un nivel de significancia `alpha` (típicamente `0.05`).
- Si `p-value < alpha` → se rechaza la hipótesis nula (H0) y se concluye que **hay diferencia significativa**.
- Si `p-value >= alpha` → no hay evidencia suficiente para decir que las medias difieren.

En este proyecto el script imprime:

- `Estadístico F: ...`
- `Valor p: ...`
- `Diferencia significativa (alpha=0.05): True/False`

Nota: cuando hay 2 grupos (UNAL vs UNIVALLE), este ANOVA es equivalente a comparar medias con un t-test (con varianzas iguales en el caso más clásico). ANOVA sigue siendo válido.

## 5) Post-test (Tukey HSD)

Después del ANOVA, el script hace un post-test tipo Tukey como en este ejemplo:

```python
from statsmodels.stats.multicomp import pairwise_tukeyhsd
```

En general, Tukey sirve para responder:

- “¿Entre qué grupos específicos hay diferencias?”

En este proyecto, como solo hay 2 grupos (UNAL y UNIVALLE), el post-test devuelve una sola comparación.

Archivos que se generan:

- `output/anova/tukey_matriculados_unal_vs_univalle.csv`
- `output/anova/tukey_graduados_unal_vs_univalle.csv`

## 6) Interpretar Tukey (meandiff, p-adj, reject)

En los resultados Tukey aparecen columnas como:

- `group1`, `group2`: grupos comparados (UNAL vs UNIVALLE)
- `meandiff`: diferencia de medias (`mean(group2) - mean(group1)` en la tabla)
  - Si es negativa, indica que la media de `group2` es menor que la de `group1` (según el orden mostrado).
- `p-adj`: p-value ajustado por comparaciones múltiples (Tukey controla el error familiar FWER).
- `lower`, `upper`: intervalo de confianza para la diferencia de medias.
- `reject`:
  - `True` → diferencia significativa (con `alpha=0.05`)
  - `False` → no significativa

Regla rápida:

- Si `reject = True` → hay diferencia significativa entre los grupos.
- Si el intervalo `[lower, upper]` no incluye 0 → hay evidencia de diferencia (coherente con `reject=True`).

## 7) Ejemplo de lectura de resultados (lo que ya te salió)

### 7.1 Matriculados

Salida típica:

- `Valor p: 4.56973e-25`
- `Diferencia significativa: True`

Tukey:

- `p-adj = 0.0`, `reject = True` → diferencia significativa entre UNAL y UNIVALLE.

### 7.2 Graduados

Salida típica:

- `Valor p: 3.01636e-11`
- `Diferencia significativa: True`

Tukey:

- `p-adj = 0.0`, `reject = True` → diferencia significativa entre UNAL y UNIVALLE.

## 8) Recomendaciones (para el informe)

- Menciona explícitamente `alpha = 0.05`.
- Reporta: `F`, `p-value` y la conclusión (“hay/no hay diferencia significativa”).
- Explica la agregación por periodo (por qué UNAL se cuenta y UNIVALLE se suma).
- Si te piden “entre qué grupos”, usa la tabla de Tukey (en este caso solo UNAL vs UNIVALLE).

