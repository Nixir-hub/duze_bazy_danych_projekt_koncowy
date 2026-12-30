# Analiza wieloletnich danych jakości powietrza GIOŚ

Projekt porównuje implementacje zadań analitycznych Q1-Q4 w PostgreSQL oraz Apache Spark/Parquet dla danych GIOŚ z lat 2015-2024.

## Struktura projektu

- `data/raw/gios/` - niezmienione archiwa ZIP i metadane pobrane z GIOŚ
- `data/extracted/` - rozpakowane kopie źródeł
- `data/processed/` - dane kanoniczne i staging
- `data/parquet/` - dane w formacie Parquet
- `notebooks/` - inwentaryzacja, walidacja danych, ETL, analizy i prezentacja wyników
- `src/` - wspólne funkcje Python
- `sql/` - schemat, indeksy i zapytania Q1-Q4
- `results/` - pomiary, tabele i wykresy
- `config/` - parametry ścieżek, progi i konfiguracja benchmarku
- `docs/` - materiały i końcowy raport PDF

## Status prac

- [x] Pobranie archiwów i metadanych GIOŚ
- [x] Wypełnienie manifestu i obliczenie SHA-256
- [x] Rozpakowanie i inwentaryzacja
- [x] Budowa modelu kanonicznych pomiarów
- [x] Kontrola jakości i raport kompletności
- [x] Implementacja PostgreSQL
- [x] Implementacja Spark/Parquet
- [x] Weryfikacja liczby rekordów obu wariantów
- [x] Weryfikacja identycznych wyników Q1-Q4
- [x] Pojedyncze pomiary Q1-Q4; pięć powtórzeń nie jest wymagane
- [x] Analiza szeregów i wykresy
- [x] Końcowy dokument PDF i demonstracja

## Dane i zakres benchmarku

Archiwa ZIP GIOŚ oraz plik metadanych nie są śledzone przez Git. Przed odtwarzaniem ETL umieść je w `data/raw/gios/`; notebook 00/01 sprawdzi manifest, rozmiary i SHA-256. Dla średniej dobowej przyjęto co najmniej 18 z 24 godzinnych obserwacji (75% doby). Benchmark wykonuje jedną rozgrzewkę i pięć mierzonych powtórzeń każdego z pięciu zadań. Pomiar obejmuje pobranie/przetworzenie danych i zapis wyniku CSV; ETL, import do PostgreSQL i start klastra pozostają poza timerem.

## Uruchomienie

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
jupyter notebook
```

Uruchom PostgreSQL i usługi klastra Spark:

```powershell
docker compose up -d postgres spark-master spark-worker-1 spark-worker-2 jupyter
```

Obraz Spark zawiera zgodne środowisko Spark/PySpark 4.2.0 oraz JDK. Analizę Spark uruchamiaj przez notebook 04 (w kontenerze) albo poleceniem:

```powershell
docker exec -w /workspace gios-jupyter /opt/spark/bin/spark-submit src/run_spark_analysis.py
```

W razie zmiany ustawień usług wykonaj ponownie `docker compose up -d ...`; notebook PostgreSQL używa `localhost` przy uruchomieniu lokalnym, a wewnątrz kontenera nazwy usługi `postgres`.

## Powtarzany benchmark

Konfigurację pięciu pomiarów i jednej rozgrzewki ustawia `config/project.yaml`. Przed pierwszym uruchomieniem Spark po odtworzeniu kontenera doinstaluj zadeklarowany PyYAML do kontenera Jupyter:

```powershell
docker exec gios-jupyter python3 -m pip install "PyYAML>=6,<7"
```

Uruchom pomiary obu wariantów:

```powershell
python -m src.run_benchmark
docker exec -w /workspace gios-jupyter /opt/spark/bin/spark-submit --master spark://gios-spark-master:7077 src/run_spark_benchmark.py
```

Surowe pomiary i podsumowania trafiają do `results/tables/`; ostatnie materializowane wyniki do `results/benchmark_materialized/`. Notebook `05_benchmark.ipynb` weryfikuje liczbę powtórzeń i prezentuje mediany oraz zakresy.

## Powtarzany benchmark

Konfigurację pięciu pomiarów i jednej rozgrzewki ustawia `config/project.yaml`. Przed pierwszym uruchomieniem Spark po odtworzeniu kontenera doinstaluj zadeklarowany PyYAML do kontenera Jupyter:

```powershell
docker exec gios-jupyter python3 -m pip install "PyYAML>=6,<7"
```

Uruchom pomiary obu wariantów:

```powershell
python -m src.run_benchmark
docker exec -w /workspace gios-jupyter /opt/spark/bin/spark-submit --master spark://gios-spark-master:7077 src/run_spark_benchmark.py
```

Surowe pomiary i podsumowania trafiają do `results/tables/`; ostatnie materializowane wyniki do `results/benchmark_materialized/`. Notebook `05_benchmark.ipynb` weryfikuje liczbę powtórzeń i prezentuje mediany oraz zakresy.

## Kolejność notatników

1. `00_inwentaryzacja_danych.ipynb`
2. `01_pobieranie_i_rozpakowanie.ipynb`
3. `02_czyszczenie_i_model.ipynb`
4. `03_postgresql.ipynb`
5. `04_spark_parquet.ipynb`
6. `05_benchmark.ipynb`
7. `06_analiza_szeregow_czasowych.ipynb`

Wszystkie skrypty i notebooki powinny pobierać parametry ze zmiennych środowiskowych i `config/project.yaml`, a nie z twardych ścieżek lokalnych.
