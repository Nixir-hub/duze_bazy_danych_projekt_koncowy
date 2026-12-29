# Analiza wieloletnich danych jakości powietrza GIOŚ

Projekt zawiera ETL oraz implementacje zadań Q1-Q4 w PostgreSQL i Apache Spark/Parquet dla pomiarów GIOŚ z lat 2015-2024.

## Zawartość repozytorium

- `src/` - ETL, walidacja i analizy
- `sql/` - schemat PostgreSQL i zapytania Q1-Q4
- `notebooks/` - notatniki do inwentaryzacji, ETL, analizy i demonstracji
- `config/` - parametry projektu
- `docker-compose.yml` - usługi PostgreSQL i Spark
- `requirements.txt` - zależności Pythona

Repozytorium celowo nie zawiera danych, wyników, wykresów ani raportów. Katalogi `data/`, `results/` i `docs/` są lokalne i pomijane przez Git. Pobierz dane GIOŚ samodzielnie przed uruchomieniem ETL.

## Wymagania

- Python 3.13
- Docker Desktop z Docker Compose
- Obraz laboratorium ODZD `bd-lab-spark-mongo:4.2.0` dostępny lokalnie
- Wolne miejsce na pobrane dane i wygenerowane wyniki

## Uruchomienie na Windows

### 1. Przygotuj środowisko Python

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 2. Pobierz dane GIOŚ

Z Banku Danych Pomiarowych GIOŚ pobierz metadane stacji/stanowisk oraz roczne archiwa ZIP za lata 2015-2024. Zachowaj oryginalne pliki w:

```text
data/raw/gios/
```

ETL oczekuje pliku `Metadane oraz kody stacji i stanowisk pomiarowych.xlsx` oraz jednego archiwum ZIP dla każdego roku. Dane wejściowe nie są częścią repozytorium.

### 3. Uruchom PostgreSQL i klaster Spark

```powershell
docker compose up -d postgres spark-master spark-worker-1 spark-worker-2 jupyter
docker compose ps
```

PostgreSQL działa lokalnie na porcie `5432`; interfejs Spark Master jest dostępny pod `http://localhost:8080`. Compose używa danych logowania przeznaczonych wyłącznie do lokalnego środowiska deweloperskiego. Nie wystawiaj ich do niezaufanej sieci.

### 4. Przygotuj dane kanoniczne i uruchom analizy

```powershell
python -m src.full_etl
```

Następnie uruchom `notebooks/03_postgresql.ipynb`, aby utworzyć schemat i załadować dane do PostgreSQL. Analizy PostgreSQL można też wykonać poleceniem:

```powershell
python -m src.run_postgres_analysis
```

Spark uruchamiaj wewnątrz kontenera, aby użyć wersji zgodnej z klastrem:

```powershell
docker exec gios-jupyter bash -lc "cd /workspace && /opt/spark/bin/spark-submit --master spark://gios-spark-master:7077 src/run_spark_analysis.py"
```

Wyniki są zapisywane lokalnie w `results/`, a dane pośrednie w `data/processed/`. Uruchom `src/finalize_analysis.py`, aby porównać wyniki obu silników i utworzyć wykresy.

## Notatniki

Uruchom Jupyter lokalnie poleceniem `jupyter lab`, a następnie otwieraj notatniki w kolejności:

1. `00_inwentaryzacja_danych.ipynb`
2. `01_pobieranie_i_rozpakowanie.ipynb`
3. `02_czyszczenie_i_model.ipynb`
4. `03_postgresql.ipynb`
5. `04_spark_parquet.ipynb`
6. `05_benchmark.ipynb`
7. `06_analiza_szeregow_czasowych.ipynb`
