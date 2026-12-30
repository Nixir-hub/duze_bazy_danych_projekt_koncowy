# Analiza wieloletnich danych jakości powietrza GIOŚ

Projekt porównuje zadania analityczne Q1–Q4 wykonane w PostgreSQL oraz Apache Spark na danych GIOŚ z lat 2015–2024. Oba warianty korzystają z tego samego kanonicznego zbioru danych; wariant Spark przetwarza partycje Parquet.

## Zawartość projektu

- `data/raw/gios/` — pobrane archiwa ZIP, metadane i manifest źródeł
- `data/extracted/` — rozpakowane pliki źródłowe
- `data/processed/` — kanoniczne dane i pliki stagingowe
- `data/parquet/` — dane Parquet
- `notebooks/` — notatniki od inwentaryzacji danych po analizę wyników
- `src/` — wspólne funkcje i skrypty Python
- `sql/` — schemat, indeksy i zapytania Q1–Q4
- `results/` — pomiary, tabele i wykresy
- `config/` — ścieżki, progi jakości i konfiguracja benchmarku
- `docs/` — dokumentacja projektu

## Stan projektu

- [x] Pobrano archiwa i metadane GIOŚ, przygotowano manifest oraz sumy SHA-256.
- [x] Zbudowano kanoniczny model pomiarów i wykonano kontrolę jakości.
- [x] Zaimplementowano warianty PostgreSQL oraz Spark/Parquet.
- [x] Sprawdzono zgodność wyników Q1–Q4 obu wariantów.
- [x] Wykonano jedną rozgrzewkę i pięć mierzonych powtórzeń każdego z pięciu zadań na każdy wariant.
- [x] Przygotowano analizę szeregów czasowych, tabele i wykresy.
- [x] Przygotowano raport w DOCX.
- [ ] Wyeksportować raport do PDF przed oddaniem projektu.

## Dane i benchmark

Archiwa GIOŚ oraz plik metadanych nie są śledzone przez Git. Umieść je w `data/raw/gios/`; notebooki `00` i `01` sprawdzają manifest, rozmiary oraz sumy SHA-256. Średnia dobowa jest liczona, gdy dostępnych jest co najmniej 18 z 24 pomiarów godzinowych (75% doby).

Benchmark obejmuje pięć zadań: `q1_daily`, `q1_monthly`, `q2_annual`, `q3_seasonal` i `q4_moving_30d`. Dla każdego zadania skrypt wykonuje jedną rozgrzewkę i pięć mierzonych powtórzeń. Pomiar obejmuje odczyt gotowych danych, obliczenia oraz zapis wyniku CSV. Nie obejmuje ETL, importu danych do PostgreSQL, budowy partycji Parquet ani uruchomienia usług i sesji Spark.

## Uruchomienie

W PowerShell, w katalogu projektu:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
jupyter lab
```

Uruchom PostgreSQL i usługi klastra Spark:

```powershell
docker compose up -d postgres spark-master spark-worker-1 spark-worker-2 jupyter
```

Obraz Spark zawiera Spark/PySpark 4.2.0 oraz JDK. Analizę Spark uruchom przez notebook `04_spark_parquet.ipynb` albo poleceniem:

```powershell
docker exec -w /workspace gios-jupyter /opt/spark/bin/spark-submit src/run_spark_analysis.py
```

Przy odtwarzaniu kontenera doinstaluj PyYAML do usługi Jupyter, jeśli nie ma go już w obrazie:

```powershell
docker exec gios-jupyter python3 -m pip install "PyYAML>=6,<7"
```

## Powtarzany benchmark

Liczbę powtórzeń i rozgrzewek ustawia `config/project.yaml`. Uruchom oba warianty:

```powershell
python -m src.run_benchmark
docker exec -w /workspace gios-jupyter /opt/spark/bin/spark-submit --master spark://gios-spark-master:7077 src/run_spark_benchmark.py
```

Surowe czasy i podsumowania są zapisywane w `results/tables/`, a materializowane wyniki w `results/benchmark_materialized/`. Notebook `05_benchmark.ipynb` sprawdza liczbę powtórzeń i prezentuje mediany oraz zakresy.

## Kolejność notatników

1. `00_inwentaryzacja_danych.ipynb`
2. `01_pobieranie_i_rozpakowanie.ipynb`
3. `02_czyszczenie_i_model.ipynb`
4. `03_postgresql.ipynb`
5. `04_spark_parquet.ipynb`
6. `05_benchmark.ipynb`
7. `06_analiza_szeregow_czasowych.ipynb`

Skrypty i notatniki korzystają z `config/project.yaml` oraz konfiguracji środowiska zamiast z lokalnych, twardo wpisanych ścieżek.

## Źródła, licencje i użycie AI

Dane pochodzą z Banku Danych Pomiarowych GIOŚ. Przy ponownym wykorzystywaniu należy wskazać źródło: „Źródło danych: Główny Inspektorat Ochrony Środowiska” lub „Źródło danych: GIOŚ”. Archiwom nie przypisano konkretnej licencji Creative Commons, ponieważ nie została ona wskazana w sprawdzonych warunkach GIOŚ. Szczegóły znajdują się na stronie [GIOŚ – ponowne wykorzystywanie](https://www.gov.pl/web/gios/ponowne-wykorzystywanie-danych).

Główne komponenty zewnętrzne mają własne licencje: PostgreSQL — PostgreSQL License; Apache Spark/PySpark i Apache Arrow/PyArrow — Apache License 2.0; Python — PSF License Version 2; pandas — BSD 3-Clause. Projekt nie deklaruje odrębnej licencji dla własnego kodu.

W projekcie wykorzystano ChatGPT do przygotowania planu, Copilot Fusion jako wsparcie przy tworzeniu projektu oraz OpenAI Codex do redakcji i uzupełnienia sprawozdania. Autor odpowiada za weryfikację końcowej treści, kodu i wyników.
