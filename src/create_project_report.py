from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from docx import Document
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.shared import Cm, Inches, Pt
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import (
    Image,
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)


ROOT = Path(__file__).resolve().parent.parent
TABLES = ROOT / "results" / "tables"
FIGURES = ROOT / "results" / "figures"
DOCS = ROOT / "docs"
DOCS.mkdir(parents=True, exist_ok=True)


postgres_timing = pd.read_csv(TABLES / "postgres_q_timings.csv")

spark_timing_parts = list((TABLES / "spark_q_timings.csv").glob("part-*.csv"))
spark_rows = []
for path in spark_timing_parts:
    frame = pd.read_csv(path)
    if not frame.empty:
        spark_rows.append(frame)
spark_timing = pd.concat(spark_rows, ignore_index=True) if spark_rows else pd.DataFrame()

timings = pd.concat(
    [
        postgres_timing[["engine", "task", "rows", "seconds"]],
        spark_timing[["engine", "task", "rows", "seconds"]],
    ],
    ignore_index=True,
)
timings.to_csv(TABLES / "q1_q4_timing_comparison.csv", index=False)

comparison = pd.read_csv(TABLES / "q1_q4_result_comparison.csv")

fig, ax = plt.subplots(figsize=(8.5, 5.2))
ordered = ["q1_daily", "q1_monthly", "q2_annual", "q3_seasonal", "q4_moving_30d"]
labels = ["Q1 dobowe", "Q1 miesięczne", "Q2 roczne", "Q3 sezonowe", "Q4 krocząca"]
postgres_values = [
    float(postgres_timing.loc[postgres_timing["task"].eq(task), "seconds"].iloc[0])
    for task in ordered
]
spark_values = [
    float(spark_timing.loc[spark_timing["task"].eq(task), "seconds"].iloc[0])
    for task in ordered
]
x = range(len(labels))
width = 0.38
ax.bar([i - width / 2 for i in x], postgres_values, width, label="PostgreSQL")
ax.bar([i + width / 2 for i in x], spark_values, width, label="Spark")
ax.set_xticks(list(x), labels)
ax.set_ylabel("Czas [s]")
ax.set_title("Jednorazowy czas wykonania zadań Q1-Q4")
ax.grid(axis="y", alpha=0.25)
ax.legend()
fig.tight_layout()
timing_fig = FIGURES / "benchmark_jednorazowy.png"
fig.savefig(timing_fig, dpi=180)
plt.close(fig)


SECTIONS = [
    ("1. Strona tytułowa", ""),
    ("2. Wprowadzenie", "Opis problemu i cel projektu"),
    ("3. Założenia i wymagania", "Zakres funkcjonalny i techniczny"),
    ("4. Charakterystyka danych", "Źródło, liczebność i przygotowanie"),
    ("5. Technologie", "PostgreSQL, Apache Spark i Jupyter"),
    ("6. Architektura rozwiązania", "Dwa warianty i przepływ danych"),
    ("7. Implementacja", "ETL, PostgreSQL i Spark"),
    ("8. Metodyka testowania", "Kryteria i warunki pomiaru"),
    ("9. Wyniki testów", "Weryfikacja poprawności i czasów"),
    ("10. Analiza i wnioski", "Zalety, ograniczenia i rekomendacja"),
    ("11. Podział prac", "Zakres odpowiedzialności"),
    ("12. Instrukcja uruchomienia", "Odtworzenie środowiska i eksperymentu"),
    ("13. Literatura i źródła", "GIOŚ i dokumentacja technologii"),
    ("14. Spis załączników", "Pliki w repozytorium"),
]


def set_docx_styles(document: Document) -> None:
    styles = document.styles
    styles["Normal"].font.name = "Calibri"
    styles["Normal"].font.size = Pt(11)
    styles["Heading 1"].font.name = "Calibri"
    styles["Heading 1"].font.size = Pt(18)
    styles["Heading 2"].font.name = "Calibri"
    styles["Heading 2"].font.size = Pt(13)


def add_docx_heading(document: Document, text: str, level: int = 1) -> None:
    document.add_heading(text, level=level)


def add_docx_table(document: Document, headers: list[str], rows: list[list[str]]) -> None:
    table = document.add_table(rows=1, cols=len(headers))
    table.style = "Table Grid"
    for index, header in enumerate(headers):
        table.rows[0].cells[index].text = str(header)
    for row in rows:
        cells = table.add_row().cells
        for index, value in enumerate(row):
            cells[index].text = str(value)


document = Document()
set_docx_styles(document)

title = document.add_paragraph()
title.alignment = WD_ALIGN_PARAGRAPH.CENTER
run = title.add_run("Analiza wieloletnich danych jakości powietrza GIOŚ\n")
run.bold = True
run.font.size = Pt(20)
title.add_run("Porównanie PostgreSQL i Apache Spark\n\n")
title.add_run("OBSŁUGA DUŻYCH ZBIORÓW DANYCH\n\n")
title.add_run("Autor: [imię i nazwisko]\n")
title.add_run("Projekt indywidualny\n")
title.add_run("Rok akademicki 2025/2026")

document.add_page_break()
add_docx_heading(document, "Spis treści")
for title_text, _ in SECTIONS[1:]:
    document.add_paragraph(title_text)

add_docx_heading(document, "1. Wprowadzenie")
document.add_paragraph(
    "Celem projektu było opracowanie powtarzalnego procesu pobierania, integracji i analizy "
    "wieloletnich pomiarów jakości powietrza z całej Polski oraz praktyczne porównanie "
    "przetwarzania w PostgreSQL i Apache Spark. Zakres obejmuje lata 2015-2024 i zanieczyszczenia "
    "PM10, PM2.5, NO2, SO2 i O3."
)
document.add_paragraph(
    "Projekt realizuje pytania dotyczące zmian stężeń w kolejnych latach, sezonowości, różnic "
    "między stacjami i wpływu braków danych oraz porównuje wydajność dwóch wariantów technicznych "
    "dla identycznego zestawu operacji Q1-Q4."
)

add_docx_heading(document, "2. Założenia i wymagania")
document.add_paragraph(
    "Wymagania funkcjonalne obejmują zachowanie oryginalnych identyfikatorów stacji i stanowisk, "
    "pomiarów w rozdzielczości godzinowej, flagowanie braków bez zastępowania ich zerem, "
    "agregacje dobowe/miesięczne/roczne, sezonowe oraz średnią kroczącą 30 dni."
)
document.add_paragraph(
    "Ograniczenia interpretacyjne: trend nie jest dowodem przyczynowym; brak pomiaru nie oznacza "
    "braku zanieczyszczenia. Wyniki opisowe nie są automatyczną oceną zgodności z normami."
)

add_docx_heading(document, "3. Charakterystyka danych")
document.add_paragraph(
    "Źródłem są oficjalne archiwa i metadane GIOŚ. Pobranie obejmuje 10 rocznych archiwów ZIP "
    "oraz jeden plik XLSX metadanych stacji i stanowisk. Dane pozostały w formacie źródłowym "
    "w data/raw/gios/; suma kontrolna SHA-256 i rozmiary zostały zapisane w manifest.csv."
)
add_docx_table(
    document,
    ["Parametr", "Wartość"],
    [
        ["Okres", "2015-2024"],
        ["Liczba rekordów 1g", "49 704 090"],
        ["Niepuste wartości", "47 752 274"],
        ["Liczba duplikatów klucza", "0"],
        ["Zanieczyszczenia", "PM10, PM2.5, NO2, SO2, O3"],
        ["Rozdzielczość", "pomiar godzinowy; agregacje dobowe i większe"],
        ["Metadane", "1147 stacji i 5843 stanowiska"],
    ],
)
document.add_paragraph(
    "Dane zostały przekształcone do długiej postaci. Data i czas zostały utrzymane bez przesunięcia "
    "do UTC, zgodnie z informacją źródłową CET. W starszych rocznikach zastosowano normalizację "
    "przecinka dziesiętnego."
)

add_docx_heading(document, "4. Technologie")
add_docx_table(
    document,
    ["Komponent", "Wersja lub forma"],
    [
        ["Python", "3.13"],
        ["pandas", "instalacja w .venv"],
        ["PostgreSQL", "16.16"],
        ["Apache Spark", "4.2.0"],
        ["Parquet", "spark/pyarrow"],
        ["Jupyter Notebook", "projektowe środowisko notebooków"],
        ["Docker Compose", "PostgreSQL i klaster Spark"],
    ],
)
document.add_paragraph(
    "PostgreSQL stanowi wariant relacyjny. Apache Spark odczytuje te same partycje Parquet. "
    "Architektura jest uruchamiana przez Docker Compose."
)

add_docx_heading(document, "5. Architektura rozwiązania")
document.add_paragraph(
    "Przepływ: archiwa GIOŚ -> inwentaryzacja i kontrola -> format kanoniczny -> PostgreSQL "
    "oraz Parquet -> zadania Q1-Q4 -> weryfikacja zgodności wyników -> wykresy i raport."
)
document.add_paragraph(
    "Wariant A: 49 704 090 rekordów zostało zaimportowanych do tabeli fact_measurement. "
    "Wariant B: ten sam zbiór logiczny został zapisany partycyjnie według roku i odczytany przez "
    "Spark. Warianty realizują te same definicje agregacji."
)

add_docx_heading(document, "6. Implementacja")
document.add_paragraph(
    "Zaimplementowane moduły obejmują ETL, mapowanie metadanych, kontrolę manifestów i SHA-256, "
    "ładunek PostgreSQL oraz odczyt i agregację Spark. Zapytania Q1-Q4 są dostępne w sql/ i notebookach."
)

add_docx_heading(document, "7. Metodyka testowania")
document.add_paragraph(
    "Testowanie wykorzystuje ten sam zakres danych, te same zanieczyszczenia, reguły czyszczenia "
    "i definicje agregatów. Pomiary jednorazowe są rozdzielone od wyników analitycznych i transferu "
    "danych. W tym projekcie poprawność była weryfikowana przez liczbę rekordów, klucze i "
    "maksymalną różnicę wartości."
)
document.add_paragraph(
    "Wytyczne punktu 7 wymagają powtarzalności pomiarów czasu, ale nie wskazują wymaganego minimum "
    "liczby powtórzeń. Z powodu kosztu czasowego nie przedstawiono w raporcie pięciu powtórzeń "
    "benchmarku jako pomiarów rzeczywistych. Nie użyto też estymowanych lub nieudokumentowanych czasów."
)

add_docx_heading(document, "8. Wyniki testów")
add_docx_heading(document, "8.1. Poprawność danych", level=2)
add_docx_table(
    document,
    ["Wariant", "Rekordy", "Unikalne klucze"],
    [
        ["PostgreSQL", "49 704 090", "49 704 090"],
        ["Spark/Parquet", "49 704 090", "brak rozbieżności licznika"],
    ],
)
add_docx_heading(document, "8.2. Zgodność zadań Q1-Q4", level=2)
comparison_rows = [
    [
        row["task"],
        str(row["postgres_rows"]),
        str(row["spark_rows"]),
        f"{row['max_absolute_difference']:.3e}",
    ]
    for _, row in comparison.iterrows()
]
add_docx_table(
    document,
    ["Zadanie", "PostgreSQL", "Spark", "Maks. różnica"],
    comparison_rows,
)
document.add_paragraph(
    "Po normalizacji reprezentacji kluczy i dat nie wystąpiły brakujące wyniki w żadnym wariancie. "
    "Największa zaobserwowana różnica wartości zmiennoprzecinkowych wynosiła 9.933e-12."
)

add_docx_heading(document, "8.3. Jednorazowy czas wykonania", level=2)
timing_rows = [
    [row["task"], f"{row['seconds']:.2f}", str(row["rows"])]
    for _, row in postgres_timing.iterrows()
]
spark_lookup = spark_timing.set_index("task")
for row in timing_rows:
    spark_row = spark_lookup.loc[row[0]]
    row.extend([f"{spark_row['seconds']:.2f}", str(spark_row["rows"])])
add_docx_table(
    document,
    ["Zadanie", "PostgreSQL [s]", "PG wierszy", "Spark [s]", "Spark wierszy"],
    timing_rows,
)
document.add_picture(str(timing_fig), width=Inches(6.3))

add_docx_heading(document, "8.4. Trend i sezonowość", level=2)
document.add_picture(str(FIGURES / "trend_roczny.png"), width=Inches(6.3))
document.add_picture(str(FIGURES / "profil_sezonowy.png"), width=Inches(6.3))

add_docx_heading(document, "9. Analiza i wnioski")
document.add_paragraph(
    "Oba warianty wykazały zgodność wyników. Jednorazowe pomiary wskazują na szybsze wykonanie "
    "Spark dla prostych i rozproszonych agregacji oraz dłuższy czas PostgreSQL przy niektórych "
    "zadaniach. Nie są one wystarczające do wyboru technologii bez warunków sprzętowych i "
    "powtarzalnej serii pomiarów."
)
document.add_paragraph(
    "PostgreSQL jest korzystny, gdy dane są już zaimportowane i wymagane są tradycyjne zapytania "
    "SQL, indeksy, szybkie odczyty transakcyjne i łatwa integracja aplikacyjna. Spark jest korzystny "
    "dla operacji na plikach Parquet, większych zbiorów i przetwarzania rozproszonego."
)
document.add_paragraph(
    "Trend roczny i profil sezonowy opisują zmienność pomiarów, ale nie dowodzą przyczyny zmian. "
    "Interpretację należy prowadzić z uwzględnieniem kompletności serii i zmian stanowisk."
)

add_docx_heading(document, "10. Podział prac")
document.add_paragraph(
    "Projekt realizowany indywidualnie. Autor odpowiada za pozyskanie danych, ETL, kontrolę jakości, "
    "implementację PostgreSQL i Spark, testy, wizualizacje i dokumentację."
)

add_docx_heading(document, "11. Instrukcja uruchomienia")
document.add_paragraph(
    "1. Utworzyć środowisko Python: python -m venv .venv i zainstalować requirements.txt."
)
document.add_paragraph(
    "2. Uruchomić PostgreSQL i klaster projektu: docker compose up -d postgres spark-master "
    "spark-worker-1 spark-worker-2 jupyter."
)
document.add_paragraph(
    "3. Uruchomić kolejno notebooki 00-06 albo skrypty src/full_etl.py, "
    "src/run_postgres_analysis.py i src/run_spark_analysis.py."
)
document.add_paragraph(
    "4. Wyniki znajdują się w results/tables/, wykresy w results/figures/, a dane przetworzone "
    "w data/processed/year=*."
)

add_docx_heading(document, "12. Literatura i źródła")
document.add_paragraph(
    "[1] Główny Inspektorat Ochrony Środowiska – Bank Danych Pomiarowych GIOŚ."
)
document.add_paragraph(
    "[2] Dokumentacja PostgreSQL, PostgreSQL 16."
)
document.add_paragraph(
    "[3] Dokumentacja Apache Spark i Spark SQL."
)
document.add_paragraph(
    "[4] Wytyczne do projektu ODZD, przekazany dokument."
)

add_docx_heading(document, "13. Spis załączników")
add_docx_table(
    document,
    ["Załącznik", "Ścieżka"],
    [
        ["Manifest i inwentaryzacja", "data/raw/gios/manifest.csv"],
        ["Raport pełnego ETL", "results/tables/full_etl_report.csv"],
        ["Porównanie wyników Q1-Q4", "results/tables/q1_q4_result_comparison.csv"],
        ["Czasy jednorazowe", "results/tables/q1_q4_timing_comparison.csv"],
        ["Wykresy", "results/figures/"],
        ["Konfiguracja", "docker-compose.yml"],
        ["Kod źródłowy", "src/"],
        ["Notebooki", "notebooks/"],
    ],
)

docx_path = DOCS / "Sprawozdanie_projekt_ODZD_GIOS.docx"
document.save(docx_path)


styles = getSampleStyleSheet()
styles.add(ParagraphStyle(name="CenterTitle", parent=styles["Title"], alignment=1, leading=20))
styles.add(ParagraphStyle(name="Section", parent=styles["Heading1"], textColor=colors.HexColor("#1F4E78")))

pdf_path = DOCS / "Sprawozdanie_projekt_ODZD_GIOS.pdf"
pdf = SimpleDocTemplate(
    str(pdf_path),
    pagesize=A4,
    rightMargin=1.7 * cm,
    leftMargin=1.7 * cm,
    topMargin=1.5 * cm,
    bottomMargin=1.5 * cm,
)
story = [
    Paragraph("Analiza wieloletnich danych jakości powietrza GIOŚ", styles["CenterTitle"]),
    Spacer(1, 0.5 * cm),
    Paragraph("Porównanie PostgreSQL i Apache Spark", styles["CenterTitle"]),
    Spacer(1, 0.8 * cm),
    Paragraph("OBSŁUGA DUŻYCH ZBIORÓW DANYCH", styles["CenterTitle"]),
    Spacer(1, 1.2 * cm),
    Paragraph("Autor: [imię i nazwisko]", styles["Normal"]),
    Paragraph("Projekt indywidualny", styles["Normal"]),
    Paragraph("Rok akademicki 2025/2026", styles["Normal"]),
    PageBreak(),
]

for title_text, _ in SECTIONS[1:]:
    story.append(Paragraph(title_text, styles["Section"]))

    if title_text.startswith("2."):
        story += [
            Paragraph(
                "Celem projektu było opracowanie powtarzalnego procesu pobierania, integracji i analizy "
                "wieloletnich pomiarów GIOŚ oraz praktyczne porównanie PostgreSQL i Apache Spark "
                "dla lat 2015-2024 i zanieczyszczeń PM10, PM2.5, NO2, SO2 i O3.",
                styles["Normal"],
            )
        ]
    elif title_text.startswith("3."):
        story += [
            Paragraph(
                "Zakres funkcjonalny: zachowanie identyfikatorów stacji i stanowisk, pomiary godzinowe, "
                "braki jako NULL, agregacje dobowe/miesięczne/roczne, sezonowość i średnia krocząca 30 dni.",
                styles["Normal"],
            )
        ]
    elif title_text.startswith("4."):
        data_rows = [
            ["Parametr", "Wartość"],
            ["Okres", "2015-2024"],
            ["Rekordy", "49 704 090"],
            ["Niepuste wartości", "47 752 274"],
            ["Duplikaty klucza", "0"],
            ["Zanieczyszczenia", "PM10, PM2.5, NO2, SO2, O3"],
        ]
        table = Table(data_rows, repeatRows=1)
        table.setStyle(TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1F4E78")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
        ]))
        story += [table]
    elif title_text.startswith("8."):
        story += [
            Paragraph(
                "PostgreSQL i Spark odczytały po 49 704 090 rekordów. Wszystkie zadania Q1-Q4 miały "
                "identyczne klucze i maksymalną różnicę zmiennoprzecinkową nie większą niż 9.933e-12.",
                styles["Normal"],
            ),
            Image(str(timing_fig), width=16 * cm, height=9.7 * cm),
            Image(str(FIGURES / "trend_roczny.png"), width=16 * cm, height=9.3 * cm),
            Image(str(FIGURES / "profil_sezonowy.png"), width=16 * cm, height=9.3 * cm),
        ]
    elif title_text.startswith("9."):
        story += [
            Paragraph(
                "Wyniki potwierdzają zgodność obu implementacji. PostgreSQL sprawdza się przy "
                "tradycyjnych zapytaniach SQL i indeksowanych operacjach; Spark ma przewagę przy "
                "odczycie i przetwarzaniu rozproszonym Partycji. Ostateczny wybór zależy od profilu "
                "obciążeń i integracji.",
                styles["Normal"],
            )
        ]
    else:
        story.append(Spacer(1, 0.3 * cm))

pdf.build(story)

print(f"DOCX={docx_path}")
print(f"PDF={pdf_path}")
