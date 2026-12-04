# Projekt 2 — Apache Spark (Zestaw 15: `food-orders-restaurants`)

Implementacja dwuetapowego potoku przetwarzania danych Big Data w **Apache Spark (PySpark DataFrame API)** na klastrze **Hadoop YARN** z zapisem warstwy pośredniej w **JSON Lines (HDFS)** oraz warstwy docelowej w **Delta Lake (Hive Metastore)**.

---

## Spis treści
1. [Opis zadania i architektura potoku](#1-opis-zadania-i-architektura-potoku)
2. [Struktura repozytorium](#2-struktura-repozytorium)
3. [Uruchomienie na Google Cloud Platform (Managed Service for Apache Spark)](#3-uruchomienie-na-google-cloud-platform-managed-service-for-apache-spark)
4. [Uruchomienie lokalnie w Dockerze (`BigData25`)](#4-uruchomienie-lokalnie-w-dockerze-bigdata25)
5. [Szybki test na próbce danych (skrypt pomocniczy)](#5-szybki-test-na-próbce-danych-skrypt-pomocniczy)
6. [Weryfikacja wyników dla Zestawu 15](#6-weryfikacja-wyników-dla-zestawu-15)
7. [Checklista przed oddaniem projektu na ocenę](#7-checklista-przed-oddaniem-projektu-na-ocenę)
8. [Publikacja projektu na GitHubie](#8-publikacja-projektu-na-githubie)

---

## 1. Opis zadania i architektura potoku

Projekt przetwarza dwa powiązane zbiory danych w formacie CSV z nagłówkami:
* **`datasource1` (`orders_DF`)** — zamówienia: `order_id`, `restaurant_id`, `order_date` (`yyyy-MM-dd'T'HH:mm`), `items_count`, `total_price_usd`, `payment_type`, `status`.
* **`datasource4` (`restaurants_DF`)** — restauracje: `restaurant_id`, `name`, `city`, `country`, `cuisine`.

### Przepływ przetwarzania:
1. **Etap 1 — „MapReduce” (`mapreduce_DF` → HDFS `/tmp/output1`)**
   * Wyodrębnienie roku zamówienia (`order_year`) ze znacznika czasu `order_date`.
   * Grupowanie po `(restaurant_id, payment_type, order_year)` i wyznaczenie miar: `orders_count`, `avg_total_price`, `cancelled_count` (zamówienia o statusie `Cancelled`).
   * Idempotentny zapis wyniku do katalogu HDFS `/tmp/output1` w formacie **JSON Lines**.
2. **Etap 2 — „Hive” (`hive_DF` → tabela Delta Lake `default.output`)**
   * Ponowny odczyt danych z `/tmp/output1` oraz połączenie (`inner join`) ze zbiorem `restaurants_DF` po `restaurant_id` (bez sięgania do `datasource1`).
   * Agregacja na poziomie `(country, cuisine)`:
     * `total_orders` — łączna liczba zamówień,
     * `avg_total_price` — średnia wartość zamówienia ważona liczbą zamówień w grupach (`sum(avg_total_price * orders_count) / sum(orders_count)`),
     * `cancelled_ratio` — udział zamówień anulowanych (`sum(cancelled_count) / sum(orders_count)`).
   * Zastosowanie funkcji okna (`Window.partitionBy("country")`) — gwarantujących **jednokrotny odczyt źródeł w planie zapytania**:
     * `rank_in_country` — ranking malejący `rank()` według `total_orders` (z pomijaniem kolejnych pozycji przy remisach: `1, 2, 2, 4`),
     * `orders_deviation` — odchylenie `total_orders` danej kuchni od średniej liczby zamówień wszystkich kuchni w tym samym kraju.
   * Idempotentny zapis do zarządzanej tabeli **Delta Lake** `default.output` zarejestrowanej w Metastore.

---

## 2. Struktura repozytorium

```text
spark-projekt2-zestaw15/
├── ApacheSpark-projekt2.ipynb      # Główny notatnik projektowy (zgodny z szablonem)
├── scripts/
│   └── generate_sample_data.py     # Pomocniczy generator małej próbki danych do testów
├── .gitignore                      # Konfiguracja wykluczeń dla repozytorium Git
└── README.md                       # Dokumentacja i instrukcja uruchomienia
```

> **Uwaga:** Przy oddawaniu projektu na platformie kursowej przesyłasz wyłącznie wykonany plik `ApacheSpark-projekt2.ipynb`. Katalog `scripts/` oraz `README.md` służą do pracy z repozytorium GitHub i testowania na innych komputerach.

---

## 3. Uruchomienie na Google Cloud Platform (Managed Service for Apache Spark)

### Krok 1: Utworzenie klastra z komponentami `JUPYTER` i `DELTA`
Zaloguj się do konsoli [Google Cloud Platform](https://console.cloud.google.com), otwórz **Cloud Shell** i wykonaj:

```bash
export REGION=europe-central2
export CLUSTER_NAME=pbd-cluster
export PROJECT_ID=$(gcloud config get-value project)

gcloud dataproc clusters create ${CLUSTER_NAME} --enable-component-gateway \
--region ${REGION} --subnet default --public-ip-address \
--master-machine-type n2-standard-4 --master-boot-disk-size 50 \
--num-workers 2 --worker-machine-type n2-standard-2 --worker-boot-disk-size 50 \
--initialization-actions=gs://pbd-init/v1/fix-deprecated-props.sh \
--image-version 3.0-debian13 --optional-components JUPYTER,DELTA \
--project ${PROJECT_ID} --max-age=3h
```
*(Jeśli użyjesz innego regionu lub parametrów klastra, zaktualizuj polecenie w sekcji `## Klaster GCP` wewnątrz notatnika).*

### Krok 2: Przygotowanie danych źródłowych (poza notatnikiem!)
Notatnik projektowy **nie może** zawierać poleceń pobierających ani rozpakowujących dane. Przygotuj dane wcześniej w jeden z dwóch sposobów:

* **Opcja A — Zasobnik Google Cloud Storage (zalecana, trwała między klastrami):**
  Umieść katalogi `datasource1` i `datasource4` w swoim zasobniku GCS, np. `gs://twoj-bucket/zestaw15/datasource1` oraz `gs://twoj-bucket/zestaw15/datasource4`. Wówczas w notatniku ustawisz:
  ```python
  input_dir = "gs://twoj-bucket/zestaw15"
  ```
* **Opcja B — Katalog HDFS klastra:**
  Połącz się przez SSH z maszyną master klastra, wgraj tam pobrane z kursu dane i umieść je w HDFS:
  ```bash
  hadoop fs -mkdir -p /tmp/zestaw15
  hadoop fs -put datasource1 /tmp/zestaw15/
  hadoop fs -put datasource4 /tmp/zestaw15/
  ```
  Wówczas w notatniku ustawisz:
  ```python
  input_dir = "/tmp/zestaw15"
  ```

### Krok 3: Import i uruchomienie notatnika w JupyterLab
1. W konsoli GCP wejdź w szczegóły klastra → zakładka **Web Interfaces** → kliknij **JupyterLab**.
2. Zaimportuj plik `ApacheSpark-projekt2.ipynb` (ikona **Upload Files**).
3. Otwórz notatnik i upewnij się, że używasz kernela **Python 3** (standardowy lokalny kernel Pythona, nie PySpark kernel — notatnik sam tworzy obiekt `spark`).
4. Wpisz ścieżkę do swoich danych w komórce `input_dir = "..."`.
5. Uruchom całość z menu: **Kernel → Restart Kernel and Run All Cells...**.

### Krok 4: Usunięcie klastra po zakończeniu pracy
Po pobraniu gotowego notatnika z wynikami na dysk lokalny usuń klaster w Cloud Shell, aby nie naliczać kosztów:
```bash
gcloud dataproc clusters delete ${CLUSTER_NAME} --region ${REGION}
```

---

## 4. Uruchomienie lokalnie w Dockerze (`BigData25`)

Notatnik jest w pełni kompatybilny ze środowiskiem Dockerowym `BigData25`:
* Automatycznie wykrywa instalację Sparka w `/opt/spark` przez `findspark` (jeśli `pyspark` nie jest domyślnie na ścieżce Pythona).
* Automatycznie pobiera odpowiednią paczkę `io.delta:delta-spark` z repozytorium Maven, jeśli pliki JAR Delta Lake nie są preinstalowane na węzłach kontenera.

### Kroki uruchomienia:
1. Uruchom kontenery środowiska Docker `BigData25`.
2. Skopiuj katalogi `datasource1` i `datasource4` do systemu plików HDFS wewnątrz kontenera `master`:
   ```bash
   hdfs dfs -mkdir -p /tmp/zestaw15
   hdfs dfs -put datasource1 /tmp/zestaw15/
   hdfs dfs -put datasource4 /tmp/zestaw15/
   ```
3. **Ważne dla środowiska `BigData25`:** Zgodnie z instrukcją w szablonie, jeśli oddajesz projekt uruchomiony na `BigData25` (a nie na GCP), wyczyść zawartość bloku `bash` w sekcji `## Klaster GCP`, zostawiając puste znaczniki:
   ````markdown
   ```bash

   ```
   ````
4. Otwórz JupyterLab środowiska `BigData25`, prześlij `ApacheSpark-projekt2.ipynb`, ustaw `input_dir = "/tmp/zestaw15"` i uruchom wszystkie komórki (**Restart Kernel and Run All Cells**).

---

## 5. Szybki test na próbce danych (skrypt pomocniczy)

Jeśli chcesz przetestować kod na nowym komputerze przed pobraniem pełnego zbioru kursowego, możesz wygenerować syntetyczną próbkę danych zgodną ze schematem Zestawu 15:

```bash
python3 scripts/generate_sample_data.py --output-dir ./sample_data
```
Następnie skopiuj wygenerowane podkatalogi `./sample_data/datasource1` oraz `./sample_data/datasource4` do HDFS:
```bash
hdfs dfs -mkdir -p /tmp/sample_zestaw15
hdfs dfs -put ./sample_data/datasource1 /tmp/sample_zestaw15/
hdfs dfs -put ./sample_data/datasource4 /tmp/sample_zestaw15/
```
i przetestuj notatnik z `input_dir = "/tmp/sample_zestaw15"`. Pamiętaj, że ostateczne uruchomienie przed oddaniem musi odbyć się na **pełnym zbiorze kursowym**!

---

## 6. Weryfikacja wyników dla Zestawu 15

Po uruchomieniu notatnika na pełnym zbiorze kursowym sprawdź wyniki wygenerowane przez komórki weryfikacyjne:

1. **Etap 1 (`MapReduce`):**
   * `df_mr.count()` zwraca dokładnie **`1800`**.
   * Pierwszy wiersz `df_mr.show(10, False)` odpowiada wartościom kontrolnym:
     * `restaurant_id`: `003fcc9b-994d-4cef-a4b5-3ab2b3f07ce0`
     * `payment_type`: `Card`
     * `order_year`: `2024`
     * `orders_count`: `6`
     * `avg_total_price`: `101.1`
     * `cancelled_count`: `1`
     *(Czytnik `spark.read.json` układa kolumny alfabetycznie podczas wyświetlania — jest to domyślne zachowanie Sparka).*

2. **Plan zapytania (`hive_DF.explain()`):**
   * W planie fizycznym widoczny jest **dokładnie jeden** odczyt `FileScan json` (dla `/tmp/output1`) oraz **dokładnie jeden** odczyt `FileScan csv` (dla `datasource4`). Brak jakichkolwiek odwołań do `datasource1`.

3. **Etap 2 (`Hive` / `Delta Lake`):**
   * `result_DF.count()` zwraca dokładnie **`189`**.
   * Pierwszy wiersz `result_DF.show(10, False)` odpowiada wartościom kontrolnym:
     * `country`: `Afghanistan`
     * `cuisine`: `Indian`
     * `total_orders`: `245`
     * `avg_total_price`: `~80.4138`
     * `cancelled_ratio`: `~0.322449`
     * `rank_in_country`: `2`
     * `orders_deviation`: `-10.0`

---

## 7. Checklista przed oddaniem projektu na ocenę

- [ ] Uruchomiono cały notatnik co najmniej **dwukrotnie** pod rząd na pełnym zbiorze danych (**Restart Kernel and Run All Cells**), potwierdzając pełną powtarzalność i brak błędów nadpisywania `/tmp/output1` oraz tabeli `default.output`.
- [ ] Wszystkie wyniki wykonania komórek (`show`, `count`, `explain`) z ostatniego przebiegu są widoczne w notatniku.
- [ ] Po ostatnim uruchomieniu zmieniono z powrotem komórkę parametru na pusty ciąg znaków:
      ```python
      input_dir = ""
      ```
      i zapisano notatnik (`Ctrl+S`) **bez ponownego uruchamiania komórek** (tak aby wygenerowane wyniki pozostały w pliku).
- [ ] Żadna komórka oznaczona `> Instrukcja wykonania projektu` ani `# Kod weryfikacji projektu` nie została zmodyfikowana ani przesunięta.

---

## 8. Publikacja projektu na GitHubie

Po pobraniu i rozpakowaniu archiwum ZIP na swoim komputerze wykonaj w terminalu:

```bash
cd spark-projekt2-zestaw15
git init
git branch -M main
git add .
git commit -m "Initial commit: Apache Spark Projekt 2 (Zestaw 15 - food-orders-restaurants)"

# Podłącz zdalne repozytorium utworzone na GitHubie:
git remote add origin https://github.com/<twoj-login>/<nazwa-repozytorium>.git
git push -u origin main
```
Plik `.gitignore` automatycznie zabezpiecza repozytorium przed przypadkowym wysłaniem dużych plików danych (`*.csv`, `*.parquet`, `sample_data/`) oraz kluczy prywatnych SSH z GCP.
