# NOWOCZESNE TECHNOLOGIE PRZETWARZANIA DANYCH

Cel ćwiczenia:  
Celem ćwiczenia jest zapoznanie się z Automatycznym re-trenowaniem modeli ML w odpowiednich odstępach czasu lub w reakcji na zdarzenia; Harmonogramowanie tych zadań za pomocą Apache Airflow; Wersjonowanie nowo wytrenowanych modeli w celu utrzymywania porządku i szybkiego przywrócenia wcześniejszych wersji.

---

# Zadanie 1: Konfiguracja środowiska Apache Airflow

Apache Airflow nie jest natywnie wspierany na systemie Windows, dlatego środowisko zostało skonfigurowane w WSL (Windows Subsystem for Linux) z dystrybucją Ubuntu. Po utworzeniu wirtualnego środowiska Python zainstalowano Apache Airflow oraz dodatkowe biblioteki (`pandas`, `scikit-learn`, `joblib`).

Inicjalizacja bazy danych Airflow i utworzenie użytkownika admin:

```
airflow db init
airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

![Inicjalizacja Airflow](images/1.png)

W pliku konfiguracyjnym `airflow.cfg` ustawiono parametr `dags_folder` na ścieżkę folderu projektu, w którym umieszczany jest plik DAGa.

Uruchomienie webservera oraz schedulera w dwóch osobnych terminalach:

```
airflow webserver -p 8080
airflow scheduler
```

Logowanie do interfejsu użytkownika Airflow w przeglądarce pod adresem `http://localhost:8080`:

![Interfejs Airflow](images/2.png)

---

# Zadanie 2: Prosty DAG do re-trenowania modelu

W folderze `dags/` utworzono plik `retrain_model_dag.py` definiujący DAG `retrain_model_dag`. DAG pobiera dane (load_wine z biblioteki scikit-learn), trenuje nowy model LogisticRegression i zapisuje go do folderu `models/` z wersjonowaniem opartym o timestamp w formacie `model_YYYYMMDD_HHMMSS.joblib`.

Harmonogram DAGa ustawiono na `@daily` - uruchamianie codziennie.

DAG widoczny na liście w interfejsie Airflow:

![DAG na liście](images/3.png)

---

# Zadanie 3: Rozszerzenie o walidację i warunkowe wymianę modelu

DAG został rozbudowany o zadania walidacji i warunkowego wdrożenia modelu. Po wytrenowaniu nowego modelu wykonywana jest walidacja na zbiorze testowym, a wynik accuracy porównywany jest z modelem aktualnie znajdującym się w folderze `models/production/`.

Struktura DAGa:

1. `retrain_model` - trenowanie nowego modelu i zapis z timestampem;
2. `validate_model` - walidacja i porównanie z modelem produkcyjnym (BranchPythonOperator);
3. `deploy_model` - jeśli nowy model jest lepszy, zostaje skopiowany do `models/production/`;
4. `archive_model` - jeśli nowy model nie jest lepszy, zostaje zachowany tylko jako archiwalny.

Widok grafu DAGa w Airflow UI:

![Graf DAGa](images/4.png)

Pomyślne wykonanie DAGa - wszystkie zadania zakończone sukcesem:

![Wykonanie DAGa](images/5.png)

Pliki modeli z wersjonowaniem zapisane w folderze `models/`:

![Wersjonowane modele](images/6.png)

---

# Wersjonowanie modeli

Modele zapisywane są w folderze `models/` z nazwą zawierającą timestamp w formacie `model_YYYYMMDD_HHMMSS.joblib`. Aktualny model produkcyjny znajduje się w `models/production/model.joblib`. W razie potrzeby przywrócenia wcześniejszej wersji wystarczy skopiować odpowiedni plik z folderu `models/` do `models/production/`. Wersję modelu należy podnosić przy zmianie hiperparametrów, zmianie datasetu lub poprawie jakości modelu na zbiorze walidacyjnym.
