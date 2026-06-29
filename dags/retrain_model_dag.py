from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime, timedelta
import pandas as pd
from sklearn.datasets import load_wine
from sklearn.model_selection import train_test_split
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score
import joblib
import os
import shutil

BASE_DIR = os.path.expanduser("~/lab08")
MODELS_DIR = os.path.join(BASE_DIR, "models")
PRODUCTION_DIR = os.path.join(MODELS_DIR, "production")
PRODUCTION_MODEL = os.path.join(PRODUCTION_DIR, "model.joblib")

os.makedirs(MODELS_DIR, exist_ok=True)
os.makedirs(PRODUCTION_DIR, exist_ok=True)


def retrain_and_validate(**kwargs):
    wine = load_wine()
    df = pd.DataFrame(wine.data, columns=wine.feature_names)
    df['target'] = wine.target

    X = df.drop('target', axis=1)
    y = df['target']

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    model = LogisticRegression(max_iter=1000)
    model.fit(X_train, y_train)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    model_path = os.path.join(MODELS_DIR, f"model_{timestamp}.joblib")
    joblib.dump(model, model_path)
    print(f"Nowy model zapisany: {model_path}")

    new_pred = model.predict(X_test)
    new_accuracy = accuracy_score(y_test, new_pred)
    print(f"Accuracy nowego modelu: {new_accuracy}")

    old_accuracy = 0.0
    if os.path.exists(PRODUCTION_MODEL):
        old_model = joblib.load(PRODUCTION_MODEL)
        old_pred = old_model.predict(X_test)
        old_accuracy = accuracy_score(y_test, old_pred)
        print(f"Accuracy starego modelu: {old_accuracy}")
    else:
        print("Brak modelu produkcyjnego - nowy model zostanie wdrozony.")

    kwargs['ti'].xcom_push(key='model_path', value=model_path)
    kwargs['ti'].xcom_push(key='new_accuracy', value=float(new_accuracy))
    kwargs['ti'].xcom_push(key='old_accuracy', value=float(old_accuracy))


def decide(**kwargs):
    ti = kwargs['ti']
    new_acc = ti.xcom_pull(key='new_accuracy', task_ids='retrain_and_validate')
    old_acc = ti.xcom_pull(key='old_accuracy', task_ids='retrain_and_validate')
    if new_acc > old_acc:
        return 'deploy_model'
    else:
        return 'archive_model'


def deploy_model(**kwargs):
    model_path = kwargs['ti'].xcom_pull(key='model_path', task_ids='retrain_and_validate')
    shutil.copy(model_path, PRODUCTION_MODEL)
    print(f"Model {model_path} wdrozony do produkcji.")


def archive_model(**kwargs):
    model_path = kwargs['ti'].xcom_pull(key='model_path', task_ids='retrain_and_validate')
    print(f"Model {model_path} zachowany jako archiwalny.")


default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='retrain_model_dag',
    default_args=default_args,
    description='Automatyczne re-trenowanie modelu ML',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:

    retrain_task = PythonOperator(
        task_id='retrain_and_validate',
        python_callable=retrain_and_validate,
    )

    decide_task = BranchPythonOperator(
        task_id='decide',
        python_callable=decide,
    )

    deploy_task = PythonOperator(
        task_id='deploy_model',
        python_callable=deploy_model,
    )

    archive_task = PythonOperator(
        task_id='archive_model',
        python_callable=archive_model,
    )

    retrain_task >> decide_task >> [deploy_task, archive_task]
