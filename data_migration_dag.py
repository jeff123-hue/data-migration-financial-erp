"""
Prueba Técnica Data Engineer – Migración de Datos Financieros
Archivo: data_migration_dag.py

Este DAG orquesta el flujo ETL completo:
- Carga
- Transformación
- Validación
- Reporte

Incluye monitoreo y alertas en caso de falla.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime

from data_migration_flow import (
    load_csv_to_db,
    transform_records,
    validate_balances,
    generate_account_summary
)


# =====================================================
# SECCIÓN 3 – MONITOREO Y ALERTAS
# =====================================================
def alert_on_failure(context):
    """
    Función de alerta ejecutada cuando una tarea falla.
    Imprime un mensaje claro en los logs de Airflow.
    """
    print("🚨 ALERTA DE FALLA EN EL DAG")
    print(f"Tarea fallida: {context['task_instance'].task_id}")
    print(f"Error: {context['exception']}")


# =====================================================
# DEFINICIÓN DEL DAG
# =====================================================
with DAG(
    dag_id="data_migration_financial_erp",
    description="Migración de datos financieros a nuevo ERP",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@once",  # Se ejecuta una sola vez
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "on_failure_callback": alert_on_failure
    }
) as dag:

    # -----------------------------
    # Inicio del flujo
    # -----------------------------
    start = EmptyOperator(task_id="start")

    # -----------------------------
    # Carga de datos
    # -----------------------------
    load_data = PythonOperator(
        task_id="load_data",
        python_callable=load_csv_to_db
    )

    # -----------------------------
    # Transformación + Calidad
    # -----------------------------
    transform = PythonOperator(
        task_id="transform_records",
        python_callable=transform_records
    )

    # -----------------------------
    # Validación de saldos
    # -----------------------------
    validate = PythonOperator(
        task_id="validate_balances",
        python_callable=validate_balances
    )

    # -----------------------------
    # Reporte final
    # -----------------------------
    report = PythonOperator(
        task_id="generate_account_summary",
        python_callable=generate_account_summary
    )

    # -----------------------------
    # Fin del flujo
    # -----------------------------
    end = EmptyOperator(task_id="end")

    # Definición del orden de ejecución
    start >> load_data >> transform >> validate >> report >> end
