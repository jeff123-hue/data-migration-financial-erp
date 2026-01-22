"""
Prueba Técnica Data Engineer – Migración de Datos Financieros
Archivo: data_migration_flow.py

Este script contiene la lógica ETL:
- Carga de datos desde CSV
- Transformación de registros (SQL)
- Validación de saldos
- Resumen de cuentas
- Control de calidad de datos (Sección 3)
"""

import pandas as pd
import sqlite3

# =====================================================
# CONFIGURACIÓN GENERAL
# =====================================================
DB_PATH = "finance.db"
ACCOUNTS_CSV = "Accounts Prueba Técnica Rappi.csv"
JOURNAL_CSV = "Journal Entries Prueba Rappi.csv"


# =====================================================
# UTILIDAD: CONEXIÓN A BASE DE DATOS
# =====================================================
def get_connection():
    """
    Crea y retorna una conexión a la base de datos SQLite.
    """
    return sqlite3.connect(DB_PATH)


# =====================================================
# SECCIÓN 1 – CARGA DE DATOS (Extract)
# =====================================================
def load_csv_to_db():
    """
    Carga los archivos CSV en la base de datos SQLite.
    - accounts.csv  -> tabla accounts
    - journal_entries.csv -> tabla journal_entries
    """
    conn = get_connection()

    pd.read_csv(ACCOUNTS_CSV).to_sql(
        "accounts", conn, if_exists="replace", index=False
    )

    pd.read_csv(JOURNAL_CSV).to_sql(
        "journal_entries", conn, if_exists="replace", index=False
    )

    conn.close()


# =====================================================
# SECCIÓN 1 – TRANSFORMACIÓN DE REGISTROS (Transform)
# + SECCIÓN 3 – CALIDAD DE DATOS
# =====================================================
def transform_records():
    """
    Ejecuta la transformación de registros contables y valida calidad de datos.

    Reglas implementadas:
    - Débito: amount > 0
    - Crédito: amount < 0
    - Transacción válida:
        * Año = 2024
        * account_number existe en accounts

    Regla de calidad (Sección 3):
    - Si más del 5% de las transacciones son inválidas,
      se lanza una excepción y el DAG falla.
    """
    conn = get_connection()

    query = """
    SELECT
        je.transaction_id,
        je.transaction_date,
        je.account_number,
        acc.account_name,

        -- Débito
        CASE WHEN je.amount > 0 THEN je.amount ELSE 0 END AS debit_amount,

        -- Crédito
        CASE WHEN je.amount < 0 THEN ABS(je.amount) ELSE 0 END AS credit_amount,

        -- Validación de negocio
        CASE
            WHEN strftime('%Y', je.transaction_date) = '2024'
             AND acc.account_number IS NOT NULL
            THEN 1
            ELSE 0
        END AS is_valid_transaction

    FROM journal_entries je
    LEFT JOIN accounts acc
        ON je.account_number = acc.account_number
    """

    df = pd.read_sql(query, conn)

    # -----------------------------
    # VALIDACIÓN DE CALIDAD (DQ)
    # -----------------------------
    total_records = len(df)
    invalid_records = len(df[df["is_valid_transaction"] == 0])
    invalid_ratio = invalid_records / total_records if total_records > 0 else 0

    if invalid_ratio > 0.05:
        raise Exception(
            f"Calidad de datos fallida: {invalid_ratio:.2%} de transacciones inválidas"
        )

    # Persistimos los datos transformados
    df.to_sql(
        "transformed_transactions",
        conn,
        if_exists="replace",
        index=False
    )

    conn.close()
    return df


# =====================================================
# SECCIÓN 1 – VALIDACIÓN DE SALDOS
# =====================================================
def validate_balances():
    """
    Identifica las transaction_id donde:
    SUM(debit_amount) != SUM(credit_amount)

    Estas transacciones se consideran inválidas
    para la migración al ERP.
    """
    conn = get_connection()

    query = """
    SELECT
        transaction_id,
        SUM(debit_amount) AS total_debit,
        SUM(credit_amount) AS total_credit
    FROM transformed_transactions
    GROUP BY transaction_id
    HAVING SUM(debit_amount) <> SUM(credit_amount)
    LIMIT 10
    """

    df = pd.read_sql(query, conn)
    conn.close()
    return df


# =====================================================
# SECCIÓN 1 – RESUMEN DE CUENTAS
# =====================================================
def generate_account_summary():
    """
    Calcula el saldo final por cuenta:
    SUM(debit_amount) - SUM(credit_amount)

    Solo se consideran transacciones válidas.
    """
    conn = get_connection()

    query = """
    SELECT
        account_name,
        SUM(debit_amount) - SUM(credit_amount) AS final_balance
    FROM transformed_transactions
    WHERE is_valid_transaction = 1
    GROUP BY account_name
    ORDER BY final_balance DESC
    """

    df = pd.read_sql(query, conn)
    conn.close()
    return df


# =====================================================
# EJECUCIÓN LOCAL (OPCIONAL)
# =====================================================
if __name__ == "__main__":
    load_csv_to_db()
    transform_records()

    print("Transacciones inválidas:")
    print(validate_balances())

    print("\nResumen de cuentas:")
    print(generate_account_summary())