# Prueba Técnica Data Engineer – Migración de Datos Financieros

## Contexto

Este proyecto simula la **migración de datos financieros** desde un sistema contable legado hacia un **nuevo ERP**, garantizando:

- Correcta clasificación de débitos y créditos
- Validación de reglas de negocio
- Control de calidad de datos
- Automatización del flujo mediante orquestación

La solución implementa un **pipeline ETL** usando **SQL, Python y Apache Airflow**, alineado con buenas prácticas de Data Engineering y Data Warehousing.

---

## Estructura del Proyecto

```
data-migration-financial-erp/

 data_migration_flow.py      # Lógica ETL y validaciones
 data_migration_dag.py       # Orquestación con Airflow
 Accounts Prueba Técnica Rappi.csv
 Journal Entries Prueba Rappi.csv
 README.md
```

---

## Sección 1 – Análisis y Transformación (SQL)

### Transformación de registros

Se crea un dataset transformado que incluye:

- transaction_id
- transaction_date
- account_number
- account_name
- debit_amount
- credit_amount
- is_valid_transaction

**Reglas aplicadas:**
- Débito: `amount > 0`
- Crédito: `amount < 0`
- Transacción válida:
  - Año 2024
  - Cuenta existente en el plan de cuentas

---

### Validación de saldos

Se identifican las **transaction_id** donde:

```
SUM(debit_amount) ≠ SUM(credit_amount)
```

Estas transacciones se consideran **inválidas para la migración**.

---

### Resumen de cuentas

Se calcula el saldo final por cuenta:

```
SUM(debit_amount) - SUM(credit_amount)
```

Considerando **solo transacciones válidas**, ordenado de mayor a menor saldo.

---

## Sección 2 – Orquestación y Lógica de Transformación

### Script principal (`data_migration_flow.py`)

Contiene una función por cada consulta SQL:

- `load_csv_to_db()`
- `transform_records()`
- `validate_balances()`
- `generate_account_summary()`

Las transformaciones se ejecutan mediante SQL desde Python usando **pandas + SQLite**.

---

### DAG de Airflow (`data_migration_dag.py`)

El flujo está orquestado con Apache Airflow y ejecuta las tareas en el siguiente orden:

```
load_data
 → transform_records
 → validate_balances
 → generate_account_summary
```

Configuración clave:
- `schedule_interval = @once`
- `catchup = False`
- Uso de `PythonOperator`

---

## Sección 3 – Calidad de Datos y Monitoreo

### Alerta de calidad

Si el porcentaje de `is_valid_transaction = FALSE` supera el **5%**, el pipeline:

- Lanza una excepción
- Falla el DAG
- Detiene la migración

Esto evita cargar datos inconsistentes en el ERP.

---

### Monitoreo

El DAG incluye un `on_failure_callback` que imprime alertas claras en consola cuando una tarea falla, mostrando:

- Nombre de la tarea
- Motivo del error

---

## 1.Cómo ejecutar el proyecto

### Ejecutar localmente (sin Airflow)

```bash
python data_migration_flow.py
```

### 2.Ejecutar con Airflow

- Copiar los archivos a la carpeta `dags/`
- Levantar Airflow local
- Ejecutar el DAG `data_migration_financial_erp`

---

## Conclusión

La solución implementa un flujo ETL robusto con:

- Validaciones contables
- Controles de calidad de datos
- Orquestación reproducible

Garantiza que **solo datos financieros confiables** sean migrados al nuevo ERP, reduciendo riesgos operativos y financieros.

---


**Jefferson Pena**

