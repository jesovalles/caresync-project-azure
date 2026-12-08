# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Patient 360 Overview
# MAGIC %md
# MAGIC # NB_patient_360
# MAGIC
# MAGIC Construye `caresync.gold.patient_360` a partir de las tablas en capa silver patient, hospital, insurance, and lab_results definidas en el libro STTM y luego valida el esquema de salida y una muestra de registros.

# COMMAND ----------

# DBTITLE 1,Create patient 360 gold table
# MAGIC %sql
# MAGIC -- Crea el esquema Gold si todavía no existe.
# MAGIC CREATE SCHEMA IF NOT EXISTS caresync.gold;
# MAGIC -- Reconstruye la tabla Gold completa en cada ejecución (no es una carga incremental).
# MAGIC CREATE OR REPLACE TABLE caresync.gold.patient_360 AS
# MAGIC -- CTE: consolida el historial de laboratorio a nivel de paciente antes de unirlo con las dimensiones.
# MAGIC WITH lab_results_agg AS (
# MAGIC   SELECT
# MAGIC     patient_id,
# MAGIC     CAST(COUNT(*) AS INT) AS total_tests,
# MAGIC     CAST(SUM(CASE WHEN result_status = 'Abnormal' THEN 1 ELSE 0 END) AS INT) AS abnormal_test_count,
# MAGIC     CAST(SUM(CASE WHEN result_status = 'Critical' THEN 1 ELSE 0 END) AS INT) AS critical_test_count,
# MAGIC     MAX(test_date) AS last_test_date
# MAGIC   FROM caresync.silver.lab_results
# MAGIC   GROUP BY patient_id
# MAGIC )
# MAGIC -- Proyección final Gold: integra atributos demográficos, hospital, aseguradora e indicadores clínicos.
# MAGIC SELECT
# MAGIC   p.patient_id,
# MAGIC   p.first_name,
# MAGIC   p.last_name,
# MAGIC   CAST(p.date_of_birth AS DATE) AS date_of_birth,
# MAGIC   CAST(FLOOR(datediff(current_date(), CAST(p.date_of_birth AS DATE)) / 365.25) AS INT) AS age,
# MAGIC   p.gender,
# MAGIC   p.city,
# MAGIC   p.state,
# MAGIC   p.registered_hospital_id AS hospital_id,
# MAGIC   h.hospital_name,
# MAGIC   p.insurance_provider_id,
# MAGIC   ip.provider_name AS insurance_provider_name,
# MAGIC   COALESCE(lra.total_tests, 0) AS total_tests,
# MAGIC   COALESCE(lra.abnormal_test_count, 0) AS abnormal_test_count,
# MAGIC   COALESCE(lra.critical_test_count, 0) AS critical_test_count,
# MAGIC   lra.last_test_date
# MAGIC -- La tabla de pacientes es la base del modelo. Se espera una fila por paciente si las claves de origen y de las dimensiones son únicas.
# MAGIC FROM caresync.silver.patients AS p
# MAGIC LEFT JOIN caresync.silver.hospitals AS h
# MAGIC   ON p.registered_hospital_id = h.hospital_id
# MAGIC LEFT JOIN caresync.silver.insurance_providers AS ip
# MAGIC   ON p.insurance_provider_id = ip.insurance_provider_id
# MAGIC LEFT JOIN lab_results_agg AS lra
# MAGIC   ON p.patient_id = lra.patient_id;

# COMMAND ----------

# DBTITLE 1,Return patient 360 record count
# Carga la tabla Gold como un DataFrame de Spark.
updated_df = spark.table("caresync.gold.patient_360")
# Ejecuta una acción de Spark para contar las filas de la tabla.
record_count = updated_df.count()
# Finaliza el notebook y devuelve el conteo como texto al proceso que lo invoca.
dbutils.notebook.exit(str(record_count))