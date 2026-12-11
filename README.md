# CareSync Azure Data Platform

CareSync es un proyecto de ingeniería de datos que integra información clínica y administrativa desde PostgreSQL y archivos CSV almacenados en Azure Data Lake Storage. Azure Data Factory orquesta el flujo, Databricks aplica las transformaciones y Azure SQL Database actúa como capa de control y auditoría.

La solución utiliza una arquitectura medallón:

- **Landing/Bronze:** recepción y conservación de los datos de origen.
- **Silver:** datos depurados, estructurados y disponibles para análisis.
- **Gold:** tablas analíticas listas para consumo.
- **Control:** metadatos que definen qué tablas se procesan, cómo se cargan y cuál fue el resultado de cada ejecución.

## Arquitectura general

![Arquitectura general](docs/images/architecture-overview.png)

El flujo principal es:

1. Azure Data Factory inicia el pipeline maestro.
2. Los datos se leen desde Neon/PostgreSQL o desde el contenedor `source` de ADLS.
3. Las fuentes se copian a la zona `landing` y luego se cargan en tablas Bronze de Delta Lake.
4. Databricks transforma Bronze a Silver mediante cargas FULL, APPEND o MERGE.
5. Las tablas Silver alimentan tres modelos analíticos Gold.
6. Azure SQL registra el estado de cada ejecución.
7. El pipeline envía un resumen por correo mediante Azure Logic Apps.

## Tecnologías utilizadas

| Componente | Uso |
|---|---|
| Azure Data Factory | Orquestación, pipelines parametrizados y control de dependencias |
| Azure Data Lake Storage Gen2 | Zonas `source` y `landing` |
| Azure Databricks | Unity Catalog, Spark, SQL, notebooks y tablas Delta |
| Azure SQL Database | Metadatos, marcas de agua y auditoría |
| Azure Key Vault | Referencias a secretos de las conexiones |
| Azure Logic Apps | Generación y envío del correo de resumen |
| PostgreSQL/Neon | Sistema hospitalario interno |
| GitHub | Control de versiones y rama de publicación de ADF |

## Estructura del repositorio

![Estructura del repositorio](docs/images/folder-structure.png)

```text
caresync-project-azure/
├── adf/
│   ├── pipeline/                 # Pipelines exportados de Azure Data Factory
│   ├── dataset/                  # Datasets parametrizados
│   ├── linkedService/            # Conexiones a bases de datos, ADLS y Databricks
│   ├── factory/                  # Parámetros globales y ubicación de ADF
│   └── publish_config.json       # Configuración de rama de publicación
├── databricks/
│   ├── bronze/                   # Landing a Bronze
│   ├── silver/                   # Bronze a Silver y dimensión calendario
│   └── gold/                     # Modelos analíticos de la zona Gold
├── source data/
│   ├── postgres/                 # DDL, datos iniciales y cargas incrementales
│   └── adls_csv/                 # CSV iniciales e incrementales
├── sql/
│   ├── create_control_tables.sql
│   ├── drop_control_tables.sql
│   └── insert_sample_audit_log.sql
├── docs/
│   ├── images/                   # Diagramas utilizados en esta documentación
│   └── data_mapping/             # STTM Silver a Gold
└── README.md
```

## Organización de los datos

### Fuente PostgreSQL

El esquema `public` contiene los datos internos del sistema hospitalario:

| Tabla | Carga | Descripción |
|---|---|---|
| `hospitals` | FULL | Hospitales, ciudad, estado, tipo y capacidad |
| `doctors` | FULL | Médicos y especialidades |
| `patients` | MERGE | Pacientes y su hospital y aseguradora asociada |

La carga inicial genera aproximadamente 50 hospitales, 500 médicos y 5000 pacientes. `patients.patient_id` es la clave de combinación y `updated_at` se usa como columna de marca de agua.

Los scripts de carga incremental están en [source data/postgres/](<source data/postgres/>), y permiten comprobar el comportamiento FULL y MERGE al insertar y actualizar registros.

### Fuente CSV en ADLS

Los archivos externos representan datos asociados a hospitales y laboratorios:

| Recurso | Carga | Descripción |
|---|---|---|
| `lab_results.csv` | APPEND | Resultados de laboratorio |
| `insurance_providers.csv` | FULL | Catálogo de aseguradoras |

La carpeta de datos [source data/adls_csv/](<source data/adls_csv/>), contiene cargas iniciales e incrementales. `lab_results` incluye `reported_at` como columna de marca de agua.

### Estructura Landing

El pipeline escribe las cargas con una ruta basada en sistema, tabla y marca temporal:

```text
landing/
└── <source_system>/
    └── <source_table>/
        └── <landing_timestamp>/
```

Ejemplos:

- `landing/neon_postgres/patients/2026-09-03_09:02:37/`
- `landing/adls_csv/lab_results/2026-09-03_09:02:37/`

Los datos PostgreSQL se reciben en Parquet; los archivos CSV se copian como archivos binarios y luego Spark los convierte según su formato.

## Modelo de control y auditoría

![Modelo del esquema ctrl](docs/images/ctrl-schema.png)

Los scripts SQL crean el esquema `ctrl` y las siguientes tablas:

### `ctrl.table_config`

Es el catálogo central del proyecto. Una fila define:

- Sistema y objeto de origen.
- Rutas o nombres de tabla.
- Tabla Bronze, Silver y Gold.
- Tipo de carga: `FULL`, `APPEND` o `MERGE`.
- Columna de marca de agua.
- Claves de combinación.
- Etapa de procesamiento.
- Estado activo o inactivo.

Contiene cinco configuraciones de origen y tres configuraciones Gold.

### `ctrl.watermark`

Guarda la última marca de agua por tabla. Se utiliza para cargas `APPEND` y `MERGE`. El primer procesamiento parte de `1900-01-01T00:00:00` para incorporar el historial completo.

### `ctrl.audit_log`

Registra una fila por tabla, ejecución y etapa. Conserva:

- Identificador de ejecución de ADF.
- Tabla procesada.
- Etapa.
- Estado: `IN_PROGRESS`, `SUCCESS` o `FAILED`.
- Cantidad de registros.
- Tiempos de inicio y finalización.

## Pipelines de Azure Data Factory

![Estructura de pipelines](docs/images/pipeline-structure-diagram.png)

### `pl_master`

Pipeline maestro que ejecuta en paralelo las ramas PostgreSQL y ADLS. Después espera ambas ramas y ejecuta, en secuencia:

1. Ingesta PostgreSQL.
2. Ingesta ADLS.
3. Transformaciones Silver a Gold.
4. Envío del correo de resumen.

La dependencia de Silver a Gold usa la condición `Completed`, de modo que se ejecuta después de terminar ambas cargas, independientemente de su estado individual.

### `pl_source_to_silver_main`

Lee de `ctrl.table_config` todas las tablas activas correspondientes al `source_system` recibido y las procesa en paralelo con un `ForEach`.

Por cada tabla:

1. Inserta un registro `IN_PROGRESS` en `ctrl.audit_log`.
2. Ejecuta el pipeline interno.
3. Actualiza el estado a `FAILED` si la carga falla.

### `pl_source_to_silver_inner`

Obtiene los parámetros completos de una tabla y coordina su carga:

1. Lee la configuración de la tabla.
2. Obtiene o establece la marca de agua.
3. Copia PostgreSQL o CSV a Landing.
4. Ejecuta el notebook Landing a Bronze.
5. Ejecuta el notebook Bronze a Silver.
6. Actualiza la marca de agua después de una carga incremental exitosa.
7. Guarda el conteo de registros y el estado final.

### `pl_silver_to_gold`

Lee las configuraciones cuya etapa es `SILVER_TO_GOLD` y ejecuta dinámicamente el notebook indicado por `gold_table_name`. Los nombres empleados son:

- `NB_patient_360`
- `NB_hospital_daily_summary`
- `NB_lab_test_trends`

Cada notebook devuelve su cantidad de filas a ADF mediante `dbutils.notebook.exit(...)`.

### `pl_send_email`

Consulta `ctrl.audit_log` para el `adf_run_id`, cuenta los registros que no terminaron con estado `SUCCESS` y construye el asunto del correo. Envía el resultado a Azure Logic Apps mediante una actividad Web.

## Transformaciones en Databricks

Los notebooks y scripts se organizan por zona de la arquitectura medallón y trabajan sobre el catálogo `caresync`.

### Landing a Bronze

El notebook `databricks/bronze/landing_to_bronze.ipynb`:

- Valida las rutas de Landing.
- Lee CSV o Parquet.
- Añade `landing_timestamp` e `insert_timestamp`.
- Agrega los registros a `caresync.bronze.<tabla>` como tablas Delta.

### Bronze a Silver

El notebook `databricks/silver/bronze_to_silver.ipynb` filtra únicamente el lote identificado por `landing_timestamp`.

- **FULL:** reemplaza la tabla Silver con el lote recibido.
- **APPEND:** agrega el lote sin eliminar registros existentes.
- **MERGE:** crea la tabla si no existe o realiza un upsert por las claves configuradas.

El notebook conserva `insert_timestamp` durante las actualizaciones MERGE y añade `update_timestamp`.

Nota: una carga FULL se aplica al lote seleccionado, no necesariamente al volumen completo acumulado en Bronze.

### Dimensión calendario

`Prepare calendar table.ipynb` crea `caresync.silver.calendar` con fechas desde 1940 hasta 2030. Incluye año, mes, trimestre, semana, fin de semana, límites temporales e indicador de año bisiesto.

### Tablas Gold

- **`patient_360`:** integra paciente, hospital, aseguradora y resumen de pruebas de laboratorio.
- **`hospital_daily_summary`:** agrega pruebas por hospital y fecha, incorpora calendario y calcula cambios respecto al día anterior.
- **`lab_test_trends`:** agrega resultados por prueba, año y mes y calcula tendencias de tasas anormales.

Las tres tablas se reconstruyen con `CREATE OR REPLACE TABLE` en cada ejecución.

## Carga inicial y ejecución

### 1. Crear los datos PostgreSQL

Ejecutar [source data/postgres/create_source_tables.sql](<source data/postgres/create_source_tables.sql>) en la base Neon/PostgreSQL. Este script:

- Crea hospitales, médicos y pacientes.
- Genera los datos iniciales.
- Reinicia las tablas si existen.

### 2. Crear las tablas de control

Ejecutar [sql/create_control_tables.sql](sql/create_control_tables.sql) en Azure SQL Database.

Para recrear el control desde cero:

1. Ejecutar [sql/drop_control_tables.sql](sql/drop_control_tables.sql).
2. Ejecutar [sql/create_control_tables.sql](sql/create_control_tables.sql).

### 3. Configurar Azure

La fábrica exportada espera estos recursos:

- Azure Data Lake Storage Gen2.
- Azure SQL Database.
- Conexión a PostgreSQL/Neon.
- Azure Databricks con el catálogo `caresync`.
- Azure Key Vault.
- Azure Logic Apps.

Los linked services hacen referencia a secretos mediante Azure Key Vault. Antes de desplegar el proyecto, configure los secretos y reemplace las referencias o identificadores de infraestructura que correspondan a su suscripción.

Los secretos esperados son:

- `postgres-password`
- `adb-token`
- `metadata-db-password`

No incluya contraseñas ni tokens directamente en archivos JSON ni en el control de versiones.

### 4. Publicar Azure Data Factory

Los artefactos exportados están en `adf/`. `publish_config.json` indica que la rama de publicación es `adf_publish`.

Al importar o publicar:

1. Cree o seleccione la fábrica y sus linked services.
2. Valide los parámetros globales.
3. Configure el correo destinatario y la URL de Logic Apps.
4. Verifique las rutas de los notebooks en Databricks.
5. Publique el conjunto de pipelines.

### 5. Probar cargas incrementales

Después de una ejecución inicial:

1. Ejecutar [source data/postgres/run_incremental_load.sql](<source data/postgres/run_incremental_load.sql>).
2. Colocar nuevos CSV o modificar los datos existentes en la ruta configurada.
3. Ejecutar `pl_master`.
4. Revisar `ctrl.audit_log`, `ctrl.watermark` y las tablas Delta.

## Consideraciones operativas

- Las cargas APPEND pueden duplicar datos si se reprocesa el mismo lote.
- El MERGE valida que existan las columnas configuradas, pero no elimina registros que falten en el origen.
- Los pipelines trabajan con el Run ID de ADF como identificador único de auditoría.
- Las tablas Gold son reconstruidas completas en cada ejecución.
- Las credenciales deben mantenerse en Azure Key Vault.
- La ruta de notebooks publicada debe coincidir con la ubicación real del repositorio importado en Databricks.
