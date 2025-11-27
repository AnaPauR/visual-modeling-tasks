from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from pathlib import Path
import logging

# ==================== CONFIGURACIÓN ====================
BASE_DIR = Path('/opt/airflow/data')
RAW_DATA_DIR = BASE_DIR / 'raw'
PROCESSED_DATA_DIR = BASE_DIR / 'processed'

# Crear directorios si no existen
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)

# ==================== CONFIGURACIÓN DEL DAG ====================
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'water_consumption_etl',
    default_args=default_args,
    description='Pipeline ETL para análisis de consumo de agua',
    schedule_interval='@daily',
    catchup=False,
    tags=['water', 'etl', 'sustainability']
)

# ==================== FUNCIONES ETL ====================

def extract_data(**context):
    """
    EXTRACT: Genera datos sintéticos de consumo de agua
    NO requiere archivos externos - genera 10,000 registros sintéticos
    """
    try:
        logging.info("="*60)
        logging.info("INICIANDO EXTRACCIÓN DE DATOS")
        logging.info("="*60)
        
        np.random.seed(42)
        n_records = 10000
        
        # Generar fechas (últimos 365 días)
        end_date = datetime.now()
        start_date = end_date - timedelta(days=365)
        dates = pd.date_range(start=start_date, end=end_date, periods=n_records)
        
        # Configuración de tipos de usuario
        user_types = ['Residencial', 'Comercial', 'Industrial', 'Gubernamental']
        user_type_weights = [0.70, 0.15, 0.10, 0.05]
        
        zones = ['Norte', 'Sur', 'Este', 'Oeste', 'Centro']
        zone_weights = [0.25, 0.20, 0.20, 0.20, 0.15]
        
        socioeconomic_levels = ['Bajo', 'Medio-Bajo', 'Medio', 'Medio-Alto', 'Alto']
        
        logging.info(f"Generando {n_records} registros sintéticos...")
        
        # Generar datos base
        data = {
            'user_id': [f'USER_{str(i).zfill(6)}' for i in range(1, n_records + 1)],
            'fecha': dates,
            'tipo_usuario': np.random.choice(user_types, n_records, p=user_type_weights),
            'zona': np.random.choice(zones, n_records, p=zone_weights),
            'num_habitantes': np.random.randint(1, 8, n_records),
            'area_m2': np.random.randint(50, 500, n_records),
        }
        
        df = pd.DataFrame(data)
        
        # Asignar nivel socioeconómico (solo residencial)
        df['nivel_socioeconomico'] = df.apply(
            lambda row: np.random.choice(socioeconomic_levels) 
            if row['tipo_usuario'] == 'Residencial' else 'N/A',
            axis=1
        )
        
        # Generar consumo base según tipo de usuario (m³)
        consumo_base = {
            'Residencial': (8, 25),
            'Comercial': (30, 150),
            'Industrial': (200, 1000),
            'Gubernamental': (50, 300)
        }
        
        df['consumo_m3'] = df['tipo_usuario'].apply(
            lambda x: np.random.uniform(*consumo_base[x])
        )
        
        # Ajustes realistas
        df.loc[df['tipo_usuario'] == 'Residencial', 'consumo_m3'] *= df['num_habitantes'] * 0.3
        df['consumo_m3'] *= (1 + df['area_m2'] / 1000)
        
        # Variación estacional
        df['mes'] = df['fecha'].dt.month
        factor_estacional = df['mes'].apply(
            lambda m: 1.3 if m in [5, 6, 7, 8] else 0.9 if m in [12, 1, 2] else 1.0
        )
        df['consumo_m3'] *= factor_estacional
        
        # Ruido realista
        df['consumo_m3'] *= np.random.normal(1, 0.15, n_records)
        df['consumo_m3'] = df['consumo_m3'].clip(lower=0)
        
        # Tarifas y costos
        tarifas = {
            'Residencial': 8.5,
            'Comercial': 15.0,
            'Industrial': 20.0,
            'Gubernamental': 12.0
        }
        df['tarifa_por_m3'] = df['tipo_usuario'].map(tarifas)
        df['costo_total'] = df['consumo_m3'] * df['tarifa_por_m3']
        
        # KPIs de eficiencia
        df['consumo_per_capita'] = df.apply(
            lambda row: row['consumo_m3'] / row['num_habitantes'] 
            if row['tipo_usuario'] == 'Residencial' and row['num_habitantes'] > 0 
            else np.nan,
            axis=1
        )
        
        df['consumo_por_m2'] = df['consumo_m3'] / df['area_m2']
        
        # Detección de fugas
        threshold = df.groupby('tipo_usuario')['consumo_m3'].quantile(0.95)
        df['posible_fuga'] = df.apply(
            lambda row: row['consumo_m3'] > threshold[row['tipo_usuario']] * 1.5,
            axis=1
        )
        
        # Coordenadas simuladas
        df['latitud'] = np.random.uniform(19.3, 19.5, n_records)
        df['longitud'] = np.random.uniform(-99.2, -99.0, n_records)
        
        # Introducir valores faltantes y duplicados (para limpieza)
        missing_indices = np.random.choice(df.index, size=int(n_records * 0.02), replace=False)
        df.loc[missing_indices, 'consumo_m3'] = np.nan
        
        duplicates = df.sample(n=50)
        df = pd.concat([df, duplicates], ignore_index=True)
        
        # Guardar datos crudos
        output_file = RAW_DATA_DIR / f'water_consumption_raw_{datetime.now().strftime("%Y%m%d")}.csv'
        df.to_csv(output_file, index=False)
        
        logging.info(f"✓ Datos extraídos: {len(df)} registros")
        logging.info(f"✓ Archivo guardado: {output_file}")
        
        # Pasar información al siguiente task
        context['task_instance'].xcom_push(key='raw_file', value=str(output_file))
        context['task_instance'].xcom_push(key='record_count', value=len(df))
        
        return str(output_file)
        
    except Exception as e:
        logging.error(f"❌ Error en extracción: {str(e)}")
        raise


def transform_data(**context):
    """
    TRANSFORM: Limpia y transforma los datos
    - Elimina duplicados
    - Imputa valores faltantes
    - Crea nuevas features
    - Valida datos
    """
    try:
        logging.info("="*60)
        logging.info("INICIANDO TRANSFORMACIÓN DE DATOS")
        logging.info("="*60)
        
        raw_file = context['task_instance'].xcom_pull(key='raw_file', task_ids='extract_data')
        logging.info(f"Leyendo datos desde: {raw_file}")
        
        # Leer en chunks para eficiencia (escalabilidad)
        chunk_size = 2000
        chunks = []
        
        for chunk in pd.read_csv(raw_file, chunksize=chunk_size):
            chunks.append(chunk)
        
        df = pd.concat(chunks, ignore_index=True)
        registros_originales = len(df)
        logging.info(f"Registros originales: {registros_originales}")
        
        # 1. Eliminar duplicados
        df = df.drop_duplicates(subset=['user_id', 'fecha'], keep='first')
        duplicados_eliminados = registros_originales - len(df)
        logging.info(f"✓ Duplicados eliminados: {duplicados_eliminados}")
        
        # 2. Imputar valores faltantes
        valores_faltantes = df['consumo_m3'].isna().sum()
        for user_type in df['tipo_usuario'].unique():
            mask = (df['tipo_usuario'] == user_type) & (df['consumo_m3'].isna())
            median_value = df[df['tipo_usuario'] == user_type]['consumo_m3'].median()
            df.loc[mask, 'consumo_m3'] = median_value
        logging.info(f"✓ Valores faltantes imputados: {valores_faltantes}")
        
        # 3. Conversión de tipos
        df['fecha'] = pd.to_datetime(df['fecha'])
        df['consumo_m3'] = df['consumo_m3'].astype(float)
        df['costo_total'] = df['costo_total'].astype(float)
        df['posible_fuga'] = df['posible_fuga'].astype(bool)
        
        # 4. Crear nuevas features
        df['año'] = df['fecha'].dt.year
        df['mes_nombre'] = df['fecha'].dt.strftime('%B')
        df['dia_semana'] = df['fecha'].dt.day_name()
        df['trimestre'] = df['fecha'].dt.quarter
        
        # Clasificación de consumo
        df['categoria_consumo'] = pd.cut(
            df['consumo_m3'],
            bins=[0, 10, 20, 50, 100, float('inf')],
            labels=['Muy Bajo', 'Bajo', 'Medio', 'Alto', 'Muy Alto']
        )
        
        # Eficiencia hídrica
        df['eficiencia'] = df.apply(
            lambda row: 'Eficiente' if row['consumo_por_m2'] < 0.15 else 'Ineficiente',
            axis=1
        )
        
        # Alerta de consumo anormal
        df['alerta_consumo'] = df['posible_fuga'] | (df['consumo_m3'] > df['consumo_m3'].quantile(0.98))
        
        # 5. Validaciones
        assert df['consumo_m3'].min() >= 0, "Consumo negativo detectado"
        assert df['costo_total'].min() >= 0, "Costo negativo detectado"
        assert not df['user_id'].isna().any(), "User IDs faltantes"
        logging.info("✓ Validaciones completadas")
        
        # 6. Crear agregaciones para dashboard
        consumo_zona = df.groupby(['zona', 'tipo_usuario'])['consumo_m3'].agg([
            ('consumo_promedio', 'mean'),
            ('consumo_total', 'sum'),
            ('num_usuarios', 'count')
        ]).reset_index()
        
        tendencia_temporal = df.groupby(['año', 'mes', 'mes_nombre'])['consumo_m3'].agg([
            ('consumo_promedio', 'mean'),
            ('consumo_total', 'sum')
        ]).reset_index()
        
        # Guardar datos transformados
        output_file = PROCESSED_DATA_DIR / f'water_consumption_clean_{datetime.now().strftime("%Y%m%d")}.csv'
        df.to_csv(output_file, index=False)
        
        consumo_zona.to_csv(PROCESSED_DATA_DIR / 'consumo_por_zona.csv', index=False)
        tendencia_temporal.to_csv(PROCESSED_DATA_DIR / 'tendencia_temporal.csv', index=False)
        
        logging.info(f"✓ Registros después de transformación: {len(df)}")
        logging.info(f"✓ Datos guardados en: {output_file}")
        
        context['task_instance'].xcom_push(key='clean_file', value=str(output_file))
        context['task_instance'].xcom_push(key='clean_record_count', value=len(df))
        
        return str(output_file)
        
    except Exception as e:
        logging.error(f"❌ Error en transformación: {str(e)}")
        raise


def load_data(**context):
    """
    LOAD: Carga los datos en formato optimizado (Parquet)
    y genera reporte de calidad
    """
    try:
        logging.info("="*60)
        logging.info("INICIANDO CARGA DE DATOS")
        logging.info("="*60)
        
        clean_file = context['task_instance'].xcom_pull(key='clean_file', task_ids='transform_data')
        logging.info(f"Cargando desde: {clean_file}")
        
        df = pd.read_csv(clean_file)
        
        # Guardar en formato Parquet (más eficiente)
        parquet_file = PROCESSED_DATA_DIR / f'water_consumption_{datetime.now().strftime("%Y%m%d")}.parquet'
        df.to_parquet(parquet_file, engine='pyarrow', compression='snappy', index=False)
        
        logging.info(f"✓ Datos en Parquet: {parquet_file}")
        
        # Generar reporte de calidad
        report = {
            'fecha_proceso': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'total_registros': len(df),
            'registros_con_fuga': int(df['posible_fuga'].sum()),
            'consumo_promedio_m3': round(df['consumo_m3'].mean(), 2),
            'consumo_total_m3': round(df['consumo_m3'].sum(), 2),
            'costo_total_mxn': round(df['costo_total'].sum(), 2),
            'usuarios_unicos': df['user_id'].nunique(),
            'zonas': df['zona'].nunique(),
            'rango_fechas_inicio': str(df['fecha'].min()),
            'rango_fechas_fin': str(df['fecha'].max())
        }
        
        report_df = pd.DataFrame([report])
        report_file = PROCESSED_DATA_DIR / 'data_quality_report.csv'
        report_df.to_csv(report_file, index=False)
        
        logging.info("✓ Reporte de calidad generado")
        logging.info(f"  - Total registros: {report['total_registros']:,}")
        logging.info(f"  - Consumo total: {report['consumo_total_m3']:,.2f} m³")
        logging.info(f"  - Costo total: ${report['costo_total_mxn']:,.2f} MXN")
        logging.info(f"  - Posibles fugas: {report['registros_con_fuga']}")
        
        context['task_instance'].xcom_push(key='parquet_file', value=str(parquet_file))
        
        return str(parquet_file)
        
    except Exception as e:
        logging.error(f"❌ Error en carga: {str(e)}")
        raise


def notify_completion(**context):
    """
    Notifica la finalización exitosa del pipeline
    """
    try:
        raw_count = context['task_instance'].xcom_pull(key='record_count', task_ids='extract_data')
        clean_count = context['task_instance'].xcom_pull(key='clean_record_count', task_ids='transform_data')
        parquet_file = context['task_instance'].xcom_pull(key='parquet_file', task_ids='load_data')
        
        logging.info("="*60)
        logging.info("🎉 PIPELINE ETL COMPLETADO EXITOSAMENTE 🎉")
        logging.info("="*60)
        logging.info(f"✓ Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logging.info(f"✓ Registros procesados: {raw_count} → {clean_count}")
        logging.info(f"✓ Archivo final: {parquet_file}")
        logging.info(f"✓ Datos disponibles en: {PROCESSED_DATA_DIR}")
        logging.info("")
        logging.info("📊 Archivos listos para dashboard:")
        logging.info(f"  - water_consumption_clean_*.csv")
        logging.info(f"  - consumo_por_zona.csv")
        logging.info(f"  - tendencia_temporal.csv")
        logging.info("="*60)
        
        return "Pipeline completado"
        
    except Exception as e:
        logging.error(f"❌ Error en notificación: {str(e)}")
        raise

# ==================== DEFINICIÓN DE TAREAS ====================

extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    provide_context=True,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    provide_context=True,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    provide_context=True,
    dag=dag,
)

notify_task = PythonOperator(
    task_id='notify_completion',
    python_callable=notify_completion,
    provide_context=True,
    dag=dag,
)

# ==================== DEPENDENCIAS ====================
# Extract → Transform → Load → Notify
extract_task >> transform_task >> load_task >> notify_task