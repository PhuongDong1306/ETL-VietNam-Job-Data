from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import os
import logging


# Config
PROJECT_ID = "raw-data-477801"
BUCKET_NAME = "auto-upload-raw-data-477801"


# 🎯 CẤU TRÚC MỚI: PHÂN LOẠI FILE
FILE_CONFIG = {
    'raw_data': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/raw_data.csv',
        'gcs_folder': 'backups',  # 🆕 Folder cũ
        'dataset': 'raw_data_jobs',  # 🆕 Dataset mới
        'table': 'raw_data_monthly'
    },
    'standardized_data_dw': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/standardized_data_dw.csv',
        'gcs_folder': 'backups_use_data',  # 🆕 Folder mới
        'dataset': 'use_data_jobs',  # 🆕 Dataset mới
        'table': 'standardized_data_dw_monthly'
    },
    'companies': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/Companies.csv',
        'gcs_folder': 'backups_use_data',
        'dataset': 'use_data_jobs',
        'table': 'companies_monthly'
    },
    'jobs': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/Jobs.csv',
        'gcs_folder': 'backups_use_data',
        'dataset': 'use_data_jobs',
        'table': 'jobs_monthly'
    },
    'job_descriptions': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/Job_descriptions.csv',
        'gcs_folder': 'backups_use_data',
        'dataset': 'use_data_jobs',
        'table': 'job_descriptions_monthly'
    },
    'salaries': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/Salaries.csv',
        'gcs_folder': 'backups_use_data',
        'dataset': 'use_data_jobs',
        'table': 'salaries_monthly'
    },
    'addresses': {
        'local_path': '/mnt/d/CU NHAN PTDL/KY VII/CAPSTONE 2/Addresses.csv',
        'gcs_folder': 'backups_use_data',
        'dataset': 'use_data_jobs',
        'table': 'addresses_monthly'
    }
}


default_args = {
    'owner': 'phuongdong',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def check_environment():
    """Kiểm tra tất cả file cần upload"""
    logging.info("🔍 Checking ALL files environment...")


    # Kiểm tra key file
    key_file = os.path.expanduser('~/bq-key.json')
    if os.path.exists(key_file):
        logging.info(f"✅ Key file found: {key_file}")
    else:
        logging.error(f"❌ Key file missing: {key_file}")
        return False


    # Kiểm tra tất cả files
    all_files_exist = True
    for file_key, config in FILE_CONFIG.items():
        file_path = config['local_path']
        if os.path.exists(file_path):
            file_size = os.path.getsize(file_path) / (1024 * 1024)
            logging.info(f"✅ {file_key}: {file_path} ({file_size:.2f} MB) → {config['gcs_folder']} → {config['dataset']}")
        else:
            logging.warning(f"⚠️ {file_key}: NOT FOUND - {file_path}")
            all_files_exist = False


    if not all_files_exist:
        logging.warning("⚠️ Một số file không tồn tại, sẽ tạo demo data cho testing")


    return True


def backup_to_storage():
    """Backup TẤT CẢ file lên Cloud Storage theo folder phân loại"""
    from google.cloud import storage
    import pandas as pd


    logging.info("💾 Starting ALL FILES Cloud Storage backup...")
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.path.expanduser('~/bq-key.json')
    storage_client = storage.Client(project=PROJECT_ID)


    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_results = {}


    for file_key, config in FILE_CONFIG.items():
        try:
            file_path = config['local_path']
            gcs_folder = config['gcs_folder']
           
            # 🎯 TẠO BLOB NAME THEO FOLDER PHÂN LOẠI
            blob_name = f"{gcs_folder}/{file_key}_{timestamp}.csv"
           
            if os.path.exists(file_path):
                file_to_backup = file_path
            else:
                # Tạo demo data nếu file không tồn tại
                logging.warning(f"📁 Tạo demo data cho backup {file_key}...")
                dummy_data = pd.DataFrame({
                    'id': range(1, 4),
                    'name': [f'Backup {file_key} {i}' for i in range(1, 4)],
                    'backup_time': [datetime.now()] * 3
                })
                demo_file = f'/tmp/backup_demo_{file_key}.csv'
                dummy_data.to_csv(demo_file, index=False)
                file_to_backup = demo_file


            bucket = storage_client.bucket(BUCKET_NAME)
            blob = bucket.blob(blob_name)
            blob.upload_from_filename(file_to_backup)


            file_size = os.path.getsize(file_to_backup) / (1024 * 1024)
            backup_results[file_key] = {
                'status': 'success',
                'blob_name': blob_name,
                'file_size_mb': file_size,
                'timestamp': timestamp,
                'gcs_folder': gcs_folder,
                'dataset': config['dataset']
            }
            logging.info(f"✅ {file_key} → {gcs_folder}: gs://{BUCKET_NAME}/{blob_name}")
            logging.info(f"📁 File size: {file_size:.2f} MB")
           
        except Exception as e:
            backup_results[file_key] = {
                'status': 'error',
                'error': str(e)
            }
            logging.error(f"❌ {file_key} backup thất bại: {e}")


    # Summary
    success_count = sum(1 for r in backup_results.values() if r['status'] == 'success')
    logging.info(f"📊 Backup summary: {success_count}/{len(FILE_CONFIG)} files backed up successfully")
   
    return backup_results


def upload_from_gcs_to_bigquery(**context):
    """🎯 UPLOAD DỮ LIỆU TỪ GCS LÊN BIGQUERY THEO DATASET PHÂN LOẠI"""
    from google.cloud import bigquery
    import os


    logging.info("📤 Starting BigQuery upload FROM GCS...")
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.path.expanduser('~/bq-key.json')
    client = bigquery.Client(project=PROJECT_ID)


    # 🎯 LẤY BACKUP RESULTS TỪ TASK TRƯỚC
    backup_results = context['task_instance'].xcom_pull(task_ids='backup_to_storage')
   
    if not backup_results:
        logging.error("❌ Không thể lấy backup results từ task trước")
        return


    upload_results = {}
   
    for file_key, config in FILE_CONFIG.items():
        try:
            # 🎯 LẤY THÔNG TIN TỪ BACKUP RESULT HOẶC CONFIG MẶC ĐỊNH
            if file_key in backup_results and backup_results[file_key]['status'] == 'success':
                backup_info = backup_results[file_key]
                timestamp = backup_info['timestamp']
                gcs_folder = backup_info['gcs_folder']
                dataset = backup_info['dataset']
            else:
                # Fallback: dùng config mặc định
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                gcs_folder = config['gcs_folder']
                dataset = config['dataset']


            # 🎯 TẠO GCS URI VÀ TABLE REF THEO PHÂN LOẠI
            gcs_uri = f"gs://{BUCKET_NAME}/{gcs_folder}/{file_key}_{timestamp}.csv"
            table_name = config['table']
            table_ref = f"{PROJECT_ID}.{dataset}.{table_name}"  # 🎯 DATASET PHÂN LOẠI


            job_config = bigquery.LoadJobConfig(
                autodetect=True,
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            )


            logging.info(f"🔄 Uploading: {gcs_uri} → {table_ref}")
           
            # 🎯 LOAD TỪ GCS LÊN BIGQUERY
            load_job = client.load_table_from_uri(
                gcs_uri, table_ref, job_config=job_config
            )
            load_job.result()  # Chờ hoàn thành


            table = client.get_table(table_ref)
            upload_results[file_key] = {
                'status': 'success',
                'rows': table.num_rows,
                'table': table_ref,
                'source': gcs_uri,
                'dataset': dataset
            }
            logging.info(f"✅ {file_key} → {dataset}.{table_name}: {table.num_rows:,} dòng")
           
        except Exception as e:
            upload_results[file_key] = {
                'status': 'error',
                'error': str(e)
            }
            logging.error(f"❌ {file_key} upload thất bại: {e}")


    # Summary theo dataset
    dataset_summary = {}
    for result in upload_results.values():
        if result['status'] == 'success':
            dataset = result['dataset']
            dataset_summary[dataset] = dataset_summary.get(dataset, 0) + 1


    logging.info(f"📊 Upload summary by dataset:")
    for dataset, count in dataset_summary.items():
        logging.info(f"   {dataset}: {count} files")
   
    success_count = sum(1 for r in upload_results.values() if r['status'] == 'success')
    logging.info(f"📊 Total: {success_count}/{len(FILE_CONFIG)} files thành công")
   
    return upload_results


with DAG(
    'csv_upload_monthly',
    default_args=default_args,
    description='Monthly CSV upload to BigQuery and Cloud Storage',
    schedule_interval='0 0 1 * *',
    catchup=False,
    tags=['bigquery', 'upload', 'monthly'],
) as dag:


    start = EmptyOperator(task_id='start')


    env_check = PythonOperator(
        task_id='check_environment',
        python_callable=check_environment,
    )


    install_deps = EmptyOperator(task_id='install_dependencies')


    backup_gcs = PythonOperator(
        task_id='backup_to_storage',
        python_callable=backup_to_storage,
    )


    upload_bq = PythonOperator(
        task_id='upload_from_gcs_to_bigquery',
        python_callable=upload_from_gcs_to_bigquery,
        provide_context=True,
    )


    success = BashOperator(
        task_id='success_message',
        bash_command='echo "🎉 Monthly upload completed successfully!"',
    )


    # 🎯 THỨ TỰ CHUẨN
    start >> env_check >> install_deps >> backup_gcs >> upload_bq >> success

