"""
DAG for deploying and configuring MinIO on worker2 with advanced settings.
"""
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='minio_worker2_full_configuration',
    default_args=default_args,
    description='Deploy and configure MinIO with advanced options on worker2',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['minio', 'worker2', 'configuration', 'ssh'],
) as dag:

    prepare_directories = SSHOperator(
        task_id='prepare_directories',
        ssh_conn_id='worker2',
        command='''
mkdir -p /tmp/minio-worker2/data1 /tmp/minio-worker2/data2 /tmp/minio-worker2/data3 /tmp/minio-worker2/data4
mkdir -p /tmp/minio-worker2/cache /tmp/minio-worker2/certs /tmp/minio-worker2/policies
        ''',
    )

    create_tls_certs = SSHOperator(
        task_id='create_tls_certs',
        ssh_conn_id='worker2',
        command='''
if [ ! -f /tmp/minio-worker2/certs/private.key ] || [ ! -f /tmp/minio-worker2/certs/public.crt ]; then
  openssl req -x509 -nodes -newkey rsa:2048 \
    -keyout /tmp/minio-worker2/certs/private.key \
    -out /tmp/minio-worker2/certs/public.crt \
    -days 365 \
    -subj "/CN=worker2-minio"
fi
cp /tmp/minio-worker2/certs/public.crt /tmp/minio-worker2/certs/public.cert
        ''',
    )

    deploy_minio = SSHOperator(
        task_id='deploy_minio',
        ssh_conn_id='worker2',
        command='''
docker rm -f minio_worker2 || true
docker run -d \
  --name minio_worker2 \
  -p 9200:9000 \
  -p 9201:9001 \
  -e MINIO_ROOT_USER=admin \
  -e MINIO_ROOT_PASSWORD=password123 \
  -e MINIO_DOMAIN=minio.worker2.local \
  -e MINIO_CACHE_DRIVES=/cache \
  -e MINIO_PROMETHEUS_AUTH_TYPE=public \
  -e MINIO_AUDIT_WEBHOOK_ENABLE_primary=on \
  -e MINIO_AUDIT_WEBHOOK_ENDPOINT_primary=http://127.0.0.1:9999/minio/audit \
  -v /tmp/minio-worker2/data1:/data1 \
  -v /tmp/minio-worker2/data2:/data2 \
  -v /tmp/minio-worker2/data3:/data3 \
  -v /tmp/minio-worker2/data4:/data4 \
  -v /tmp/minio-worker2/cache:/cache \
  -v /tmp/minio-worker2/certs:/root/.minio/certs \
  minio/minio server \
  --address "0.0.0.0:9000" \
  --console-address "0.0.0.0:9001" \
  /data1 /data2 /data3 /data4
        ''',
    )

    health_check = SSHOperator(
        task_id='health_check',
        ssh_conn_id='worker2',
        command='sleep 8 && curl -k -f https://localhost:9200/minio/health/live',
    )

    configure_access_policies = SSHOperator(
        task_id='configure_access_policies',
        ssh_conn_id='worker2',
        command='''
cat > /tmp/minio-worker2/policies/custom-readonly.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::*/*"
      ]
    }
  ]
}
EOF

docker run --rm --network host \
  --entrypoint /bin/sh \
  -v /tmp/minio-worker2/policies:/policies \
  minio/mc \
  -c '
    mc --insecure alias set local https://127.0.0.1:9200 admin password123 &&
    mc --insecure admin user add local readonly_user readonly123 || true &&
    mc --insecure admin user add local readwrite_user readwrite123 || true &&
    mc --insecure admin policy create local custom-readonly /policies/custom-readonly.json || true &&
    mc --insecure admin policy attach local custom-readonly --user readonly_user || true &&
    mc --insecure admin policy attach local readwrite --user readwrite_user || true
  '
        ''',
    )

    configure_buckets_and_lifecycle = SSHOperator(
        task_id='configure_buckets_and_lifecycle',
        ssh_conn_id='worker2',
        command='''
docker run --rm --network host --entrypoint /bin/sh minio/mc -c '
  mc --insecure alias set local https://127.0.0.1:9200 admin password123 &&
  mc --insecure mb --ignore-existing local/main-bucket &&
  mc --insecure version enable local/main-bucket || true &&
  mc --insecure ilm rule add local/main-bucket --expire-days 30 || true &&
  mc --insecure mb --with-lock --ignore-existing local/compliance-bucket &&
  mc --insecure version enable local/compliance-bucket || true &&
  mc --insecure retention set --default GOVERNANCE 30d local/compliance-bucket || true
'
        ''',
    )

    validate_metrics_endpoint = SSHOperator(
        task_id='validate_metrics_endpoint',
        ssh_conn_id='worker2',
        command='curl -k -f https://localhost:9200/minio/v2/metrics/cluster > /dev/null',
    )

    prepare_directories >> create_tls_certs >> deploy_minio >> health_check
    health_check >> configure_access_policies >> configure_buckets_and_lifecycle >> validate_metrics_endpoint
