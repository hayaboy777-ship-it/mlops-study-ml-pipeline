from pathlib import Path
from datetime import datetime, timedelta

from airflow.sdk import DAG, Param, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from support.date_values import DateValues

EXAM_DATA_START_DAY = "20230601"
EXAM_DATA_END_DAY = "20261231"
conn_id = "feature_store"
sql_file_path = Path(__file__).parent / "recipes" / "create_exam_data.sql"


def read_sql_file(file_path: Path) -> str:
    return file_path.read_text(encoding="utf-8")


def validate_exam_date(start_day: str, end_day: str) -> None:
    start_date = datetime.strptime(start_day, "%Y%m%d")
    end_date = datetime.strptime(end_day, "%Y%m%d")
    if start_date > end_date:
        raise ValueError(f"start_day must not be after end_day: {start_day}, {end_day}")

    if start_day < EXAM_DATA_START_DAY or end_day > EXAM_DATA_END_DAY:
        raise ValueError(
            f"Exam data dates must be between {EXAM_DATA_START_DAY} and {EXAM_DATA_END_DAY}. "
            f"Received start_day={start_day}, end_day={end_day}"
        )


@task(task_id="DATE_PARAMS")
def get_date_params(start_day: str, end_day: str) -> list[dict[str, str]]:
    validate_exam_date(start_day=start_day, end_day=end_day)
    date_list = DateValues.get_date_list(start_day, end_day)
    return [{"base_day": date} for date in date_list]


with DAG(dag_id="exam_data_generator",
         default_args={
             "owner": "mlops.study",
             "depends_on_past": False
         },
         description="실습_데이터_생성",
         schedule=None,
         start_date=datetime(2023, 5, 1),
         catchup=False,
         tags=["mlops", "study"],
         params={
             "start_day": Param(
                 default=EXAM_DATA_START_DAY,
                 type="string",
                 minLength=8,
                 maxLength=8,
                 pattern="^[0-9]{8}$",
             ),
             "end_day": Param(
                 default="20260131",
                 type="string",
                 minLength=8,
                 maxLength=8,
                 pattern="^[0-9]{8}$",
             )
         }
         ) as dag:
    data_generate = SQLExecuteQueryOperator.partial(
        task_id=f"실습_데이터_생성",
        conn_id=conn_id,
        sql=read_sql_file(sql_file_path),
        split_statements=True,
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=2.0,
        max_active_tis_per_dag=1,
    ).expand(
        params=get_date_params(start_day="{{ params.start_day }}",
                               end_day="{{ params.end_day }}")
    )
