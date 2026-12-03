# mlops-study-ml-pipeline

MLOps 구축 가이드북의 실습을 위한 프로젝트입니다. Airflow를 처음 접하는 실습자는 로컬 개발용 `standalone`으로 실행하고 DAG를 개발할 수 있습니다.

## Airflow 버전 선택

교안의 기존 Airflow 2.7.2는 2023년 버전으로, 2026년 신규 프로젝트의 기준 버전으로 권장하기 어렵습니다. Apache Airflow 공식 릴리스 노트 기준 현재 최신 릴리스는 **Airflow 3.4.0 (2026-11-06)**이며, 공식 테스트 Python 버전은 **3.11~3.14**입니다. 이 프로젝트는 Ubuntu 26.04의 기본 Python과 일치하도록 **Airflow 3.4.0 + Python 3.14**를 사용합니다. 기존 `requirements.txt`의 오래된 패키지 고정값은 Python 3.14와 호환되도록 갱신했습니다.

Airflow 3은 주요 버전 변경으로 DAG 작성 API와 실행 구조가 달라졌습니다. 이 저장소의 DAG import와 셸 스크립트는 Airflow 3 기준으로 갱신했지만, 교안의 외부 코드·데이터베이스 연결·실습 환경은 별도로 확인해야 합니다. MySQL 작업을 실행하기 전에 Airflow UI에서 connection ID `feature_store`를 실습 DB 정보로 등록하세요. `airflow standalone`은 개발·테스트용이며 운영환경에는 적합하지 않습니다.

참고:

- [Airflow 릴리스 노트](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html)
- [Airflow 지원 Python 및 사전 요구사항](https://airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html)
- [Airflow 3 설치 및 constraints 안내](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html)
- [Airflow 2에서 3으로 마이그레이션](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html)

## Airflow 설치 (Ubuntu 26.04/WSL)

### 1. Python 3.14 및 venv 지원 설치

이 저장소의 WSL 환경(Ubuntu 26.04)은 Python 3.14를 기본으로 제공합니다. 이 버전에는 `python3.11-venv`가 없으므로 설치하지 말고, Python 3.14용 venv 패키지를 설치하세요. Windows에서는 WSL2의 Ubuntu 터미널에서 실행합니다.

```shell
sudo apt update
sudo apt install python3.14-venv python3.14-dev build-essential pkg-config default-libmysqlclient-dev
python3.14 --version
python3.14 -c 'import sys; assert sys.version_info[:2] == (3, 14), "Python 3.14가 필요합니다."; print(sys.version)'
```

`python3.11-venv`를 찾을 수 없다는 오류는 Ubuntu 26.04에 Python 3.11 패키지가 기본 저장소로 제공되지 않기 때문입니다. 위처럼 배포판의 기본 Python 3.14에 맞는 `python3.14-venv`를 설치하세요.

### 2. 전용 가상환경 생성 및 활성화

프로젝트 루트에서 실행합니다. 기존 `.venv`와 섞이지 않도록 Airflow 3 전용 `.venv-airflow34`를 사용합니다.

```shell
python3.14 -m venv .venv-airflow34
source .venv-airflow34/bin/activate
python --version
python -c 'import sys; assert sys.version_info[:2] == (3, 14), "가상환경의 Python이 3.14가 아닙니다."'
python -m pip install --upgrade pip
```

### 3. Airflow와 MySQL provider 설치

Airflow 공식 constraints 파일을 사용해 Airflow 3.4.0 및 MySQL provider의 검증된 의존성을 함께 설치합니다. `mysql` extra는 MySQL provider를 포함합니다.

```shell
AIRFLOW_VERSION=3.4.0
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
python -m pip install "apache-airflow[mysql]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
```

설치 일관성과 주요 모듈을 확인합니다.

```shell
python -m pip check
airflow version
python -c 'from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator; print("SQL provider import OK")'
```

`pip check`에서 `No broken requirements found.`가 출력되고 Airflow 버전이 `3.4.0`인지 확인하세요. 제약 파일은 Airflow 설치 시점의 패키지 조합을 고정합니다. 이후 추가 패키지를 설치할 때 Airflow가 의도치 않게 업그레이드되지 않도록 Airflow 버전도 함께 고정합니다.

### 4. 프로젝트 패키지 설치

필요한 프로젝트 의존성을 같은 가상환경에 설치합니다.

```shell
python -m pip install "apache-airflow==3.4.0" -r requirements.txt
python -m pip check
```

### 5. Airflow 실행

프로젝트 DAG와 공통 모듈을 Airflow DAG 디렉터리에 연결합니다.

```shell
./shell/create_symbolic_link.sh
```

Airflow UI의 **Admin → Connections**에서 connection ID를 `feature_store`, connection type을 `MySQL`로 설정한 뒤 Host, Schema, Login, Password, Port(기본값 3306)를 실습 DB 환경에 맞게 입력합니다. 비밀번호를 코드나 README에 저장하지 마세요.

```shell
./shell/airflow_run.sh
```

이 스크립트는 foreground로 실행됩니다. 첫 실행 시 생성된 admin 비밀번호를 터미널에서 확인하고, `http://localhost:8080`에 접속하세요. 종료할 때는 실행 중인 터미널에서 Ctrl+C를 누릅니다. `airflow_stop.sh`는 종료 방법을 안내할 뿐, 다른 프로세스를 강제 종료하지 않습니다. 다른 터미널에서도 먼저 `source .venv-airflow34/bin/activate`로 같은 가상환경을 활성화해야 합니다.

## 프로젝트 구조

```text
.
├── features
│   ├── __init__.py
│   └── exam_data_generator
│       ├── __init__.py
│       ├── exam_data_generator.py
│       └── recipes
│           ├── __init__.py
│           └── create_exam_data.sql
├── models
│   └── __init__.py
├── shell
│   ├── airflow_install.sh
│   ├── airflow_run.sh
│   ├── airflow_stop.sh
│   └── create_user.sh
├── support
│   ├── __init__.py
│   └── date_values.py
├── README.md
└── requirements.txt
```

### features

* exam_data_generator (실습용 데이터 생성기)
  * 실습용 데이터 생성기는 책에서 사용하는 실습용 데이터를 생성해주는 Airflow DAG로 개발되어져 있다.
  * 이미, mlops-study-ml-env 프로젝트를 설정하고 나면, 2023-06-01 ~ 2025-12-31 기간의 실습용 데이터는 적재되어 있다.
  * `exam_data_generator`는 2023-06-01 ~ 2026-12-31을 생성 날짜로 허용한다. 생성할 데이터의 원본 표본은 SQL 레시피에서 2023-06-01 ~ 2023-11-30 범위로 조회한다.

### exam_data_generator 실행 및 부분 실패 복구

이 DAG는 수동 실행 DAG이며, `start_day`부터 `end_day`까지 날짜마다 `실습_데이터_생성` SQL 태스크를 하나씩 동적 생성한다. 실행 결과는 날짜별로 성공/실패할 수 있으므로, DAG 전체 상태와 개별 매핑 태스크 상태를 함께 확인한다.

#### 실행 순서

1. Airflow UI의 **Admin → Connections**에서 `feature_store` 연결을 확인한다. Connection ID는 `feature_store`, 유형은 `MySQL`이어야 한다. WSL에서 실행 중인 Airflow가 Docker의 MariaDB를 이용하는 환경이라면 Host는 `127.0.0.1`, Port는 Docker가 호스트에 공개한 포트(이 저장소 환경에서는 `3307`), Schema는 `mlops`로 설정한다. 사용자와 비밀번호는 실제 DB 설정을 사용하고 소스 코드나 문서에 기록하지 않는다.
2. Airflow UI에서 `exam_data_generator`를 수동 실행하고 `start_day`, `end_day` 값을 입력한다. 두 값은 `YYYYMMDD` 형식의 8자리 문자열이어야 하며, 허용 범위는 `20230601`부터 `20261231`까지다. `260101`은 형식이 맞지 않으므로 2026년 1월 1일은 `20260101`로 입력한다.
3. 처음에는 하루만 실행해 연결과 데이터 생성을 확인한다. 예: `start_day=20230601`, `end_day=20230601`. 그 실행이 성공하면 2026년 1월은 `start_day=20260101`, `end_day=20260131`로 실행한다. 날짜 범위를 늘릴 때도 시작일은 종료일보다 늦을 수 없다.
4. 실행 중 `DATE_PARAMS`가 성공했는지 확인한다. 이 태스크가 성공하면 날짜별 `실습_데이터_생성` 매핑 태스크가 실행된다. `DATE_PARAMS`가 실패하면 SQL은 실행되지 않은 것이므로, 태스크 로그의 날짜 형식·범위 오류를 먼저 해결한다.
5. 전체 실행이 끝나면 DAG 실행이 `success`이고 모든 매핑 태스크도 `success`인지 확인한다. 일부 매핑 태스크만 실패해도 DAG 실행 전체는 실패 상태일 수 있다.

#### 일부 날짜만 실패한 경우

최근 실행에서는 `DATE_PARAMS`는 성공했지만 매핑된 SQL 태스크 중 104개가 성공하고 40개가 실패했다. 실패 로그의 원인은 `OperationalError (1213): Deadlock found when trying to get lock`이었다. 날짜별 SQL 태스크가 동시에 같은 MariaDB 테이블을 수정하면서 발생한 잠금 경합으로, 이 경우는 날짜 검증 오류나 MySQL 연결 실패와 구분해야 한다.

1. 실패한 매핑 태스크의 로그에서 실제 오류를 확인한다. `DATE_PARAMS` 오류와 SQL 태스크의 `1213 Deadlock`은 원인과 조치가 다르다.
2. 같은 기간의 다른 생성 DAG 실행이 진행 중이면 먼저 완료될 때까지 기다린다. 부분 성공 실행을 통째로 동시에 다시 실행하지 않는다.
3. DAG는 날짜별 SQL 태스크를 한 번에 하나씩 실행하도록 제한하고, 데드락 같은 일시 오류는 최대 3회 재시도하도록 설정되어 있다. 로그에 다른 원인이 나오면 재시도하기 전에 그 원인을 해결한다.
4. 코드 변경 후에는 Airflow가 새 DAG 버전을 읽었는지 확인하고 **새 실행**을 만든다. Airflow 실행은 기존 DAG 버전을 사용할 수 있으므로, 이전 실행의 실패 태스크를 Clear하는 것만으로 코드 변경이 적용된다고 가정하지 않는다. 코드 변경 없이 일시적인 오류만 재시도할 때는 Grid 화면에서 실패한 매핑 태스크만 선택해 Clear할 수 있다. SQL은 날짜별 생성 데이터를 먼저 삭제한 뒤 다시 생성하도록 작성되어 있지만, 이전 실행이 완전히 종료됐는지 확인하고 중복 실행은 피한다. 성공한 태스크를 수동으로 `success` 처리하지 않는다.

#### 2026년 1월 데이터 생성

`20260101`~`20260131` 입력은 현재 허용 범위 안이다. 하루 시험 실행이 성공한 뒤 해당 기간을 실행한다. 이 저장소 환경에서 해당 31일 실행을 확인했고, 날짜별 매핑 태스크 31개가 모두 성공했다. SQL 레시피는 원본 표본을 2023-06-01~2023-11-30에서 가져와 2026년 생성 날짜에 맞춰 데이터를 만든다. 대출 등록일은 생성 날짜 뒤로 최대 88일 이동할 수 있으므로 1월 생성에서도 일부 등록일은 2026년 3월이 될 수 있다.

### ineligible_loan_model_features 데이터가 없을 때

`SELECT * FROM mlops.ineligible_loan_model_features LIMIT 100`이 0행을 반환하면, 생성 DAG와 데이터 추출 DAG가 각각 수행됐는지 분리해서 확인한다. `exam_data_generator`는 입력 신청자 데이터를 만들고, `data_extract_pipeline`은 그 데이터를 feature 테이블에 적재한다. 두 번째 DAG는 `schedule=None`이므로 자동 실행되지 않는다.

1. 대상과 원본 데이터의 행 수를 확인한다.

   ```sql
   SELECT COUNT(*) AS feature_rows,
          MIN(base_dt) AS first_base_dt,
          MAX(base_dt) AS last_base_dt
     FROM mlops.ineligible_loan_model_features;

   SELECT applicant_date, COUNT(*) AS applicant_rows
     FROM mlops.loan_applicant_info
    WHERE applicant_date BETWEEN '20260101' AND '20260131'
    GROUP BY applicant_date
    ORDER BY applicant_date;
   ```

   원본 신청자 행이 있지만 대상 테이블이 비어 있으면 다음 단계로 추출 DAG를 실행한다.
2. Airflow UI에서 `data_extract_pipeline`을 수동 실행하고 **Logical date**를 데이터 기준일의 다음 날로 설정한다. DAG SQL은 Airflow 3에서 지원되는 `{{ macros.ds_add(ds, -1) | replace("-", "") }}` 식으로 `ds`의 전날을 기준일로 계산한다. 예를 들어 `20260101` 데이터를 적재하려면 Logical date는 한국 시간 기준 `2026-01-02 00:00:00`이어야 한다. trigger 시 현재 시각을 그대로 사용하면 다른 날짜를 조회할 수 있으므로 기준일을 확인한다.

   CLI를 사용하는 경우:

   ```shell
   source .venv-airflow34/bin/activate
   export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"
   airflow dags trigger \
     --logical-date '2026-01-02T00:00:00+09:00' \
     data_extract_pipeline
   ```

   이 예시는 `base_dt='20260101'`을 적재한다. 1월 한 달 전체를 만들려면 `2026-01-02`부터 `2026-02-01`까지의 Logical date로 하루씩 실행한다. `data_extract_pipeline`은 `temp.ineligible_loan_model_features_01/02`라는 공용 테이블을 사용하므로, 이전 실행이 성공으로 끝난 뒤 다음 날짜를 실행하고 DAG 실행을 겹치지 않는다.
3. DAG 실행이 `success`이고 마지막 태스크 `insert_ineligible_loan_model_features`가 성공했는지 확인한다. 실행 후 기준일별 적재 결과를 확인한다.

   ```sql
   SELECT base_dt, COUNT(*) AS feature_rows
     FROM mlops.ineligible_loan_model_features
    WHERE base_dt BETWEEN '20260101' AND '20260131'
    GROUP BY base_dt
    ORDER BY base_dt;
   ```

4. 추출 DAG가 성공했는데도 대상 행이 없으면, 실행 Logical date가 기준일보다 하루 뒤인지와 해당 날짜의 `loan_applicant_info` 행 수를 다시 확인한다. 원본 신청자도 0행이면 먼저 `exam_data_generator`를 해당 날짜로 실행한다. 태스크 실패 시에는 처음 실패한 태스크 로그를 확인하고, DB 연결·테이블·권한 오류를 해결한 후 실패한 실행을 재시도한다.

Airflow 3에서는 `yesterday_ds_nodash` 템플릿 변수를 사용할 수 없다. 이 변수 때문에 `UndefinedError: 'yesterday_ds_nodash' is undefined`가 발생하면 SQL 템플릿을 위의 `macros.ds_add(ds, -1)` 식으로 바꾸고 새 DAG 실행을 만든다. 해당 오류는 SQL 실행 전 템플릿 렌더링 단계에서 발생하므로 DB 연결을 바꾸거나 실패 태스크만 반복해도 해결되지 않는다.

#### 조회 결과의 일부 컬럼이 NULL인 경우

2026년 데이터 생성 레시피는 신청자 표본을 2023-06-01~2023-11-30에서 가져오고, 고객·가족 프로필은 적재가 확인된 `base_dt='20251231'` snapshot에서 복사한다. 해당 날짜 범위로 생성하기 전에 레시피가 배포된 것을 확인한다. 기존 생성 데이터는 레시피를 수정해도 자동으로 바뀌지 않으므로, 해당 날짜 범위의 `exam_data_generator`를 다시 실행한 뒤 `data_extract_pipeline`을 다시 실행한다.

`data_extract_pipeline`은 고객 특성(`gender`, `married`, `education`, `self_employed`)을 `cust_info`와 조인한다. 생성일의 `cust_info`가 없으면 이 컬럼들이 NULL이 된다. 또한 `loan_amount`는 대상 테이블에 존재하지만 기존 추출 SQL이 선택·삽입하지 않아 NULL이었으므로, DAG SQL에 이 컬럼을 포함했다. `family_dependents`는 해당 고객의 `family_info` 행이 없을 때 NULL일 수 있다. 예를 들어 현재 확인한 2026-01-01 신청자 10명은 모두 20251231 고객 snapshot과 일치했지만, 가족 정보와 일치한 고객은 4명이었다.

따라서 이미 생성·추출한 날짜의 NULL 값을 보정하는 순서는 다음과 같다.

1. `exam_data_generator`를 해당 날짜 범위로 다시 실행해 `cust_info`와 `family_info`를 재생성한다.
2. 해당 기준일 다음 날을 Logical date로 지정해 `data_extract_pipeline`을 다시 실행한다. 기존 feature 행은 기준일별 삭제 후 다시 적재된다.
3. 기준일별 행 수와 주요 컬럼의 NULL 개수를 확인한다. 가족 정보가 원본에 없는 경우 `family_dependents`의 NULL은 조인 결과이며, 없는 가족 정보를 임의로 채우지 않는다.

   ```sql
   SELECT base_dt,
          COUNT(*) AS feature_rows,
          SUM(gender IS NULL) AS gender_nulls,
          SUM(married IS NULL) AS married_nulls,
          SUM(education IS NULL) AS education_nulls,
          SUM(self_employed IS NULL) AS self_employed_nulls,
          SUM(family_dependents IS NULL) AS family_dependents_nulls,
          SUM(loan_amount IS NULL) AS loan_amount_nulls
     FROM mlops.ineligible_loan_model_features
    WHERE base_dt BETWEEN '20260101' AND '20260131'
    GROUP BY base_dt
    ORDER BY base_dt;
   ```

### models

* 책에서 실습하는 ML모델 파이프라인을 Airflow의 DAG로 개발하는 공간으로 사용된다.

### shell

* Airflow를 설치하고, 서비스를 실행 또는 종료하는 등의 작업을 실행하는 쉘 스크립트를 관리한다.
* 각각의 쉘 스크립트 파일은 아래와 같은 기능을 수행한다.
  * airflow_install.sh
    * 활성화된 Python 3.14 가상환경에 Airflow 3.4.0 및 MySQL provider를 constraints와 함께 설치한다.
      ```shell
      ~/Study/mlops-study-ml-pipeline/shell/airflow_install.sh
      ```
  * airflow_run.sh
    * Airflow 3.4.0의 `standalone`을 foreground로 실행한다.
      ```shell
      ~/Study/mlops-study-ml-pipeline/shell/airflow_run.sh
      ```
  * airflow_stop.sh
    * standalone 종료 방법(Ctrl+C)을 안내한다.
      ```shell
      ~/Study/mlops-study-ml-pipeline/shell/airflow_stop.sh
      ```
  * create_user.sh
    * standalone이 첫 실행 때 생성한 admin 계정의 비밀번호 파일 경로를 안내한다.
      ```shell
      ~/Study/mlops-study-ml-pipeline/shell/create_user.sh
      ```
  * create_symbolic_link.sh
    * 프로젝트의 DAG와 공통 모듈을 Airflow Home의 `dags` 디렉터리에 심볼릭 링크한다.
      ```shell
      ~/Study/mlops-study-ml-pipeline/shell/create_symbolic_link.sh
      ```

### support

* ML 파이프라인을 개발 하면서, 공통으로 사용하는 모듈을 개발하고 관리한다.
* date_values.py 모듈은 Date와 관련된 기능을 사전에 개발해 놓았으며, 실습 과정에서 사용하게 된다.

### requirements.txt

* Python 3.14와 호환되는 ML 파이프라인 외부 패키지 및 라이브러리의 목록이다.
* Airflow 설치 후, `.venv-airflow34`를 활성화한 상태에서 가상환경에 의존성 패키지를 설치한다. 기존 Airflow 버전이 바뀌지 않도록 Airflow 3.4.0을 함께 고정한다.
  ```shell
  cd ~/Study/mlops-study-ml-pipeline
  source .venv-airflow34/bin/activate
  python -m pip install "apache-airflow==3.4.0" -r requirements.txt
  python -m pip check
  ```

## Airflow provider packages 설치

MySQL provider는 위의 `apache-airflow[mysql]` 설치에 포함되어 있으므로 별도로 최신 provider를 설치하지 마세요. 추가 provider를 설치할 때도 호환성을 확인하고 기존 Airflow 버전을 고정해야 합니다. `mysqlclient` 빌드에 필요한 Ubuntu 패키지는 가상환경 생성 전에 설치합니다.

## (Windows 11 사용자) PyCharm Terminal Shell path

### mlops-study-ml-pipeline 프로젝트 Terminal

```text
wsl.exe --distribution Ubuntu -- bash --rcfile <(echo '. ~/.bashrc; source ~/Study/mlops-study-ml-pipeline/.venv-airflow34/bin/activate')
```

### mlops-study-ml-api 프로젝트 Terminal

```text
wsl.exe --distribution Ubuntu -- bash --rcfile <(echo '. ~/.bashrc; source .venv/bin/activate')
```

## 실습에 필요한 Values

### 6.2.2 데이터처리 SQL 작성

#### 날짜값 조회

```text
select CONCAT(DATE_FORMAT(DATE_ADD(STR_TO_DATE('20231201', '%Y%m%d'
                                            ), INTERVAL -6 MONTH
                                ), '%Y%m'
                       ), '01'
           ) as start_date
      ,DATE_FORMAT(LAST_DAY(DATE_ADD(STR_TO_DATE('20231201', '%Y%m%d'
                                                ), INTERVAL -1 MONTH
                                    )
                           ), '%Y%m%d'
                  ) as end_date;
```

#### 날짜값 수정

```text
'20230601' → CONCAT(DATE_FORMAT(DATE_ADD(STR_TO_DATE('{{ ds_nodash }}', '%Y%m%d'), INTERVAL -6 MONTH), '%Y%m'), '01')
'20231130' → DATE_FORMAT(LAST_DAY(DATE_ADD(STR_TO_DATE('{{ ds_nodash }}', '%Y%m%d'), INTERVAL -1 MONTH)), '%Y%m%d')
```
