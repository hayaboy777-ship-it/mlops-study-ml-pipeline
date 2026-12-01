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
  * 이 기간 이후 실습에 사용되는 데이터가 존재하지 않으면 실습에 필요한 데이터를 생성해 주어야 한다.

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
