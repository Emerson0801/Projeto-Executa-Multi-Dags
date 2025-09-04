# Airflow DAG Batch Executor

Script Python para executar múltiplas DAGs do Apache Airflow em lote via API REST.

## O que faz

- Executa múltiplas DAGs automaticamente
- Suporte a três formas de entrada: manual, arquivo de texto ou lista pré-definida
- Verifica conectividade e autenticação com o Airflow
- Gera relatório detalhado da execução
- Permite configurar delay entre execuções
- Salva resultados em arquivo JSON

## Requisitos

- Python 3.6+
- Apache Airflow com API REST habilitada
- Credenciais válidas do Airflow

## Parametros
- AIRFLOW_URL = "http://localhost:8080"  # Substitua pela sua URL deve ser adicionado sua URL


# Instalar dependência
pip install requests


# Contato  

[![LinkedIn](https://img.shields.io/badge/LinkedIn-0A66C2?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/emerson-oliveira-5b3603214/)
