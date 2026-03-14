# Usar a imagem oficial do Airflow como base
FROM apache/airflow:2.8.1

# Mudar para o usuário root para instalar pacotes do sistema (Java)
USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         openjdk-17-jre-headless \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Configurar a variável de ambiente do Java
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Voltar para o usuário do Airflow para instalar pacotes Python
USER airflow
RUN uv pip install --no-cache-dir pyspark==3.5.0 apache-airflow-providers-apache-spark pandas faker