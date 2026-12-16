FROM spark:3.5.8-java17-python3

USER root

# Ket noi den PostgreSQL
RUN pip install --no-cache-dir psycopg2-binary boto3 pyarrow pandas python-dotenv pytest

# 2 JARs de ket noi den S3
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/

# Thu muc tam cho shuffle/spill, volume se lay quyen so huu tu day
RUN mkdir -p /spark-tmp && chown spark:spark /spark-tmp

USER spark