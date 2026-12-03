
#.\spark.ps1
docker exec nyc-spark test -w /spark-tmp
if ($LASTEXITCODE -ne 0) {
    Write-Error 'Spark scratch directory is unavailable. Check Docker Desktop and run docker compose up -d spark from the project directory.'
    exit 1
}

docker exec nyc-spark /opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 4g --conf spark.log.level=WARN --conf spark.local.dir=/spark-tmp @args
exit $LASTEXITCODE
