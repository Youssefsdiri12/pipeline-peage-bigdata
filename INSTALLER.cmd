@echo off
setlocal
cd /d "%~dp0"
if not "%~1"=="" goto invalid_target
echo Demarrage du projet Peage : Kafka, Spark, Cassandra, PostgreSQL, Odoo et ELK.
docker info >nul 2>&1
if errorlevel 1 goto docker_error
docker compose version
if errorlevel 1 goto docker_error
docker compose -f docker-compose.yaml config --quiet
if errorlevel 1 goto failed
docker compose -f docker-compose.odoo.yaml config --quiet
if errorlevel 1 goto failed
docker compose -f docker-compose.elk.yaml config --quiet
if errorlevel 1 goto failed
docker compose -f docker-compose.yaml up -d --wait --wait-timeout 600
if errorlevel 1 goto failed
docker compose -f docker-compose.odoo.yaml up -d --wait --wait-timeout 600
if errorlevel 1 goto failed
docker compose -f docker-compose.elk.yaml up -d --wait --wait-timeout 900
if errorlevel 1 goto elk_warning
python scripts\kibana_setup.py
docker compose -f docker-compose.yaml ps -a
docker compose -f docker-compose.odoo.yaml ps -a
docker compose -f docker-compose.elk.yaml ps -a
echo Projet demarre.
echo Odoo : http://localhost:8069
echo Kibana : http://localhost:5601
echo Elasticsearch : http://localhost:9200
echo Kafka UI : http://localhost:8090
echo Cassandra : 127.0.0.1:9042 (cqlsh dans le conteneur bigdata-neuf-2026-cassandra-1)
echo Cassandra Web (lecture seule) : http://localhost:8091
echo Spark UI (job continu) : http://localhost:4040
echo JupyterLab : http://localhost:8888
echo Spark UI (notebook) : http://localhost:4041
pause
exit /b 0
:elk_warning
echo Attention : ELK n'a pas demarre. Le reste du projet fonctionne.
echo Verifiez la memoire disponible ou lancez : docker compose -f docker-compose.elk.yaml up -d
docker compose -f docker-compose.elk.yaml ps -a
pause
exit /b 0
:invalid_target
echo Ce lanceur demarre le projet Peage complet sans argument.
echo Pour le demarrer, utilisez INSTALLER_TOUT.cmd.
pause
exit /b 1
:docker_error
echo Demarrez Docker Desktop et attendez que le moteur Linux soit pret.
pause
exit /b 1
:failed
echo Echec du demarrage. Verifiez les messages ci-dessus et les ports utilises.
docker compose -f docker-compose.yaml ps -a
docker compose -f docker-compose.odoo.yaml ps -a
docker compose -f docker-compose.yaml logs --tail=40
docker compose -f docker-compose.odoo.yaml logs --tail=40
pause
exit /b 1
